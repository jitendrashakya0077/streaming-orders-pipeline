"""End-to-end streaming tests: the watermark rule as Spark actually applies it.

The timeline is fixed and written out in full, so every expectation below is
arithmetic rather than a guess about timing.

  arrival 1   12:00, 12:02, 12:04   east
  arrival 2   12:06, 12:08, 12:10   west
  arrival 3   12:05                 east, a correction 8 minutes late but inside
                                    the 10 minute watermark, plus a re-delivered
                                    copy of the 12:00 event, plus one malformed
                                    line
  arrival 4   11:20                 east, a correction 25 minutes late, past the
                                    watermark, plus 12:20 north

Watermark after each arrival (newest event time minus 10 minutes):
  after 1: 11:54   after 2: 12:00   after 3: 12:00   after 4: 12:10

So the 11:20 event is dropped, the 12:05 event is accepted into its own window,
and only windows ending at or before 12:10 can have been published.
"""

import json
import os

from pyspark.sql import functions as F

from helpers import event, ts, write_arrival
from stream_pipeline.config import JobConfig
from stream_pipeline.job import replay_arrivals, run_job


def build_arrivals(directory):
    write_arrival(
        directory,
        "arrival_01.jsonl",
        [
            event("e1", ts(0), "east", 100.0),
            event("e2", ts(2), "east", 100.0),
            event("e3", ts(4), "east", 100.0),
        ],
    )
    write_arrival(
        directory,
        "arrival_02.jsonl",
        [
            event("e4", ts(6), "west", 50.0),
            event("e5", ts(8), "west", 50.0),
            event("e6", ts(10), "west", 50.0),
        ],
    )
    write_arrival(
        directory,
        "arrival_03.jsonl",
        [
            event("e7", ts(5), "east", 50.0, event_type="correction"),
            event("e1", ts(0), "east", 100.0),  # re-delivered by an at-least-once producer
        ],
        malformed='{"event_id": "evt-broken", "event_time": ',
    )
    write_arrival(
        directory,
        "arrival_04.jsonl",
        [
            event("e8", ts(-40), "east", 999.0, event_type="stale_correction"),
            event("e9", ts(20), "north", 70.0),
        ],
    )


def config(tmp_path, **overrides):
    return JobConfig(
        input_path=str(tmp_path / "staging"),
        output_root=str(tmp_path / "warehouse"),
        window="5 minutes",
        allowed_lateness="10 minutes",
        max_files_per_trigger=1,
        **overrides,
    )


def published(spark, cfg):
    """Published windows as {(window_start HH:MM, region): (orders, gross)}.

    The time is formatted in Spark, not in Python: PySpark converts a timestamp
    to a Python datetime in the local timezone of the process, which would turn
    a 12:00 UTC window into 17:30 on this machine.
    """
    path = os.path.join(cfg.output_root, "windows")
    assert os.path.isdir(path), "no window output was written"
    rows = (
        spark.read.parquet(path)
        .select(
            F.date_format("window_start", "HH:mm").alias("window_start"),
            "region",
            "orders",
            "gross",
        )
        .collect()
    )
    return {
        (row["window_start"], row["region"]): (row["orders"], round(row["gross"], 2))
        for row in rows
    }


def run_fixture(spark, tmp_path):
    arrivals = tmp_path / "arrivals"
    build_arrivals(arrivals)
    cfg = config(tmp_path)
    replay_arrivals(spark, cfg, str(arrivals))
    return cfg


def test_late_event_inside_watermark_lands_in_its_own_window(spark, tmp_path):
    cfg = run_fixture(spark, tmp_path)
    windows = published(spark, cfg)

    # The 12:05 correction is 8 minutes late but inside the watermark, so it is
    # accepted and lands in the window its event_time belongs to, not the window
    # that was current when it arrived.
    assert windows[("12:05", "east")] == (1, 50.0)
    # The three on-time east events, with the re-delivered copy counted once.
    assert windows[("12:00", "east")] == (3, 300.0)


def test_event_past_the_watermark_is_dropped(spark, tmp_path):
    cfg = run_fixture(spark, tmp_path)
    windows = published(spark, cfg)

    assert ("11:20", "east") not in windows, "an event past the watermark must not open a window"
    assert all(gross != 999.0 for _, gross in windows.values())
    assert sum(orders for orders, _ in windows.values()) == 6


def test_window_is_not_published_before_the_watermark_passes_it(spark, tmp_path):
    cfg = run_fixture(spark, tmp_path)
    windows = published(spark, cfg)

    # 12:10 belongs to the half-open window [12:10, 12:15), whose end is past the
    # final watermark of 12:10, so it is still open.
    assert ("12:10", "west") not in windows
    assert ("12:20", "north") not in windows
    # The window that closed exactly on the watermark is published.
    assert windows[("12:05", "west")] == (2, 100.0)


def test_stateful_running_total_is_cumulative_across_batches(spark, tmp_path):
    cfg = run_fixture(spark, tmp_path)
    with open(cfg.running_path, encoding="utf-8") as handle:
        totals = json.load(handle)

    # East carries events from arrival 1 and arrival 3, so the total is only
    # right if the aggregation state survived across micro-batches.
    assert totals["east"] == {
        "orders": 4,
        "gross": 350.0,
        "latest_event_time": "2026-12-18 12:05:00",
    }
    assert totals["west"] == {
        "orders": 3,
        "gross": 150.0,
        "latest_event_time": "2026-12-18 12:10:00",
    }
    # North arrived after the stale east correction, and the stale event is in
    # no total at all.
    assert totals["north"] == {
        "orders": 1,
        "gross": 70.0,
        "latest_event_time": "2026-12-18 12:20:00",
    }


def test_unparseable_line_goes_to_the_dead_letter_sink(spark, tmp_path):
    cfg = run_fixture(spark, tmp_path)
    dead = spark.read.json(cfg.dead_letter_path).collect()
    assert len(dead) == 1
    assert dead[0]["reason"] == "invalid_json"


def test_rerun_with_no_new_data_changes_nothing(spark, tmp_path):
    cfg = run_fixture(spark, tmp_path)
    first = published(spark, cfg)

    run_job(spark, cfg)
    second = published(spark, cfg)

    assert first == second, "a rerun with no new files must not republish or duplicate windows"


def test_new_arrival_after_restart_continues_from_the_checkpoint(spark, tmp_path):
    cfg = run_fixture(spark, tmp_path)
    before = published(spark, cfg)

    write_arrival(cfg.input_path, "arrival_05.jsonl", [event("e10", ts(30), "east", 10.0)])
    run_job(spark, cfg)
    after = published(spark, cfg)

    for key, value in before.items():
        assert after[key] == value, "a restart must not republish a window it already wrote"
    # The new event is at 12:30, so its own window is still open past the
    # watermark of 12:20.
    assert ("12:30", "east") not in after
    # Advancing the watermark to 12:20 closes the west window that was waiting.
    assert after[("12:10", "west")] == (1, 50.0)
