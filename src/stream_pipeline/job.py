"""Builds and runs the three streaming queries.

Why three queries rather than one: each has a different output mode and a
different durability requirement, and Spark fixes the output mode per query.
Splitting them keeps each sink honest instead of bending one to fit the others.

  windows      append mode, Parquet. A window is published once the watermark
               has passed its end, so a published row is final.
  running      update mode, JSON snapshot. A cumulative total per region, kept
               across micro-batches because the aggregation state is kept.
  dead_letter  append mode. Rows that could not be parsed, or that are missing a
               field the pipeline needs, with the reason.

All three read one source and each has its own checkpoint, which is what makes
a restart resume instead of replay.

A note on arrival order, learned the hard way: a file source hands over the
files in a directory in an order the job does not control, and that order is
what decides how the watermark advances. `replay_arrivals` therefore copies one
arrival file in at a time, so a demo and a test see the same sequence every run.
A real Kafka source gives that order for free; a directory does not.
"""

import glob
import json
import os
import shutil

from pyspark.sql import functions as F

from .schema import read_event_stream, split_valid


def windowed_counts(valid, cfg):
    """Event-time windows per region: the stateful aggregation with a watermark.

    `dropDuplicatesWithinWatermark` deduplicates on event_id but only remembers
    ids still inside the watermark, so state is bounded by the allowed lateness
    rather than by the length of the stream.
    """
    stamped = valid.withWatermark("event_time", cfg.allowed_lateness).dropDuplicatesWithinWatermark(
        ["event_id"]
    )
    return (
        stamped.groupBy(F.window("event_time", cfg.window).alias("w"), "region")
        .agg(
            F.count("*").alias("orders"),
            F.round(F.sum("amount"), 2).alias("gross"),
        )
        .select(
            F.col("w.start").alias("window_start"),
            F.col("w.end").alias("window_end"),
            "region",
            "orders",
            "gross",
        )
    )


def running_totals(valid, cfg):
    """Cumulative per-region totals. No window, so this state is kept for the run.

    `latest_event_time` is formatted in Spark rather than converted in Python:
    PySpark turns a timestamp into a Python datetime in the *local* timezone of
    the process, which would quietly print 17:30 for a 12:00 UTC event.
    """
    stamped = valid.withWatermark("event_time", cfg.allowed_lateness).dropDuplicatesWithinWatermark(
        ["event_id"]
    )
    return stamped.groupBy("region").agg(
        F.count("*").alias("orders"),
        F.round(F.sum("amount"), 2).alias("gross"),
        F.date_format(F.max("event_time"), "yyyy-MM-dd HH:mm:ss").alias("latest_event_time"),
    )


def _read_snapshot(path):
    if not os.path.exists(path):
        return {}
    with open(path, encoding="utf-8") as handle:
        return json.load(handle)


def _write_snapshot(path, snapshot):
    """Atomic write: a crash mid-write must not leave a half-written snapshot."""
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = f"{path}.tmp"
    with open(tmp, "w", encoding="utf-8") as handle:
        json.dump(snapshot, handle, indent=2, sort_keys=True)
    os.replace(tmp, path)


def make_snapshot_writer(path):
    """foreachBatch function: merge this batch's updated regions into a snapshot.

    Update mode hands us only the rows that changed, so the merge is what makes
    the total cumulative rather than per-batch.
    """

    def write(batch_df, epoch_id):
        rows = batch_df.collect()
        if not rows:
            return
        snapshot = _read_snapshot(path)
        for row in rows:
            snapshot[row["region"]] = {
                "orders": int(row["orders"]),
                "gross": float(row["gross"]),
                "latest_event_time": row["latest_event_time"],
            }
        _write_snapshot(path, snapshot)

    return write


def make_dead_letter_writer(path):
    def write(batch_df, epoch_id):
        if not batch_df.take(1):
            return
        batch_df.write.mode("append").json(path)

    return write


def _triggered(writer, cfg):
    if cfg.trigger_mode == "available_now":
        return writer.trigger(availableNow=True)
    return writer.trigger(processingTime=cfg.processing_time)


def start_queries(spark, cfg):
    """Start all three queries and return them in a stable order."""
    raw = read_event_stream(spark, cfg.input_path, cfg.max_files_per_trigger)
    valid, rejected = split_valid(raw)

    windows = _triggered(
        windowed_counts(valid, cfg)
        .writeStream.format("parquet")
        .option("path", cfg.windows_path)
        .option("checkpointLocation", cfg.checkpoint("windows"))
        .outputMode("append")
        .queryName("windowed_orders"),
        cfg,
    ).start()

    running = _triggered(
        running_totals(valid, cfg)
        .writeStream.outputMode("update")
        .option("checkpointLocation", cfg.checkpoint("running"))
        .foreachBatch(make_snapshot_writer(cfg.running_path))
        .queryName("running_totals"),
        cfg,
    ).start()

    dead_letter = _triggered(
        rejected.writeStream.outputMode("append")
        .option("checkpointLocation", cfg.checkpoint("dead_letter"))
        .foreachBatch(make_dead_letter_writer(cfg.dead_letter_path))
        .queryName("dead_letter"),
        cfg,
    ).start()

    return [windows, running, dead_letter]


def run_job(spark, cfg, timeout_seconds=240):
    """Run until the source is drained (available_now) or until stopped."""
    queries = start_queries(spark, cfg)
    if cfg.trigger_mode == "available_now":
        for query in queries:
            query.awaitTermination(timeout_seconds)
    return queries


def replay_arrivals(spark, cfg, arrivals_dir, pattern="arrival_*.jsonl", timeout_seconds=240):
    """Feed the arrivals in one at a time, in file-name order.

    Copying rather than reading in place is what makes the batch boundaries
    explicit. `copy2` keeps the source modification time, so replaying the same
    directory twice does not make the file source treat a file as new.
    """
    paths = sorted(glob.glob(os.path.join(arrivals_dir, pattern)))
    os.makedirs(cfg.input_path, exist_ok=True)
    for path in paths:
        shutil.copy2(path, os.path.join(cfg.input_path, os.path.basename(path)))
        run_job(spark, cfg, timeout_seconds=timeout_seconds)
    return paths
