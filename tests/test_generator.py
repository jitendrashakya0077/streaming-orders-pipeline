"""The generator must be reproducible and must actually contain the trouble it claims."""

import json

from stream_pipeline.generator import build_arrivals, write_arrivals


def test_same_seed_produces_identical_events():
    a = build_arrivals(seed=11)
    b = build_arrivals(seed=11)
    assert a == b


def test_different_seed_produces_different_events():
    assert build_arrivals(seed=11) != build_arrivals(seed=12)


def test_event_ids_are_unique_except_for_the_deliberate_duplicate():
    arrivals = build_arrivals(seed=7)
    ids = [row["event_id"] for batch in arrivals for row in batch]
    duplicates = {i for i in ids if ids.count(i) > 1}
    assert len(ids) - len(set(ids)) == 1, "exactly one re-delivered event is intended"
    assert duplicates


def test_generator_contains_late_events_of_both_kinds():
    arrivals = build_arrivals(seed=7)
    types = [row["event_type"] for batch in arrivals for row in batch]
    assert "correction" in types
    assert "stale_correction" in types


def test_arrival_files_round_trip(tmp_path):
    arrivals = build_arrivals(seed=7, files=3, per_file=4)
    paths = write_arrivals(arrivals, str(tmp_path))
    assert len(paths) == 3
    first = [json.loads(line) for line in open(paths[0], encoding="utf-8")]
    assert len(first) == 4
    assert set(first[0]) == {
        "event_id",
        "order_id",
        "event_type",
        "event_time",
        "ingested_at",
        "region",
        "amount",
        "quantity",
    }
