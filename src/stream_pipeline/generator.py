"""Seeded synthetic order events, written as arrival files.

Nothing here is real company data. The generator is seeded so the same seed
produces byte-identical files, which is what makes the demo and the tests
reproducible.

The arrival files deliberately contain three kinds of trouble:
  * a duplicate event_id, re-delivered in a later file (at-least-once upstream),
  * corrections that arrive a few minutes late but inside the watermark,
  * one correction that arrives so late it is past the watermark and must be
    dropped rather than silently changing a closed window.
"""

import json
import os
import random
from datetime import datetime, timedelta

REGIONS = ("east", "west", "north", "south")
EVENT_TYPES = ("order_created", "order_updated", "order_paid")


def _event(seq, event_time, ingest_time, rng, region=None, amount=None, event_type=None):
    return {
        "event_id": f"evt-{seq:06d}",
        "order_id": f"ord-{seq // 2 + 1:05d}",
        "event_type": event_type or rng.choice(EVENT_TYPES),
        "event_time": event_time.strftime("%Y-%m-%d %H:%M:%S"),
        "ingested_at": ingest_time.strftime("%Y-%m-%d %H:%M:%S"),
        "region": region or rng.choice(REGIONS),
        "amount": round(amount if amount is not None else rng.uniform(10, 400), 2),
        "quantity": rng.randint(1, 4),
    }


def build_arrivals(
    seed: int = 7,
    start: datetime = datetime(2026, 12, 18, 12, 0, 0),
    files: int = 5,
    per_file: int = 8,
    minutes_per_file: int = 5,
):
    """Return a list of arrival batches; each batch is a list of event dicts."""
    rng = random.Random(seed)
    arrivals = []
    seq = 0
    duplicate = None

    for f in range(files):
        batch = []
        for i in range(per_file):
            seq += 1
            ingest = start + timedelta(
                minutes=f * minutes_per_file + i * (minutes_per_file / per_file)
            )
            event_time = ingest - timedelta(seconds=rng.randint(0, 90))
            batch.append(_event(seq, event_time, ingest, rng))
        if f == 0:
            duplicate = dict(batch[0])
        arrivals.append(batch)

    # A duplicate of the very first event, re-delivered in the third arrival.
    if duplicate is not None and files > 2:
        dup = dict(duplicate)
        dup["ingested_at"] = (
            start + timedelta(minutes=2 * minutes_per_file)
        ).strftime("%Y-%m-%d %H:%M:%S")
        arrivals[2].append(dup)

    # Two corrections that are late but inside the 10 minute watermark: they
    # must land in the window their event_time belongs to, not the current one.
    if files > 2:
        late_ingest = start + timedelta(minutes=2 * minutes_per_file)
        for k, region in enumerate(("east", "west")):
            seq += 1
            arrivals[2].append(
                _event(
                    seq,
                    late_ingest - timedelta(minutes=8, seconds=k),
                    late_ingest,
                    rng,
                    region=region,
                    amount=25.0 + k,
                    event_type="correction",
                )
            )

    # One correction that arrives 25 minutes late, past the watermark. This one
    # must be dropped: its window was already emitted and closed.
    if files >= 5:
        last_ingest = start + timedelta(minutes=(files - 1) * minutes_per_file)
        seq += 1
        arrivals[-1].append(
            _event(
                seq,
                last_ingest - timedelta(minutes=25),
                last_ingest,
                rng,
                region="east",
                amount=999.0,
                event_type="stale_correction",
            )
        )
    return arrivals


TRUNCATED_LINE = '{"event_id": "evt-truncated", "order_id": "ord-00042", "event_time":'


def write_arrivals(arrivals, out_dir: str, malformed_in: int | None = 3) -> list:
    """Write one JSONL file per arrival batch. Returns the paths written.

    `malformed_in` appends one truncated line to that arrival, the kind a
    partially written file produces. It is there so the dead-letter path is
    exercised by the demo and not only by the tests. Pass None to leave it out.
    """
    os.makedirs(out_dir, exist_ok=True)
    paths = []
    for i, batch in enumerate(arrivals, start=1):
        path = os.path.join(out_dir, f"arrival_{i:02d}.jsonl")
        with open(path, "w", encoding="utf-8") as handle:
            for row in batch:
                handle.write(json.dumps(row, sort_keys=True) + "\n")
            if malformed_in is not None and i == malformed_in:
                handle.write(TRUNCATED_LINE + "\n")
        paths.append(path)
    return paths
