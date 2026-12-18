"""Fixture builders for the streaming tests.

Every timestamp is written out in full rather than derived from "now", because
a watermark test that depends on the wall clock is a flaky test.
"""

import json
import os
from datetime import datetime, timedelta

BASE = datetime(2026, 12, 18, 12, 0, 0)


def ts(minutes=0, seconds=0):
    return (BASE + timedelta(minutes=minutes, seconds=seconds)).strftime("%Y-%m-%d %H:%M:%S")


def event(event_id, event_time, region="east", amount=10.0, order_id=None, event_type="order_created"):
    return {
        "event_id": event_id,
        "order_id": order_id or f"ord-{event_id}",
        "event_type": event_type,
        "event_time": event_time,
        "ingested_at": event_time,
        "region": region,
        "amount": amount,
        "quantity": 1,
    }


def write_arrival(directory, name, rows, malformed=None):
    os.makedirs(directory, exist_ok=True)
    path = os.path.join(directory, name)
    with open(path, "w", encoding="utf-8") as handle:
        for row in rows:
            handle.write(json.dumps(row, sort_keys=True) + "\n")
        if malformed is not None:
            handle.write(malformed + "\n")
    return path
