"""The watermark rule written as plain functions.

Spark implements this internally. These functions exist so the rule can be
stated once, unit-tested in microseconds, and pointed at in a code review.
`tests/test_streaming_pipeline.py` then asserts that Spark agrees with them,
which is the part that actually matters.

The rule, in one line: a watermark is the newest event time seen so far minus
the allowed lateness, and an event older than the watermark is dropped.
"""

from datetime import datetime, timedelta

EPOCH = datetime(1970, 1, 1)


def watermark_for(max_event_time: datetime, allowed_lateness: timedelta) -> datetime:
    """Newest event time seen minus the allowed lateness."""
    return max_event_time - allowed_lateness


def is_too_late(event_time: datetime, current_watermark: datetime) -> bool:
    """An event strictly older than the watermark is dropped.

    Strictly older, not equal: the watermark means "no event earlier than
    this", so an event sitting exactly on it is still on time.
    """
    return event_time < current_watermark


def window_start(event_time: datetime, window_seconds: int) -> datetime:
    """Start of the tumbling window the event falls into.

    Windows are aligned to the epoch, the same way Spark aligns them, so a
    window boundary is predictable from the event time alone.
    """
    offset = int((event_time - EPOCH).total_seconds())
    return EPOCH + timedelta(seconds=(offset // window_seconds) * window_seconds)


def window_end(event_time: datetime, window_seconds: int) -> datetime:
    """End of the window. Windows are half open: [start, end)."""
    return window_start(event_time, window_seconds) + timedelta(seconds=window_seconds)


def is_final(window_end_time: datetime, current_watermark: datetime) -> bool:
    """A window can be emitted once the watermark has reached its end.

    This is why append mode waits: emitting earlier would mean the answer could
    still change when a late event arrives.
    """
    return window_end_time <= current_watermark
