"""The watermark rule, as pure functions. No Spark, so these run in milliseconds."""

from datetime import datetime, timedelta

from stream_pipeline.watermark import (
    is_final,
    is_too_late,
    watermark_for,
    window_end,
    window_start,
)

T = datetime(2026, 12, 18, 12, 0, 0)
LATENESS = timedelta(minutes=10)


def test_watermark_is_newest_event_minus_lateness():
    assert watermark_for(T, LATENESS) == datetime(2026, 12, 18, 11, 50, 0)


def test_event_before_the_watermark_is_dropped():
    watermark = datetime(2026, 12, 18, 11, 50, 0)
    assert is_too_late(datetime(2026, 12, 18, 11, 49, 59), watermark) is True


def test_event_exactly_on_the_watermark_is_still_on_time():
    watermark = datetime(2026, 12, 18, 11, 50, 0)
    assert is_too_late(watermark, watermark) is False


def test_windows_are_aligned_to_the_epoch_and_half_open():
    assert window_start(datetime(2026, 12, 18, 12, 4, 59), 300) == datetime(2026, 12, 18, 12, 0, 0)
    assert window_start(datetime(2026, 12, 18, 12, 5, 0), 300) == datetime(2026, 12, 18, 12, 5, 0)
    assert window_end(datetime(2026, 12, 18, 12, 5, 0), 300) == datetime(2026, 12, 18, 12, 10, 0)


def test_window_is_final_only_once_the_watermark_reaches_its_end():
    end = datetime(2026, 12, 18, 12, 10, 0)
    assert is_final(end, datetime(2026, 12, 18, 12, 9, 59)) is False
    assert is_final(end, datetime(2026, 12, 18, 12, 10, 0)) is True
