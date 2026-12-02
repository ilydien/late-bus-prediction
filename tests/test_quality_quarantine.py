"""Unit tests for row-level data quality quarantine (F-08)."""

from __future__ import annotations

from datetime import datetime, timezone

from quality.quarantine import classify_gold_staging_row


def test_classify_gold_staging_row_valid():
    row = {
        "trip_key": "trip1|2026-12-01T00:00:00+00:00",
        "snapshot_ts": datetime(2026, 12, 1, tzinfo=timezone.utc),
        "route_id": "70",
        "service_date": "2026-12-01",
        "target_deviation_15m": 4.2,
        "deviation_now": 3.1,
        "progress_pct": 0.55,
        "speed_kmh": 24.5,
    }
    assert classify_gold_staging_row(row) is None


def test_classify_gold_staging_row_invalid_cases():
    base = {
        "trip_key": "trip1|2026-12-01T00:00:00+00:00",
        "snapshot_ts": datetime(2026, 12, 1, tzinfo=timezone.utc),
        "route_id": "70",
        "service_date": "2026-12-01",
        "target_deviation_15m": 4.2,
        "deviation_now": 3.1,
        "progress_pct": 0.55,
        "speed_kmh": 24.5,
    }
    assert classify_gold_staging_row({**base, "trip_key": None}) == "null_primary_key"
    assert classify_gold_staging_row({**base, "route_id": ""}) == "null_required_dimension"
    assert classify_gold_staging_row({**base, "target_deviation_15m": None}) == "null_target_deviation_15m"
    assert classify_gold_staging_row({**base, "target_deviation_15m": 120.0}) == "out_of_range_target_deviation_15m"
    assert classify_gold_staging_row({**base, "progress_pct": 1.5}) == "out_of_range_progress_pct"
    assert classify_gold_staging_row({**base, "speed_kmh": 250.0}) == "out_of_range_speed_kmh"
