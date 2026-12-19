import importlib.util
import unittest
from contextlib import contextmanager
from datetime import date
from unittest.mock import patch

import pandas as pd

if importlib.util.find_spec("lightgbm") is None:
    try:
        import pytest

        pytest.skip("lightgbm not installed in host environment", allow_module_level=True)
    except ImportError as exc:  # pragma: no cover
        raise unittest.SkipTest("lightgbm not installed") from exc

import train_trip_delay as ttd
from train_trip_delay import (
    DDOT_FEATURES,
    FEATURES,
    baseline_persistence,
    baseline_route_hour,
    metrics,
    select_features,
    split_for_dates,
)


class TrainHelpersTest(unittest.TestCase):
    def test_split_boundaries(self):
        dates = pd.Series(
            [
                date(2020, 1, 6),
                date(2020, 1, 25),
                date(2020, 1, 26),
                date(2020, 2, 1),
                date(2020, 2, 2),
                date(2020, 2, 8),
            ]
        )
        labels = split_for_dates(dates, date(2020, 2, 8), valid_days=7, test_days=7)
        self.assertEqual(list(labels), ["train", "train", "valid", "valid", "test", "test"])

    def test_metrics_keys(self):
        result = metrics([0, 5, 10], [1, 4, 12])
        self.assertEqual(
            set(result), {"mae", "rmse", "r2", "accuracy_late_5", "f1_late_5"}
        )
        self.assertGreater(result["mae"], 0)

    def test_baseline_persistence(self):
        df = pd.DataFrame({"target_deviation_15m": [2.0, 4.0], "deviation_now": [1.0, 5.0]})
        result = baseline_persistence(df)
        self.assertIn("mae", result)
        self.assertIn("f1_late_5", result)

    def test_baseline_route_hour(self):
        train = pd.DataFrame(
            {"route_id": ["70", "70", "30N"], "hour_local": [8, 8, 9], "target_deviation_15m": [4.0, 6.0, 2.0]}
        )
        test = pd.DataFrame(
            {"route_id": ["70", "UNKNOWN"], "hour_local": [8, 12], "target_deviation_15m": [5.0, 4.0]}
        )
        result = baseline_route_hour(train, test)
        self.assertAlmostEqual(result["mae"], 0.0)

    def test_select_features_without_and_with_ddot(self):
        without_ddot = select_features("without_ddot")
        with_ddot = select_features("with_ddot")
        self.assertEqual(len(with_ddot), len(FEATURES))
        self.assertEqual(len(without_ddot), len(FEATURES) - len(DDOT_FEATURES))
        for col in DDOT_FEATURES:
            self.assertNotIn(col, without_ddot)
            self.assertIn(col, with_ddot)

    def test_load_data_respects_max_date_override(self):
        rows = []
        for idx, d in enumerate(
            [date(2020, 1, 6), date(2020, 1, 7), date(2020, 1, 8), date(2020, 1, 9), date(2020, 1, 10)]
        ):
            rec = {
                "trip_key": f"trip-{idx}",
                "snapshot_ts": pd.Timestamp(f"{d.isoformat()}T12:00:00Z"),
                "service_date": d,
                "split": "train",
                "target_deviation_15m": float(idx),
                "target_late_5": 0,
                "route_id": "10A",
            }
            for f in FEATURES:
                if f != "route_id":
                    rec[f] = float(idx)
            rows.append(rec)
        sample_df = pd.DataFrame(rows)

        @contextmanager
        def _fake_connect():
            yield object()

        with patch.object(ttd, "connect", _fake_connect), \
             patch.object(ttd, "MAX_DATE_OVERRIDE", "2020-01-10"), \
             patch.object(ttd, "MIN_DAYS", 3), \
             patch.object(ttd, "VALID_DAYS", 1), \
             patch.object(ttd, "TEST_DAYS", 1), \
             patch("pandas.read_sql", return_value=sample_df.copy()) as mock_sql:
            out = ttd.load_data()

        mock_sql.assert_called_once()
        self.assertEqual(out.attrs["max_service_date"], date(2020, 1, 10))
        self.assertEqual(list(out["split"]), ["train", "train", "train", "valid", "test"])
        self.assertEqual(str(out["route_id"].dtype), "category")

    def test_load_data_short_window_raises(self):
        sample_df = pd.DataFrame([{"service_date": date(2020, 1, 10), "route_id": "10A"}])

        @contextmanager
        def _fake_connect():
            yield object()

        with patch.object(ttd, "connect", _fake_connect), \
             patch.object(ttd, "MAX_DATE_OVERRIDE", "2020-01-10"), \
             patch.object(ttd, "MIN_DAYS", 10), \
             patch("pandas.read_sql", return_value=sample_df):
            with self.assertRaises(RuntimeError):
                ttd.load_data()


if __name__ == "__main__":
    unittest.main()
