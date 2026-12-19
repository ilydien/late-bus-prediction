import unittest
from unittest.mock import patch

from consumer import merge_silver


class _FakeCursor:
    def __init__(
        self,
        *,
        existing_tables=None,
        cols_by_table=None,
        pk_by_table=None,
        staged_rows=None,
        fail_on_execute=False,
    ):
        self.existing_tables = set(existing_tables or ())
        self.cols_by_table = dict(cols_by_table or {})
        self.pk_by_table = dict(pk_by_table or {})
        self.staged_rows = {k: list(v) for k, v in (staged_rows or {}).items()}
        self.fail_on_execute = fail_on_execute
        self.executed = []
        self._one = None
        self._all = []

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False

    def execute(self, sql, params=None):
        if self.fail_on_execute:
            raise RuntimeError("boom")
        self.executed.append((sql, params))
        norm = " ".join(sql.split())
        if "SELECT to_regclass(%s) IS NOT NULL" in norm:
            tbl = params[0].removeprefix("public.")
            self._one = (tbl in self.existing_tables,)
        elif "FROM information_schema.columns" in norm:
            tbl = params[0]
            self._all = [(c,) for c in self.cols_by_table.get(tbl, [])]
        elif "AND i.indisprimary" in norm:
            tbl = params[0].removeprefix("public.")
            self._all = [(c,) for c in self.pk_by_table.get(tbl, [])]
        elif norm.startswith("SELECT count(*) FROM public."):
            tbl = norm.removeprefix("SELECT count(*) FROM public.")
            self._one = (len(self.staged_rows.get(tbl, [])),)
        elif norm.startswith("SELECT ctid::text,"):
            tbl = norm.split("FROM public.")[1].split(" LIMIT ")[0]
            limit = int(norm.split(" LIMIT ")[1])
            rows = self.staged_rows.get(tbl, [])[:limit]
            self._all = rows
        elif norm.startswith("DELETE FROM public."):
            tbl = norm.split("FROM public.")[1].split(" WHERE ")[0]
            ctids = set(params[0])
            self.staged_rows[tbl] = [r for r in self.staged_rows.get(tbl, []) if r[0] not in ctids]
        elif norm.startswith("TRUNCATE public."):
            tbl = norm.removeprefix("TRUNCATE public.")
            self.staged_rows[tbl] = []

    def fetchone(self):
        return self._one

    def fetchall(self):
        return list(self._all)


class _FakeConn:
    def __init__(self, cursor):
        self._cursor = cursor
        self.commits = 0
        self.rollbacks = 0
        self.closed = False

    def cursor(self):
        return self._cursor

    def commit(self):
        self.commits += 1

    def rollback(self):
        self.rollbacks += 1

    def close(self):
        self.closed = True


class MergeSilverTest(unittest.TestCase):
    def test_ensure_traffic_move_tables_executes_ddl_when_missing(self):
        cur = _FakeCursor(existing_tables={"tomtom_move_corridor_stats"})
        merge_silver.ensure_traffic_move_tables(cur)
        self.assertTrue(any("CREATE TABLE IF NOT EXISTS public.tomtom_move_corridor_stats" in q[0] for q in cur.executed))

        cur2 = _FakeCursor(
            existing_tables={"tomtom_move_corridor_stats", "tomtom_move_corridor_stats_staging"}
        )
        merge_silver.ensure_traffic_move_tables(cur2)
        self.assertFalse(any("CREATE TABLE IF NOT EXISTS" in q[0] for q in cur2.executed))

    def test_truncate_staging_skips_missing_and_truncates_existing(self):
        cur = _FakeCursor(
            existing_tables={
                "bus_trip_snapshot_staging",
                "tomtom_move_corridor_stats",
                "tomtom_move_corridor_stats_staging",
                "ddot_taz_staging",
            }
        )
        self.assertEqual(merge_silver.truncate_staging(cur, "wmata"), 1)
        self.assertEqual(merge_silver.truncate_staging(cur, "traffic"), 2)

    def test_merge_table_missing_or_empty_returns_zero(self):
        cur = _FakeCursor(existing_tables={"route_stats_staging"}, staged_rows={"route_stats_staging": []})
        conn = _FakeConn(cur)
        self.assertEqual(merge_silver.merge_table(conn, cur, "bus_trip_snapshot"), (0, 0))
        self.assertEqual(merge_silver.merge_table(conn, cur, "route_stats"), (0, 0))

    def test_merge_table_validates_target_columns_and_pk(self):
        cur = _FakeCursor(
            existing_tables={"route_stats_staging"},
            staged_rows={"route_stats_staging": [("(0,1)", "10A")]},
            cols_by_table={},
        )
        with self.assertRaises(RuntimeError):
            merge_silver.merge_table(_FakeConn(cur), cur, "route_stats")

        cur2 = _FakeCursor(
            existing_tables={"route_stats_staging"},
            staged_rows={"route_stats_staging": [("(0,1)", "10A")]},
            cols_by_table={"route_stats": ["route_id"]},
            pk_by_table={},
        )
        with self.assertRaises(RuntimeError):
            merge_silver.merge_table(_FakeConn(cur2), cur2, "route_stats")

    def test_merge_table_chunks_upserts_and_truncates(self):
        cur = _FakeCursor(
            existing_tables={"route_stats_staging"},
            cols_by_table={"route_stats": ["route_id", "trips_total"]},
            pk_by_table={"route_stats": ["route_id"]},
            staged_rows={
                "route_stats_staging": [
                    ("(0,1)", "10A", 12),
                    ("(0,2)", "30N", 8),
                    ("(0,3)", "70", 20),
                ]
            },
        )
        conn = _FakeConn(cur)
        recorded = []

        def fake_exec_vals(c, sql, values, page_size=None):
            recorded.append((sql, list(values), page_size))

        with patch.object(merge_silver, "CHUNK", 2), \
             patch.object(merge_silver, "execute_values", side_effect=fake_exec_vals):
            staged, merged = merge_silver.merge_table(conn, cur, "route_stats")

        self.assertEqual((staged, merged), (3, 3))
        self.assertEqual(len(recorded), 2)
        self.assertIn("ON CONFLICT (route_id) DO UPDATE SET trips_total = EXCLUDED.trips_total", recorded[0][0])
        self.assertEqual(conn.commits, 3)
        self.assertEqual(cur.staged_rows["route_stats_staging"], [])

    def test_merge_table_pk_only_uses_do_nothing(self):
        cur = _FakeCursor(
            existing_tables={"ddot_taz_staging"},
            cols_by_table={"ddot_taz": ["taz_id"]},
            pk_by_table={"ddot_taz": ["taz_id"]},
            staged_rows={"ddot_taz_staging": [("(0,1)", "T1")]},
        )
        recorded = []
        with patch.object(
            merge_silver,
            "execute_values",
            side_effect=lambda c, sql, values, page_size=None: recorded.append(sql),
        ):
            staged, merged = merge_silver.merge_table(_FakeConn(cur), cur, "ddot_taz")
        self.assertEqual((staged, merged), (1, 1))
        self.assertIn("ON CONFLICT (taz_id) DO NOTHING", recorded[0])

    def test_truncate_all_and_merge_all_with_run_log_and_rollback(self):
        conns = {
            "wmata": _FakeConn(_FakeCursor(existing_tables={"bus_trip_snapshot_staging"})),
            "traffic": _FakeConn(
                _FakeCursor(existing_tables={"tomtom_move_corridor_stats", "tomtom_move_corridor_stats_staging"})
            ),
        }
        with patch.object(merge_silver, "connect", side_effect=lambda db: conns[db]):
            truncated = merge_silver.truncate_all()
        self.assertEqual(truncated, {"wmata": 1, "traffic": 1})
        self.assertTrue(all(c.closed and c.commits == 1 for c in conns.values()))

        conns2 = {
            "wmata": _FakeConn(_FakeCursor()),
            "traffic": _FakeConn(_FakeCursor()),
        }
        with patch.object(merge_silver, "connect", side_effect=lambda db: conns2[db]), \
             patch.object(merge_silver.run_log, "safe_record_row_counts") as mock_rec:
            counts = merge_silver.merge_all(run_id="run-123")
        self.assertIn("wmata.bus_trip_snapshot", counts)
        mock_rec.assert_called_once_with("run-123", counts)

        bad_conn = _FakeConn(_FakeCursor(fail_on_execute=True))
        with patch.object(merge_silver, "connect", return_value=bad_conn):
            with self.assertRaises(RuntimeError):
                merge_silver.truncate_all()
        self.assertEqual(bad_conn.rollbacks, 1)
        self.assertTrue(bad_conn.closed)

        bad_conn2 = _FakeConn(_FakeCursor(fail_on_execute=True))
        with patch.object(merge_silver, "connect", return_value=bad_conn2):
            with self.assertRaises(RuntimeError):
                merge_silver.merge_all()
        self.assertEqual(bad_conn2.rollbacks, 1)
        self.assertTrue(bad_conn2.closed)


if __name__ == "__main__":
    unittest.main()
