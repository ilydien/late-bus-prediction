"""Merge Spark staging tables into the silver tables.

Spark writes only to ``*_staging`` tables. This script performs an idempotent
upsert into the real silver tables and then truncates the staging tables.

Usage:
  python merge_silver.py --truncate-only   # before Spark
  python merge_silver.py                   # after Spark
"""

from __future__ import annotations

import argparse
import os

import psycopg2
from psycopg2.extras import execute_values

from governance import run_log

HOST = os.environ.get("POSTGRES_SILVER_HOST", "haproxy")
PORT = int(os.environ.get("POSTGRES_SILVER_PORT", "5433"))
USER = os.environ.get("POSTGRES_SILVER_USER", "postgres")
PASSWORD = os.environ.get("POSTGRES_SILVER_PASSWORD", "postgres")
CHUNK = int(os.environ.get("SILVER_MERGE_CHUNK", "20000"))

DATABASES = {
    "wmata": os.environ.get("POSTGRES_DB_WMATA", "wmata"),
    "traffic": os.environ.get("POSTGRES_DB_TRAFFIC", "traffic"),
}

TABLES = {
    "wmata": ["bus_trip_snapshot", "route_stats"],
    "traffic": [
        "ddot_aadt_2020",
        "ddot_am_speed_2019",
        "ddot_taz",
        "tomtom_flow_segment",
        "tomtom_traffic_incident",
        "tomtom_move_corridor_stats",
    ],
}

TOMTOM_MOVE_DDL = """
CREATE TABLE IF NOT EXISTS public.tomtom_move_corridor_stats (
    corridor_id                 text NOT NULL,
    snapshot_ts                 timestamptz NOT NULL,
    event_time                  timestamptz,
    service_date                date,
    hour_local                  integer,
    dow_local                   integer,
    corridor_name               text,
    route_hint                  text,
    query_lat                   double precision,
    query_lon                   double precision,
    frc                         text,
    current_speed_kmh           double precision,
    free_flow_speed_kmh         double precision,
    speed_ratio                 double precision,
    current_travel_time_sec     integer,
    free_flow_travel_time_sec   integer,
    delay_sec                   integer,
    confidence                  double precision,
    road_closure                boolean,
    geometry                    text,
    source_file                 text,
    move_job_id                 text,
    move_source_type            text,
    sample_size                 integer,
    map_version                 text,
    period_start_date           date,
    period_end_date             date,
    PRIMARY KEY (corridor_id, snapshot_ts)
);
CREATE INDEX IF NOT EXISTS idx_tomtom_move_snapshot_ts
    ON public.tomtom_move_corridor_stats (snapshot_ts DESC);
CREATE INDEX IF NOT EXISTS idx_tomtom_move_service_date
    ON public.tomtom_move_corridor_stats (service_date);
CREATE TABLE IF NOT EXISTS public.tomtom_move_corridor_stats_staging (
    LIKE public.tomtom_move_corridor_stats INCLUDING DEFAULTS
);
"""


def ensure_traffic_move_tables(cur) -> None:
    """Idempotently ensure TomTom MOVE Silver & staging tables exist on existing clusters."""
    if not table_exists(cur, "tomtom_move_corridor_stats") or not table_exists(
        cur, "tomtom_move_corridor_stats_staging"
    ):
        cur.execute(TOMTOM_MOVE_DDL)


def table_exists(cur, table: str) -> bool:
    cur.execute(
        "SELECT to_regclass(%s) IS NOT NULL",
        (f"public.{table}",),
    )
    row = cur.fetchone()
    return bool(row and row[0])


def connect(database: str):
    return psycopg2.connect(
        host=HOST,
        port=PORT,
        dbname=database,
        user=USER,
        password=PASSWORD,
        connect_timeout=10,
    )


def columns(cur, table: str) -> list[str]:
    cur.execute(
        """
        SELECT column_name
        FROM information_schema.columns
        WHERE table_schema = 'public' AND table_name = %s
        ORDER BY ordinal_position
        """,
        (table,),
    )
    return [row[0] for row in cur.fetchall()]


def primary_key(cur, table: str) -> list[str]:
    cur.execute(
        """
        SELECT a.attname
        FROM pg_index i
        JOIN pg_attribute a
          ON a.attrelid = i.indrelid
         AND a.attnum = ANY(i.indkey)
        WHERE i.indrelid = %s::regclass
          AND i.indisprimary
        ORDER BY array_position(i.indkey::int2[], a.attnum)
        """,
        (f"public.{table}",),
    )
    return [row[0] for row in cur.fetchall()]


def truncate_staging(cur, database: str) -> int:
    if database == "traffic":
        ensure_traffic_move_tables(cur)
    count = 0
    for table in TABLES[database]:
        staging = f"{table}_staging"
        if not table_exists(cur, staging):
            continue
        cur.execute(f"TRUNCATE public.{staging}")
        count += 1
    return count


def merge_table(conn, cur, table: str) -> tuple[int, int]:
    staging = f"{table}_staging"
    if not table_exists(cur, staging):
        return 0, 0
    cur.execute(f"SELECT count(*) FROM public.{staging}")
    staged = int(cur.fetchone()[0])
    if staged == 0:
        return 0, 0

    cols = columns(cur, table)
    if not cols:
        raise RuntimeError(f"target table public.{table} not found")
    pk = primary_key(cur, table)
    if not pk:
        raise RuntimeError(f"target table public.{table} has no primary key")

    col_sql = ", ".join(cols)
    pk_sql = ", ".join(pk)
    updates = ", ".join(
        f"{col} = EXCLUDED.{col}" for col in cols if col not in pk
    )
    conflict = f"ON CONFLICT ({pk_sql}) DO UPDATE SET {updates}" if updates else (
        f"ON CONFLICT ({pk_sql}) DO NOTHING"
    )
    insert_sql = (
        f"INSERT INTO public.{table} ({col_sql}) VALUES %s {conflict}"
    )

    merged = 0
    processed = 0
    while True:
        # ctid lets us delete exactly the chunk we just merged, without
        # relying on a staging primary key (staging tables intentionally have
        # none). Commit per chunk keeps HAProxy's idle timeout from cutting a
        # long-running 500k-row merge.
        cur.execute(
            f"SELECT ctid::text, {col_sql} FROM public.{staging} LIMIT {CHUNK}"
        )
        rows = cur.fetchall()
        if not rows:
            break
        ctids = [row[0] for row in rows]
        values = [row[1:] for row in rows]
        execute_values(cur, insert_sql, values, page_size=min(CHUNK, 5000))
        merged += len(values)
        cur.execute(
            f"DELETE FROM public.{staging} WHERE ctid = ANY(%s::tid[])",
            (ctids,),
        )
        conn.commit()
        processed += len(rows)
        print(
            f"{table}: merged chunk rows={len(rows)} total={processed}/{staged}",
            flush=True,
        )

    cur.execute(f"TRUNCATE public.{staging}")
    conn.commit()
    return staged, merged


def truncate_all() -> dict[str, int]:
    """Truncate all silver staging tables across configured databases."""
    truncated: dict[str, int] = {}
    for database, dbname in DATABASES.items():
        conn = connect(dbname)
        try:
            with conn.cursor() as cur:
                n = truncate_staging(cur, database)
                conn.commit()
                truncated[database] = n
                print(f"{database}: truncated {n} staging tables", flush=True)
        except Exception:
            try:
                conn.rollback()
            except Exception:
                pass
            raise
        finally:
            conn.close()
    return truncated


def merge_all(run_id: str | None = None) -> dict[str, dict]:
    """Idempotently upsert all staging tables into target silver tables."""
    counts: dict[str, dict] = {}
    for database, dbname in DATABASES.items():
        conn = connect(dbname)
        try:
            with conn.cursor() as cur:
                for table in TABLES[database]:
                    staged, merged = merge_table(conn, cur, table)
                    counts[f"{database}.{table}"] = {
                        "staged": staged,
                        "merged": merged,
                    }
                    if staged:
                        print(
                            f"{database}.{table}: staged={staged} merged={merged}",
                            flush=True,
                        )
                conn.commit()
        except Exception:
            try:
                conn.rollback()
            except Exception:
                pass
            raise
        finally:
            conn.close()

    if run_id and counts:
        run_log.safe_record_row_counts(run_id, counts)
    return counts


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--truncate-only", action="store_true")
    ap.add_argument("--run-id")
    args = ap.parse_args()

    if args.truncate_only:
        truncate_all()
        return

    merge_all(run_id=args.run_id)


if __name__ == "__main__":
    main()
