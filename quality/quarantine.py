"""Row-level data quality quarantine gate (F-08).

Inspects staging rows before Gold merge, moves invalid rows with explicit
reasons into ``public.data_quality_quarantine``, and deletes them from staging
so corrupted records never contaminate curated Gold tables.

Usage:
  python -m quality.quarantine --dataset gold_staging --run-id <run_id>
"""

from __future__ import annotations

import argparse
import json
import os
import uuid
from typing import Any

import psycopg2
from psycopg2.extras import Json, RealDictCursor, execute_values

GOLD_HOST = os.environ.get("POSTGRES_GOLD_HOST", "haproxy")
GOLD_PORT = int(os.environ.get("POSTGRES_GOLD_PORT", "5434"))
GOLD_DB = os.environ.get("POSTGRES_DB_WMATA", "wmata")
GOLD_USER = os.environ.get("POSTGRES_GOLD_USER", "postgres")
GOLD_PASSWORD = os.environ.get("POSTGRES_GOLD_PASSWORD", "postgres")


def classify_gold_staging_row(row: dict[str, Any]) -> str | None:
    """Return a quarantine reason string if a staging row violates Gold rules, else None."""
    if not row.get("trip_key") or row.get("snapshot_ts") is None:
        return "null_primary_key"
    if not row.get("route_id") or row.get("service_date") is None:
        return "null_required_dimension"

    target = row.get("target_deviation_15m")
    if target is None:
        return "null_target_deviation_15m"
    try:
        t_val = float(target)
        if t_val < -60.0 or t_val > 60.0:
            return "out_of_range_target_deviation_15m"
    except (TypeError, ValueError):
        return "invalid_target_type"

    dev_now = row.get("deviation_now")
    if dev_now is not None:
        d_val = float(dev_now)
        if d_val < -60.0 or d_val > 60.0:
            return "out_of_range_deviation_now"

    prog = row.get("progress_pct")
    if prog is not None:
        p_val = float(prog)
        if p_val < 0.0 or p_val > 1.0:
            return "out_of_range_progress_pct"

    spd = row.get("speed_kmh")
    if spd is not None:
        s_val = float(spd)
        if s_val < 0.0 or s_val > 120.0:
            return "out_of_range_speed_kmh"

    return None


def quarantine_gold_staging(run_id: str | None = None) -> dict[str, Any]:
    """Scan trip_delay_features_staging, quarantine invalid rows, and clean staging."""
    rid = run_id or f"dq-quar-{uuid.uuid4().hex[:12]}"
    conn = psycopg2.connect(
        host=GOLD_HOST,
        port=GOLD_PORT,
        dbname=GOLD_DB,
        user=GOLD_USER,
        password=GOLD_PASSWORD,
        connect_timeout=10,
    )
    quarantined_rows: list[tuple] = []
    bad_ctids: list[str] = []
    reason_counts: dict[str, int] = {}

    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(
                """
                SELECT ctid::text AS _ctid, *
                FROM public.trip_delay_features_staging
                WHERE trip_key IS NULL
                   OR snapshot_ts IS NULL
                   OR route_id IS NULL
                   OR service_date IS NULL
                   OR target_deviation_15m IS NULL
                   OR target_deviation_15m < -60 OR target_deviation_15m > 60
                   OR deviation_now < -60 OR deviation_now > 60
                   OR progress_pct < 0 OR progress_pct > 1
                   OR speed_kmh < 0 OR speed_kmh > 120
                """
            )
            candidates = cur.fetchall()

        for row in candidates:
            ctid = str(row.pop("_ctid"))
            reason = classify_gold_staging_row(dict(row)) or "quality_rule_violation"
            reason_counts[reason] = reason_counts.get(reason, 0) + 1
            bkey = f"{row.get('trip_key') or 'NULL'}|{row.get('snapshot_ts') or 'NULL'}"
            qid = f"{rid}:{uuid.uuid4().hex[:10]}"
            clean_payload = {
                k: (v.isoformat() if hasattr(v, "isoformat") else v)
                for k, v in row.items()
            }
            quarantined_rows.append(
                (
                    qid,
                    rid,
                    "gold_staging",
                    "trip_delay_features_staging",
                    bkey,
                    reason,
                    Json(clean_payload),
                )
            )
            bad_ctids.append(ctid)

        if quarantined_rows:
            with conn.cursor() as cur:
                execute_values(
                    cur,
                    """
                    INSERT INTO public.data_quality_quarantine
                      (quarantine_id, run_id, layer, dataset, business_key, reason, raw_payload)
                    VALUES %s
                    ON CONFLICT (quarantine_id) DO NOTHING
                    """,
                    quarantined_rows,
                    page_size=500,
                )
                cur.execute(
                    "DELETE FROM public.trip_delay_features_staging WHERE ctid = ANY(%s::tid[])",
                    (bad_ctids,),
                )
            conn.commit()
    finally:
        conn.close()

    return {
        "run_id": rid,
        "dataset": "trip_delay_features_staging",
        "quarantined_count": len(quarantined_rows),
        "reasons": reason_counts,
    }


def main() -> int:
    ap = argparse.ArgumentParser(description="Run row-level data quality quarantine")
    ap.add_argument("--dataset", choices=["gold_staging"], default="gold_staging")
    ap.add_argument("--run-id", default=None)
    args = ap.parse_args()

    result = quarantine_gold_staging(run_id=args.run_id)
    print(json.dumps(result, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
