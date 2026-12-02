#!/usr/bin/env bash
set -euo pipefail

# Verify checksums and restore state from a backup created by tools/backup.sh.
# Usage:
#   ./tools/restore.sh <backup_dir> [--verify-only | --db-gold | --db-silver | --db-infra | --s3 | --all]

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

if [[ $# -lt 1 ]]; then
  echo "Usage: $0 <backup_dir> [--verify-only | --db-gold | --db-silver | --db-infra | --s3 | --all]"
  exit 1
fi

BACKUP_DIR="$(cd "$1" && pwd)"
shift
MODE="${1:---all}"

COMPOSE=(docker compose -f "$ROOT_DIR/compose.dev.yaml" --profile dev)

echo "==> [1/3] Verifying backup checksums (SHA256SUMS)..."
(cd "$BACKUP_DIR" && sha256sum -c SHA256SUMS --quiet)
echo "Checksums verified OK."

if [[ "$MODE" == "--verify-only" ]]; then
  cat "$BACKUP_DIR/manifest.json"
  exit 0
fi

restore_gold() {
  echo "==> Restoring Gold PostgreSQL (wmata)..."
  "${COMPOSE[@]}" exec -T spock-gold-1 psql -U postgres -d wmata -c \
    "TRUNCATE public.model_predictions, public.model_performance_daily, public.trip_delay_features, public.trip_delay_features_staging, public.route_hourly_delay, public.route_daily_reliability, public.route_ddot_features, public.training_watermark, public.data_quality_runs, public.pipeline_runs RESTART IDENTITY CASCADE;"
  gunzip -c "$BACKUP_DIR/db/gold_wmata.sql.gz" | "${COMPOSE[@]}" exec -T spock-gold-1 psql -U postgres -d wmata -v ON_ERROR_STOP=0 >/dev/null
}

restore_silver() {
  echo "==> Restoring Silver PostgreSQL (wmata & traffic)..."
  "${COMPOSE[@]}" exec -T spock-silver-1 psql -U postgres -d wmata -c \
    "TRUNCATE public.bus_trip_snapshot, public.route_stats, public.bus_trip_snapshot_staging, public.route_stats_staging CASCADE;"
  gunzip -c "$BACKUP_DIR/db/silver_wmata.sql.gz" | "${COMPOSE[@]}" exec -T spock-silver-1 psql -U postgres -d wmata -v ON_ERROR_STOP=0 >/dev/null

  "${COMPOSE[@]}" exec -T spock-silver-1 psql -U postgres -d traffic -c \
    "TRUNCATE public.tomtom_flow_segment, public.tomtom_traffic_incident, public.ddot_aadt_2020, public.ddot_am_speed_2019, public.ddot_taz CASCADE;"
  gunzip -c "$BACKUP_DIR/db/silver_traffic.sql.gz" | "${COMPOSE[@]}" exec -T spock-silver-1 psql -U postgres -d traffic -v ON_ERROR_STOP=0 >/dev/null
}

restore_infra() {
  echo "==> Restoring Infra PostgreSQL (mlflow_db)..."
  gunzip -c "$BACKUP_DIR/db/infra_mlflow_db.sql.gz" | "${COMPOSE[@]}" exec -T postgres-infra psql -U postgres -d mlflow_db >/dev/null
}

restore_s3() {
  echo "==> Restoring SeaweedFS S3 objects..."
  docker run --rm --network wmata-lateness_wmata-lateness-dev \
    -v "$BACKUP_DIR/s3/objects:/backup_s3:ro" \
    -e SEAWEEDFS_ACCESS_KEY="${SEAWEEDFS_ACCESS_KEY:-seaweedfs-access-key}" \
    -e SEAWEEDFS_SECRET_KEY="${SEAWEEDFS_SECRET_KEY:-seaweedfs-secret-key}" \
    wmata-lateness-consumer:latest python3 - <<'PY'
import os, pathlib, boto3
from botocore.config import Config

s3 = boto3.client(
    "s3",
    endpoint_url="http://seaweedfs:8333",
    aws_access_key_id=os.environ["SEAWEEDFS_ACCESS_KEY"],
    aws_secret_access_key=os.environ["SEAWEEDFS_SECRET_KEY"],
    config=Config(s3={"addressing_style": "path"}),
)
root = pathlib.Path("/backup_s3")
uploaded = 0
for bucket_dir in root.iterdir():
    if not bucket_dir.is_dir():
        continue
    bucket = bucket_dir.name
    for fpath in bucket_dir.rglob("*"):
        if fpath.is_file():
            key = fpath.relative_to(bucket_dir).as_posix()
            s3.upload_file(str(fpath), bucket, key)
            uploaded += 1
print(f"Restored {uploaded} S3 objects")
PY
}

echo "==> [2/3] Executing restore ($MODE)..."
case "$MODE" in
  --db-gold) restore_gold ;;
  --db-silver) restore_silver ;;
  --db-infra) restore_infra ;;
  --s3) restore_s3 ;;
  --all)
    restore_infra
    restore_silver
    restore_gold
    restore_s3
    ;;
  *)
    echo "Unknown mode: $MODE"
    exit 1
    ;;
esac

echo "==> [3/3] Verifying post-restore DB counts & digest..."
python3 - "$BACKUP_DIR" <<'PY'
import json, pathlib, subprocess, sys
before = json.loads((pathlib.Path(sys.argv[1]) / "db/counts.json").read_text())

def q(svc, db, sql):
    cmd = ["docker", "compose", "-f", "compose.dev.yaml", "--profile", "dev", "exec", "-T", svc, "psql", "-U", "postgres", "-d", db, "-At", "-c", sql]
    return subprocess.check_output(cmd, text=True).strip()

after = {
    "silver_wmata_bus_trip_snapshot": int(q("spock-silver-1", "wmata", "SELECT count(*) FROM public.bus_trip_snapshot;") or 0),
    "silver_wmata_route_stats": int(q("spock-silver-1", "wmata", "SELECT count(*) FROM public.route_stats;") or 0),
    "silver_traffic_tomtom_flow": int(q("spock-silver-1", "traffic", "SELECT count(*) FROM public.tomtom_flow_segment;") or 0),
    "silver_traffic_tomtom_incidents": int(q("spock-silver-1", "traffic", "SELECT count(*) FROM public.tomtom_traffic_incident;") or 0),
    "gold_trip_delay_features": int(q("spock-gold-1", "wmata", "SELECT count(*) FROM public.trip_delay_features;") or 0),
    "gold_model_predictions": int(q("spock-gold-1", "wmata", "SELECT count(*) FROM public.model_predictions;") or 0),
    "gold_pipeline_runs": int(q("spock-gold-1", "wmata", "SELECT count(*) FROM public.pipeline_runs;") or 0),
    "gold_predictions_digest": q("spock-gold-1", "wmata", "SELECT coalesce(md5(string_agg(input_record_id || ':' || round(predicted_delay_min::numeric, 4)::text, ',' ORDER BY input_record_id, model_version)), 'empty') FROM (SELECT input_record_id, model_version, predicted_delay_min FROM public.model_predictions ORDER BY input_record_id, model_version LIMIT 2000) t;"),
}
print("BEFORE:", json.dumps(before, indent=2))
print("AFTER :", json.dumps(after, indent=2))
PY
