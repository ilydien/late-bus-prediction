#!/usr/bin/env bash
set -euo pipefail

# Backup critical platform state:
#   - PostgreSQL databases (infra: dagster_db/mlflow_db, silver: wmata/traffic, gold: wmata)
#   - SeaweedFS S3 objects (mlflow artifacts, traffic, bronze_2026, gold_parquet; optional --full-s3 for bronze_2020)
#   - NATS JetStream metadata + consumer/poller persistent state files
#   - Platform configuration snapshot + SHA256SUMS + manifest.json

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

FULL_S3=false
OUT_DIR=""
for arg in "$@"; do
  case "$arg" in
    --full-s3) FULL_S3=true ;;
    *) OUT_DIR="$arg" ;;
  esac
done

TS="$(date -u +%Y%m%dT%H%M%SZ)"
BACKUP_DIR="${OUT_DIR:-/tmp/opencode/wmata-backups/$TS}"
mkdir -p "$BACKUP_DIR/db" "$BACKUP_DIR/s3" "$BACKUP_DIR/state" "$BACKUP_DIR/config"

COMPOSE=(docker compose -f "$ROOT_DIR/compose.dev.yaml" --profile dev)

echo "==> [1/5] Backing up PostgreSQL databases..."
"${COMPOSE[@]}" exec -T postgres-infra pg_dump -U postgres -d dagster_db --clean --if-exists | gzip > "$BACKUP_DIR/db/infra_dagster_db.sql.gz"
"${COMPOSE[@]}" exec -T postgres-infra pg_dump -U postgres -d mlflow_db --clean --if-exists | gzip > "$BACKUP_DIR/db/infra_mlflow_db.sql.gz"
"${COMPOSE[@]}" exec -T spock-silver-1 pg_dump -U postgres -d wmata --schema=public --no-owner --no-privileges | gzip > "$BACKUP_DIR/db/silver_wmata.sql.gz"
"${COMPOSE[@]}" exec -T spock-silver-1 pg_dump -U postgres -d traffic --schema=public --no-owner --no-privileges | gzip > "$BACKUP_DIR/db/silver_traffic.sql.gz"
"${COMPOSE[@]}" exec -T spock-gold-1 pg_dump -U postgres -d wmata --schema=public --no-owner --no-privileges | gzip > "$BACKUP_DIR/db/gold_wmata.sql.gz"

echo "==> [2/5] Capturing DB row-count & content checksums..."
DB_COUNTS_JSON="$(python3 - <<'PY'
import json, subprocess

def q(svc, db, sql):
    cmd = ["docker", "compose", "-f", "compose.dev.yaml", "--profile", "dev", "exec", "-T", svc, "psql", "-U", "postgres", "-d", db, "-At", "-c", sql]
    return subprocess.check_output(cmd, text=True).strip()

counts = {
    "silver_wmata_bus_trip_snapshot": int(q("spock-silver-1", "wmata", "SELECT count(*) FROM public.bus_trip_snapshot;") or 0),
    "silver_wmata_route_stats": int(q("spock-silver-1", "wmata", "SELECT count(*) FROM public.route_stats;") or 0),
    "silver_traffic_tomtom_flow": int(q("spock-silver-1", "traffic", "SELECT count(*) FROM public.tomtom_flow_segment;") or 0),
    "silver_traffic_tomtom_incidents": int(q("spock-silver-1", "traffic", "SELECT count(*) FROM public.tomtom_traffic_incident;") or 0),
    "gold_trip_delay_features": int(q("spock-gold-1", "wmata", "SELECT count(*) FROM public.trip_delay_features;") or 0),
    "gold_model_predictions": int(q("spock-gold-1", "wmata", "SELECT count(*) FROM public.model_predictions;") or 0),
    "gold_pipeline_runs": int(q("spock-gold-1", "wmata", "SELECT count(*) FROM public.pipeline_runs;") or 0),
    "gold_predictions_digest": q("spock-gold-1", "wmata", "SELECT coalesce(md5(string_agg(input_record_id || ':' || round(predicted_delay_min::numeric, 4)::text, ',' ORDER BY input_record_id, model_version)), 'empty') FROM (SELECT input_record_id, model_version, predicted_delay_min FROM public.model_predictions ORDER BY input_record_id, model_version LIMIT 2000) t;"),
}
print(json.dumps(counts))
PY
)"
echo "$DB_COUNTS_JSON" > "$BACKUP_DIR/db/counts.json"

echo "==> [3/5] Backing up SeaweedFS S3 inventory & critical buckets..."
"${COMPOSE[@]}" exec -T -e FULL_S3="$FULL_S3" consumer python3 - <<'PY' > "$BACKUP_DIR/s3/s3_manifest.json"
import json, os, boto3
from botocore.config import Config

s3 = boto3.client(
    "s3",
    endpoint_url=os.environ.get("SEAWEEDFS_S3_ENDPOINT", "http://seaweedfs:8333"),
    aws_access_key_id=os.environ.get("SEAWEEDFS_ACCESS_KEY", "seaweedfs-access-key"),
    aws_secret_access_key=os.environ.get("SEAWEEDFS_SECRET_KEY", "seaweedfs-secret-key"),
    config=Config(s3={"addressing_style": "path"}),
)
full_s3 = os.environ.get("FULL_S3", "false").lower() == "true"
manifest = {}
for bucket in ("wmata", "traffic", "mlflow"):
    items = []
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket):
        for obj in page.get("Contents", []):
            items.append({
                "key": obj["Key"],
                "size": obj["Size"],
                "etag": obj["ETag"].strip('"'),
                "last_modified": obj["LastModified"].isoformat(),
            })
    manifest[bucket] = {"count": len(items), "total_bytes": sum(i["size"] for i in items), "objects": items}
print(json.dumps(manifest, indent=2))
PY

mkdir -p "$BACKUP_DIR/s3/objects"
docker run --rm --network wmata-lateness_wmata-lateness-dev \
  -v "$BACKUP_DIR/s3/objects:/backup_s3" \
  -e FULL_S3="$FULL_S3" \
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
full_s3 = os.environ.get("FULL_S3", "false").lower() == "true"
prefixes_by_bucket = {
    "mlflow": [""],
    "traffic": [""],
    "wmata": [""] if full_s3 else ["bronze_2026/", "gold_parquet/", "reference/"],
}
downloaded = 0
for bucket, prefixes in prefixes_by_bucket.items():
    for pref in prefixes:
        paginator = s3.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=bucket, Prefix=pref):
            for obj in page.get("Contents", []):
                key = obj["Key"]
                dest = pathlib.Path("/backup_s3") / bucket / key
                dest.parent.mkdir(parents=True, exist_ok=True)
                s3.download_file(bucket, key, str(dest))
                downloaded += 1
print(f"Downloaded {downloaded} critical S3 objects")
PY

echo "==> [4/5] Backing up NATS metadata, consumer/poller state & configs..."
curl -sf "http://127.0.0.1:8222/jsz?streams=true&consumers=true" > "$BACKUP_DIR/state/nats_jsz.json" || echo "{}" > "$BACKUP_DIR/state/nats_jsz.json"
docker cp wmata-lateness-consumer-1:/work/consumer_state.json "$BACKUP_DIR/state/consumer_state.json" 2>/dev/null || echo "{}" > "$BACKUP_DIR/state/consumer_state.json"
docker cp wmata-lateness-tomtom-poller-1:/work/tomtom_quota_state.json "$BACKUP_DIR/state/tomtom_quota_state.json" 2>/dev/null || echo "{}" > "$BACKUP_DIR/state/tomtom_quota_state.json"
tar -czf "$BACKUP_DIR/config/configs_and_compose.tar.gz" configs compose.dev.yaml .env.example

echo "==> [5/5] Writing SHA256SUMS and manifest.json..."
(
  cd "$BACKUP_DIR"
  find db s3 state config -type f | sort | xargs sha256sum > SHA256SUMS
)
GIT_SHA="$(git rev-parse HEAD 2>/dev/null || echo unknown)"
python3 - "$BACKUP_DIR" "$TS" "$GIT_SHA" "$FULL_S3" <<'PY'
import json, pathlib, sys
bdir = pathlib.Path(sys.argv[1])
counts = json.loads((bdir / "db/counts.json").read_text())
s3m = json.loads((bdir / "s3/s3_manifest.json").read_text())
sums = (bdir / "SHA256SUMS").read_text().splitlines()
manifest = {
    "backup_timestamp_utc": sys.argv[2],
    "git_commit": sys.argv[3],
    "full_s3_included": sys.argv[4] == "true",
    "db_counts": counts,
    "s3_buckets": {k: {"count": v["count"], "total_bytes": v["total_bytes"]} for k, v in s3m.items()},
    "file_count": len(sums),
    "checksum_file": "SHA256SUMS",
}
(bdir / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
print("Backup complete:", bdir)
print(json.dumps(manifest, indent=2))
PY
