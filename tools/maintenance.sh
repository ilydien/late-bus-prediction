#!/usr/bin/env bash
set -euo pipefail

# Routine maintenance: reclaim dead tuples after heavy upserts and refresh the
# data-quality panel so /pipeline never shows a stale audit.
#
# Usage:
#   ./tools/maintenance.sh              # vacuum + quality audit
#   ./tools/maintenance.sh --vacuum     # vacuum only
#   ./tools/maintenance.sh --quality    # quality audit only

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

MODE="${1:---all}"
COMPOSE=(docker compose -f "$ROOT_DIR/compose.dev.yaml" --profile dev)

TABLES_GOLD="public.model_predictions public.trip_delay_features public.trip_delay_features_staging public.route_hourly_delay public.route_daily_reliability public.pipeline_runs public.data_quality_runs public.data_quality_quarantine"
TABLES_SILVER_WMATA="public.bus_trip_snapshot public.route_stats public.bus_trip_snapshot_staging public.route_stats_staging"
TABLES_SILVER_TRAFFIC="public.tomtom_flow_segment public.tomtom_traffic_incident public.ddot_aadt_2020 public.ddot_am_speed_2019 public.ddot_taz"

vacuum_table() {
  local svc="$1" db="$2"; shift 2
  for t in "$@"; do
    "${COMPOSE[@]}" exec -T "$svc" psql -U postgres -d "$db" -q -c "VACUUM (ANALYZE) $t;" >/dev/null
  done
}

vacuum() {
  echo "==> VACUUM (ANALYZE) gold ..."
  vacuum_table spock-gold-1 wmata $TABLES_GOLD
  echo "==> VACUUM (ANALYZE) silver wmata ..."
  vacuum_table spock-silver-1 wmata $TABLES_SILVER_WMATA
  echo "==> VACUUM (ANALYZE) silver traffic ..."
  vacuum_table spock-silver-1 traffic $TABLES_SILVER_TRAFFIC
  echo "==> dead tuples after vacuum:"
  "${COMPOSE[@]}" exec -T spock-gold-1 psql -U postgres -d wmata -At -c \
    "SELECT relname || '=' || n_dead_tup FROM pg_stat_user_tables WHERE schemaname='public' ORDER BY n_dead_tup DESC LIMIT 5;"
}

quality() {
  echo "==> Running data quality audit ..."
  docker exec -e PYTHONPATH=/opt/dagster/app \
    wmata-lateness-dagster-user-code-1 \
    python -m quality.checks --layer all
}

case "$MODE" in
  --vacuum) vacuum ;;
  --quality) quality ;;
  --all) vacuum; quality ;;
  *) echo "Unknown mode: $MODE"; exit 1 ;;
esac

echo "Maintenance complete."
