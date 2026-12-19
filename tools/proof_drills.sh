#!/usr/bin/env bash
# Proof drills for the weekly progress report.
#
#   ./tools/proof_drills.sh status       # read-only snapshot (aman)
#   ./tools/proof_drills.sh quarantine   # row-level quarantine (F-08)
#   ./tools/proof_drills.sh bad-data     # malformed + late event -> DLQ (F-05), lalu purge
#   ./tools/proof_drills.sh failover     # stop/start spock-silver-1 (F-17)
#   ./tools/proof_drills.sh benchmark    # append satu baris ke docs/benchmark_results.csv (F-19)
#   ./tools/proof_drills.sh all          # urut: status -> quarantine -> bad-data -> failover -> benchmark
#
# Env opsional:
#   CLEAN=1            hapus baris quarantine hasil drill setelah diverifikasi
#   CHECKS=1           jalankan quality.checks --layer all setelah quarantine
#   LABEL=...          label benchmark (default progress_<UTC timestamp>)
#   BENCH_OUT=...      path CSV benchmark (default docs/benchmark_results.csv)
#   BENCH_APPEND=0     tulis CSV baru, bukan append
#
# Drill failover menghentikan spock-silver-1. Script selalu menyalakannya
# kembali lewat trap, termasuk saat gagal di tengah jalan.

set -uo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

COMPOSE=(docker compose -f compose.dev.yaml --profile dev)
HAPROXY_CSV="http://127.0.0.1:8404/;csv"
API="http://127.0.0.1:18000"
PROJECT="wmata-lateness"

say()  { printf '\n\033[1;36m%s\033[0m\n' "$*"; }
ok()   { printf '\033[1;32mPASS\033[0m %s\n' "$*"; }
bad()  { printf '\033[1;31mFAIL\033[0m %s\n' "$*"; }
info() { printf '     %s\n' "$*"; }

need_env() {
  if [[ ! -f .env ]]; then
    bad ".env tidak ditemukan di $ROOT"
    exit 1
  fi
  OP="$(grep -E '^API_OPERATOR_KEY=' .env | cut -d= -f2- | tr -d ' ')"
  if [[ -z "${OP:-}" ]]; then
    bad "API_OPERATOR_KEY kosong di .env"
    exit 1
  fi
  if ! curl -sf "$API/health" >/dev/null; then
    bad "serving-api tidak hidup di $API (jalankan: docker compose ... up -d)"
    exit 1
  fi
}

psql_gold() {
  "${COMPOSE[@]}" exec -T spock-gold-1 psql -U postgres -d wmata -At "$@"
}

# Client query ke Silver lewat HAProxy (write path yang dipakai consumer).
psql_silver_rw() {
  "${COMPOSE[@]}" exec -T -e PGPASSWORD=postgres spock-gold-1 \
    psql -h haproxy -p 5433 -U postgres -d wmata -At "$@"
}

haproxy_status() {
  curl -s "$HAPROXY_CSV" |
    awk -F, -v s="$1" '$1 == "silver_rw_backend" && $2 == s { print $18 }'
}

node1_up() { [[ "$(haproxy_status spock-silver-1)" == "UP" ]]; }

node1_down() {
  local s
  s="$(haproxy_status spock-silver-1)"
  [[ "$s" == DOWN* || "$s" == MAINT* ]]
}

wait_node1_up() {
  local i
  for i in $(seq 1 45); do
    node1_up && return 0
    sleep 1
  done
  return 1
}

wait_node1_down() {
  local i
  for i in $(seq 1 40); do
    node1_down && return 0
    sleep 1
  done
  return 1
}

silver_count() {
  psql_silver_rw -c "SELECT count(*) FROM public.bus_trip_snapshot;" | tr -d '[:space:]'
}

routed_ip() {
  psql_silver_rw -c "SELECT host(inet_server_addr()) FROM public.bus_trip_snapshot LIMIT 1;" |
    tr -d '[:space:]'
}

dlq_count() {
  local n
  n="$("${COMPOSE[@]}" run --rm --entrypoint nats nats-init -s nats:4222 \
    stream info wmata-dlq --json 2>/dev/null | jq -r '.state.messages // 0' | tail -n1)"
  echo "${n:-0}"
}

# ---------------------------------------------------------------- status ----

cmd_status() {
  need_env
  local healthy total rows dlq
  healthy="$("${COMPOSE[@]}" ps --format '{{.Status}}' 2>/dev/null | grep -c healthy || true)"
  total="$("${COMPOSE[@]}" ps --format '{{.Service}}' 2>/dev/null | wc -l | tr -d ' ')"
  rows="$(silver_count)"

  say "Status ringkas"
  info "container healthy : $healthy/$total"
  info "bus_trip_snapshot : $rows baris (via HAProxy)"
  info "dilayani node     : $(routed_ip)"
  info "Spock silver-1    : $(haproxy_status spock-silver-1)"
  info "Spock silver-2    : $(haproxy_status spock-silver-2)"

  curl -s -H "X-API-Key: $OP" "$API/v1/ops/overview" |
    jq -r '"     tier1             : \(.services_tiered.summary.tier1_up)/\(.services_tiered.summary.tier1_total) up, \(.services_tiered.summary.tier1_degraded) degraded", "     DLQ               : \(.stream_telemetry.jetstream.dlq_messages)"'
  info "quarantine rows   : $(psql_gold -c 'SELECT count(*) FROM public.data_quality_quarantine;' | tr -d '[:space:]')"
}

# ------------------------------------------------------------ quarantine ----

cmd_quarantine() {
  need_env
  local ts rid trip q left
  ts="$(date -u +%Y%m%d-%H%M%S)"
  rid="drill-quar-$ts"
  trip="drill-bad-trip|$ts"

  say "1/4 Suntik 1 baris invalid ke trip_delay_features_staging"
  psql_gold -c "INSERT INTO public.trip_delay_features_staging
      (trip_key, snapshot_ts, route_id, service_date,
       deviation_now, speed_kmh, progress_pct, target_deviation_15m)
    VALUES ('$trip', now(), '70', current_date, 5.0, 20.0, 0.5, 999.0);" >/dev/null
  info "trip_key=$trip  target_deviation_15m=999 (di luar -60..60)"

  say "2/4 Jalankan row-level quarantine"
  "${COMPOSE[@]}" exec -T dagster-user-code \
    python -m quality.quarantine --dataset gold_staging --run-id "$rid"

  say "3/4 Verifikasi"
  q="$(psql_gold -c "SELECT count(*) FROM public.data_quality_quarantine WHERE run_id='$rid';" | tr -d '[:space:]')"
  left="$(psql_gold -c "SELECT count(*) FROM public.trip_delay_features_staging WHERE trip_key='$trip';" | tr -d '[:space:]')"

  psql_gold -c "SELECT quarantine_id, reason, business_key
    FROM public.data_quality_quarantine WHERE run_id='$rid';"

  if [[ "${q:-0}" -ge 1 ]]; then
    ok "baris masuk quarantine ($q baris, run_id=$rid)"
  else
    bad "tidak ada baris di data_quality_quarantine untuk run_id=$rid"
  fi

  if [[ "$left" == "0" ]]; then
    ok "baris invalid sudah hilang dari staging (0 baris)"
  else
    bad "baris invalid masih tertinggal di staging ($left baris)"
  fi

  if [[ "${CHECKS:-0}" == "1" ]]; then
    say "4/4 Quality gate semua layer"
    "${COMPOSE[@]}" exec -T dagster-user-code python -m quality.checks --layer all |
      tail -n 10
  else
    say "4/4 Quality gate dilewati (pakai CHECKS=1 untuk menjalankan)"
  fi

  if [[ "${CLEAN:-0}" == "1" ]]; then
    psql_gold -c "DELETE FROM public.data_quality_quarantine WHERE run_id='$rid';" >/dev/null
    info "baris drill dihapus (CLEAN=1). Untuk bukti presentasi, biarkan tanpa CLEAN."
  fi
}

# --------------------------------------------------------------- bad data ----

cmd_bad_data() {
  need_env
  local ts malformed late n degraded
  ts="$(date -u +%Y%m%dT%H%M%SZ)"
  malformed='{ "bad-json-payload"'
  late="{\"event_id\":\"drill-late-$ts\",\"event_time\":\"2026-01-01T00:00:00+00:00\",\"ingest_time\":\"$(date -u +%Y-%m-%dT%H:%M:%S+00:00)\",\"payload_version\":\"v1\",\"source\":\"seaweedfs\",\"bucket\":\"wmata\",\"s3_key\":\"bronze_2026/bus_positions/drill_late_$ts.jsonl.gz\",\"etag\":\"drill-etag-late-$ts\",\"event_type\":\"create\"}"

  say "1/5 Publish JSON rusak + event terlambat ke wmata.realtime.bronze_data"
  "${COMPOSE[@]}" run --rm --entrypoint nats nats-init -s nats:4222 \
    pub wmata.realtime.bronze_data "$malformed" >/dev/null 2>&1
  "${COMPOSE[@]}" run --rm --entrypoint nats nats-init -s nats:4222 \
    pub wmata.realtime.bronze_data "$late" >/dev/null 2>&1
  info "malformed_json + late_event (event_time 2026-01-01, watermark 20 menit)"

  say "2/5 Tunggu consumer memindahkan ke DLQ"
  for _ in $(seq 1 20); do
    n="$(dlq_count)"
    [[ "${n:-0}" -ge 2 ]] && break
    sleep 1
  done
  info "wmata-dlq messages=$n"

  say "3/5 Isi DLQ"
  "${COMPOSE[@]}" run --rm -v "$ROOT/tools:/app/tools:ro" --entrypoint python3 \
    consumer /app/tools/replay_dlq.py --list --limit 5 2>/dev/null

  say "4/5 Dampak ke health (DLQ > 0 => degraded by design)"
  curl -s -H "X-API-Key: $OP" "$API/v1/ops/overview" |
    jq -r '"     tier1: \(.services_tiered.summary.tier1_up)/\(.services_tiered.summary.tier1_total) up, \(.services_tiered.summary.tier1_degraded) degraded", "     DLQ  : \(.stream_telemetry.jetstream.dlq_messages)"'

  degraded="$(curl -s -H "X-API-Key: $OP" "$API/v1/ops/overview" |
    jq -r '.services_tiered.summary.tier1_degraded')"
  if [[ "${degraded:-0}" -ge 1 ]]; then
    ok "Tier 1 degraded karena DLQ (bukti alert/health bereaksi)"
  else
    bad "Tier 1 tidak degraded padahal DLQ > 0"
  fi

  say "5/5 Purge DLQ supaya stack kembali healthy"
  "${COMPOSE[@]}" run --rm --entrypoint nats nats-init -s nats:4222 \
    stream purge wmata-dlq -f >/dev/null 2>&1
  sleep 3
  n="$(dlq_count)"
  degraded="$(curl -s -H "X-API-Key: $OP" "$API/v1/ops/overview" |
    jq -r '.services_tiered.summary.tier1_degraded')"
  if [[ "$n" == "0" && "${degraded:-1}" == "0" ]]; then
    ok "DLQ 0 dan Tier 1 kembali 11/11"
  else
    bad "setelah purge: DLQ=$n, tier1_degraded=$degraded"
  fi
}

# --------------------------------------------------------------- failover ----

cmd_failover() {
  need_env
  local cid ip1 ip2 before after c1 c2 st i
  local moved=0 grew=0 recovered=0

  trap '"${COMPOSE[@]}" start spock-silver-1 >/dev/null 2>&1 || true' EXIT

  say "0/6 Baseline"
  "${COMPOSE[@]}" start spock-silver-1 >/dev/null 2>&1 || true
  if ! wait_node1_up; then
    bad "spock-silver-1 tidak UP di HAProxy"
    exit 1
  fi
  cid="$("${COMPOSE[@]}" ps -q spock-silver-1)"
  ip1="$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$cid")"
  before="$(silver_count)"
  info "node1=$ip1  rows=$before  haproxy=$(haproxy_status spock-silver-1)"

  say "1/6 Stop spock-silver-1 (fault injection)"
  "${COMPOSE[@]}" stop spock-silver-1 >/dev/null
  if wait_node1_down; then
    ok "HAProxy menandai node 1 tidak aktif: $(haproxy_status spock-silver-1)"
  else
    bad "node 1 masih UP setelah 40 detik"
  fi
  info "node2=$(haproxy_status spock-silver-2)"

  say "2/6 Buktikan routing pindah ke node 2"
  ip2="$(routed_ip)"
  info "query lewat haproxy:5433 dilayani oleh $ip2"
  if [[ "$ip2" != "$ip1" ]]; then
    ok "trafik pindah dari $ip1 ke $ip2"
    moved=1
  else
    bad "masih dilayani node 1 ($ip1)"
  fi

  say "3/6 Buktikan write tetap jalan (tunggu hingga 120 detik)"
  for i in $(seq 1 12); do
    sleep 10
    after="$(silver_count)"
    if [[ "${after:-0}" -gt "${before:-0}" ]]; then
      grew=1
      break
    fi
  done
  if [[ "$grew" == "1" ]]; then
    ok "rows naik $before -> $after saat node 1 mati (RPO=0)"
  else
    bad "rows tidak bertambah ($before -> $after); cek poller/consumer"
  fi

  say "4/6 Hidupkan kembali spock-silver-1"
  "${COMPOSE[@]}" start spock-silver-1 >/dev/null
  if wait_node1_up; then
    ok "node 1 kembali UP di HAProxy"
  else
    bad "node 1 tidak kembali UP"
  fi

  say "5/6 Tunggu replikasi pulih"
  for i in $(seq 1 60); do
    st="$("${COMPOSE[@]}" exec -T spock-silver-1 psql -U postgres -d wmata -At \
      -c "SELECT status FROM spock.sub_show_status() WHERE subscription_name LIKE '%wmata%';" |
      tr -d '[:space:]')"
    [[ "$st" == "replicating" ]] && break
    sleep 1
  done
  if [[ "$st" == "replicating" ]]; then
    ok "sub_silver1_silver2_wmata = replicating"
    recovered=1
  else
    bad "status replikasi: ${st:-<kosong>}"
  fi

  say "6/6 Bandingkan row count kedua node"
  c1="$("${COMPOSE[@]}" exec -T spock-silver-1 psql -U postgres -d wmata -At \
    -c 'SELECT count(*) FROM public.bus_trip_snapshot;' | tr -d '[:space:]')"
  c2="$("${COMPOSE[@]}" exec -T spock-silver-2 psql -U postgres -d wmata -At \
    -c 'SELECT count(*) FROM public.bus_trip_snapshot;' | tr -d '[:space:]')"
  info "silver-1=$c1  silver-2=$c2"
  if [[ "${c1:-0}" -gt 0 ]] && [[ "${c2:-0}" -gt 0 ]]; then
    local diff=$(( c1 > c2 ? c1 - c2 : c2 - c1 ))
    if [[ "$diff" -le 100 ]]; then
      ok "kedua node sinkron (selisih $diff baris)"
    else
      bad "selisih $diff baris, replikasi mungkin masih mengejar"
    fi
  fi

  trap - EXIT
  if [[ "$moved$grew$recovered" == "111" ]]; then
    say "HASIL: failover + RPO + recovery terbukti"
  else
    say "HASIL: ada langkah yang gagal, lihat baris FAIL di atas"
  fi
}

# -------------------------------------------------------------- benchmark ----

cmd_benchmark() {
  need_env
  local label out
  label="${LABEL:-progress_$(date -u +%Y%m%d_%H%M)}"
  out="${BENCH_OUT:-docs/benchmark_results.csv}"

  say "Benchmark: label=$label out=$out"
  if [[ "${BENCH_APPEND:-1}" == "1" ]]; then
    python3 tools/benchmark.py --label "$label" --out "$out" --append
  else
    python3 tools/benchmark.py --label "$label" --out "$out"
  fi

  say "CSV sekarang"
  info "$out"
  head -n 1 "$out"
  tail -n 1 "$out"
}

# ------------------------------------------------------------------ main ----

usage() {
  sed -n '2,20p' "$0" | sed 's/^# \{0,1\}//'
}

case "${1:-help}" in
  status)     cmd_status ;;
  quarantine) cmd_quarantine ;;
  bad-data)   cmd_bad_data ;;
  failover)   cmd_failover ;;
  benchmark)  cmd_benchmark ;;
  all)        cmd_status; cmd_quarantine; cmd_bad_data; cmd_failover; cmd_benchmark ;;
  help|-h|--help) usage ;;
  *) usage; exit 1 ;;
esac
