# Runbook: Streaming (NATS → Consumer → Silver)

Operasi jalur streaming: broker NATS JetStream, `seaweedfs-bridge`, `consumer`,
DLQ, dan backfill objek bronze. Terkait alert **B** (`StreamLagOrStale`),
**E** (`DlqMessagesPresent`), dan `ServiceDown`.

Referensi kode: `consumer/bronze_consumer.py`, `seaweedfs/bridge/app.py`,
`tools/replay_dlq.py`, `tools/backfill_bronze.py`, `docs/silver-consumer.md`,
`docs/adr/ADR-01-broker.md`.

---

## 1. Cek Cepat

```bash
# Status container
docker compose -f compose.dev.yaml --profile dev ps

# Stream & consumer JetStream (jumlah pesan, pending, DLQ)
curl -s http://127.0.0.1:8222/jsz?streams=true\&consumers=true | jq \
  '{streams: [.stream_detail[] | {name, messages}],
    consumers: [.stream_detail[].consumer_detail[]? | {stream_name, name, num_pending, num_ack_pending}]}'

# Daftar stream
docker compose -f compose.dev.yaml --profile dev run --rm --entrypoint nats \
  nats-init -s nats:4222 stream ls

# DLQ
python3 tools/replay_dlq.py --list --limit 20

# Log consumer
docker compose -f compose.dev.yaml --profile dev logs --tail=100 consumer

# Heartbeat consumer (umur file < 1800 s = sehat)
docker exec wmata-lateness-consumer-1 \
  python3 -c "import os,time; p='/work/consumer_heartbeat'; print(os.path.exists(p) and time.time()-os.path.getmtime(p))"

# Health ringkas (butuh API key operator)
curl -s -H "X-API-Key: $API_OPERATOR_KEY" http://127.0.0.1:18000/v1/ops/overview | jq '.services_tiered'
```

Metrik terkait: `jetstream_consumer_num_pending`,
`jetstream_stream_total_messages`, `wmata_stream_events_total{status=...}`,
`wmata_stream_processing_lag_seconds`, `wmata_stream_last_event_timestamp`.

---

## 2. Diagnosa

| Gejala | Kemungkinan penyebab | Cek |
|---|---|---|
| `num_pending > 1000` (3 m) | consumer mati/lambat, Spark worker bermasalah, DB lambat | log consumer, status `spark-worker`, `CONSUMER_SPARK_MODE` |
| Freshness stale > 5 m | poller berhenti, bridge mati, tidak ada upload objek | heartbeat poller, log `seaweedfs-bridge`, isi bucket |
| DLQ bertambah | JSON rusak, event terlambat (> `ALLOWED_LATENESS_MIN=20`), gagal 3× (`max_deliver_exceeded`) | `tools/replay_dlq.py --list` (kolom `reason`, `error`) |
| Event hilang setelah consumer restart | state dedup/watermark rusak, volume `consumer-state` hilang | `/work/consumer_state.json` |
| Event tidak muncul dari upload S3 | `seaweedfs-bridge` tidak menerima webhook / NATS mati | log bridge, `nats` health |

---

## 3. Tindakan Pemulihan

### 3.1 Restart consumer

```bash
docker compose -f compose.dev.yaml --profile dev restart consumer
```

Pesan pending akan diproses ulang dari posisi durable terakhir. Aman diulang
karena dedup `bucket|key|etag` (TTL 72 jam) + upsert `ON CONFLICT`.

### 3.2 Replay DLQ

```bash
# Lihat isi
python3 tools/replay_dlq.py --list --limit 50

# Dry-run filter tertentu
python3 tools/replay_dlq.py --replay --bucket wmata --reason late_event --dry-run

# Replay (tag source="replay", Nats-Msg-Id deterministik)
python3 tools/replay_dlq.py --replay --bucket wmata --reason max_deliver_exceeded --limit 50

# Opsional: hapus pesan setelah berhasil di-replay
python3 tools/replay_dlq.py --replay --bucket wmata --limit 50 --delete-after-replay
```

Untuk `malformed_json`: perbaiki sumber/payload dulu, replay tidak akan berhasil
bila payload tetap rusak.

### 3.3 Purge DLQ (setelah insiden selesai)

Hanya lakukan bila pesan sudah ditangani atau memang tidak bisa diproses.
Alert `DlqMessagesPresent` dan status Tier-1 degraded akan kembali normal.

```bash
docker compose -f compose.dev.yaml --profile dev run --rm --entrypoint nats \
  nats-init -s nats:4222 stream purge wmata-dlq -f
```

### 3.4 Backfill objek bronze yang terlewat

```bash
# Preview
docker run --rm --network wmata-lateness_wmata-lateness-dev \
  --env-file .env -v "$PWD/tools:/app/tools:ro" \
  wmata-lateness-consumer python3 /app/tools/backfill_bronze.py \
  --since 2020-01-06T00:00:00Z --until 2020-01-07T00:00:00Z --limit 5 --dry-run

# Publish event
docker run --rm --network wmata-lateness_wmata-lateness-dev \
  --env-file .env -v "$PWD/tools:/app/tools:ro" \
  wmata-lateness-consumer python3 /app/tools/backfill_bronze.py \
  --since 2020-01-06T00:00:00Z --until 2020-01-07T00:00:00Z --limit 5
```

Alternatif di host (butuh modul `nats`/`boto3`): set
`NATS_URL=nats://127.0.0.1:4222` dan
`SEAWEEDFS_S3_ENDPOINT=http://127.0.0.1:8333`.

### 3.5 Reset state dedup/watermark consumer

Hanya bila state korup atau watermark macet. Backup dulu.

```bash
docker cp wmata-lateness-consumer-1:/work/consumer_state.json /tmp/consumer_state.bak.json
docker compose -f compose.dev.yaml --profile dev stop consumer
docker run --rm -v wmata-lateness_consumer-state:/work alpine \
  sh -c 'printf "{\"keys\":{},\"watermarks\":{}}" > /work/consumer_state.json'
docker compose -f compose.dev.yaml --profile dev start consumer
```

Efek: event dalam 72 jam terakhir bisa diproses ulang; upsert idempoten
mencegah duplikat di Silver. Watermark kosong membuat cek late-event longgar
sampai watermark terbentuk lagi dari event baru.

### 3.6 Spark worker bermasalah

```bash
docker compose -f compose.dev.yaml --profile dev restart spark-worker
```

Bila `CONSUMER_SPARK_MODE=persistent` dan SparkSession macet, consumer
melakukan reset otomatis pada error fatal; fallback ke mode `submit` bisa
diatur lewat env `CONSUMER_SPARK_MODE` (`docs/benchmark.md`).

---

## 4. Verifikasi

```bash
# Pending turun & DLQ 0
curl -s http://127.0.0.1:8222/jsz?streams=true\&consumers=true | jq \
  '[.stream_detail[] | {name, messages}]'

# Data masuk Silver
docker compose -f compose.dev.yaml --profile dev exec -T spock-silver-1 \
  psql -U postgres -d wmata -At \
  -c "SELECT count(*), max(snapshot_ts) FROM public.bus_trip_snapshot;"

# Alert kembali RESOLVED
curl -s http://127.0.0.1:8880/api/v1/alerts | jq '.data.alerts[] | {alertname, state}'
```

---

## 5. Batasan yang Diketahui

- JetStream single-partition per subject; tidak ada ordering lintas subject.
- `duplicate_window` broker hanya 2 menit; dedup jangka panjang bergantung state
  consumer (TTL 72 jam).
- Setelah TTL 72 jam, replay objek yang sama tetap aman karena upsert, tetapi
  bukan karena dedup.
- Backup (`tools/backup.sh`) tidak menyimpan message body NATS; pemulihan pesan
  yang hilang bergantung pada objek bronze + `tools/backfill_bronze.py`.
- Bridge/NATS tidak memakai TLS di host demo (`docs/security_audit.md`).

---

## 6. Referensi

- `consumer/bronze_consumer.py` — dedup, watermark, DLQ, ack/nak
- `tools/replay_dlq.py`, `tools/backfill_bronze.py`, `tools/proof_drills.sh bad-data`
- `docs/silver-consumer.md`, `docs/adr/ADR-01-broker.md`
- `docs/runbooks/alerts.md` — Alert B & E
- `docs/service_boundaries.md` — kontrak integrasi broker ↔ silver
