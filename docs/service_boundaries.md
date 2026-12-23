# Service Boundaries & Konsistensi Integrasi

Dokumen ini menjelaskan batas tanggung jawab antar service (service boundary) dan
mekanisme yang menjaga konsistensi data saat data menyeberang batas tersebut.
Isinya diturunkan dari kode di repo ini (`compose.dev.yaml`, `consumer/`, `spark/`,
`dlt/`, `serving/`, `ml/`, `governance/`) dan dokumen kontrak yang sudah ada
(`docs/batch_contract.md`, `docs/data_catalog.md`, `docs/recovery_runbook.md`).

---

## 1. Definisi

**Service boundary** adalah garis batas sebuah service: data apa yang ia miliki,
kontrak apa yang ia ekspos, data apa yang ia konsumsi, dan bagaimana kegagalannya
terisolasi. Boundary yang sehat membuat service bisa di-restart, di-scale, dan
gagal sendiri tanpa merusak service lain.

**Konsistensi integrasi** adalah jaminan bahwa data tetap benar ketika berpindah
antar boundary: tidak ada duplikat saat event diulang, urutan/late data ditangani
sesuai policy, perubahan skema terkendali, dan kegagalan di satu sisi tidak
meninggalkan data setengah jadi di sisi lain.

---

## 2. Peta Service Boundary

Semua service berjalan di network Docker `wmata-lateness-dev` dengan container dan
`mem_limit`/`cpus` masing-masing (`compose.dev.yaml`).

| Boundary | Service | Data yang dimiliki / ditulis | Interface masuk | Interface keluar | Isolasi kegagalan |
|---|---|---|---|---|---|
| **Ingest** | `dlt`, `wmata-poller`, `tomtom-poller`, `seaweedfs-bridge` | Objek bronze di SeaweedFS (`s3://wmata/bronze_2020/`, `bronze_2026/`, `reference/`, `s3://traffic/...`), state `dlt-state` | Sumber eksternal (arsip WMATA 2020, API WMATA/TomTom, upload ke SeaweedFS) | Event NATS `wmata.realtime.bronze_data`, `traffic.realtime.bronze_data` | Poller bisa mati tanpa memblokir consumer; bridge reconnect |
| **Broker** | `nats`, `nats-init`, `nats-nui` | Stream JetStream: `wmata-bronze`, `traffic-bronze`, `wmata-silver`, `traffic-silver`, `wmata-inference`, `realtime-events`, `wmata-dlq` | Publish dari ingest / consumer / inference | Pull durable oleh `consumer`, push ke `serving-api` | Stream persisten + retensi; `nats-init` idempoten |
| **Stream transform** | `consumer` | Silver `wmata.bus_trip_snapshot`, `route_stats`, `traffic.tomtom_*`, `traffic.ddot_*`; state `consumer-state` (`consumer_state.json`) | Subscribe NATS bronze + `realtime.silver.merged` | Upsert DB silver lewat `consumer/merge_silver.py`; publish `realtime.silver.merged` | NACK + backoff, DLQ, dedup state persisten |
| **Batch transform** | `dagster-user-code`, `dagster-webserver`, `dagster-daemon`, `spark-master`, `spark-worker`, `spark-submit`, `dlt` | Tabel staging (`*_staging`), gold `trip_delay_features`, `training_watermark`, lineage `pipeline_runs`, `data_quality_runs` | S3 bronze, manifest `/work/bronze_batch.json`, jadwal Dagster | Tulis silver/gold staging lalu merge; `pipeline_runs` | Retry policy Dagster, kualitas gate, status `failed` tercatat |
| **Storage** | `spock-silver-1/2`, `spock-gold-1/2`, `spock-wire-*`, `haproxy`, `seaweedfs` | Database `wmata`/`traffic` (silver & gold), `dagster_db`, `mlflow_db`, objek S3 | Koneksi SQL via HAProxy `:5433`/`:5434` | Replikasi Spock antar node; S3 gateway | HAProxy failover ke node `backup`; Spock replikasi dua arah |
| **Serving** | `serving-api` | Tidak memiliki data (read-only) | Query SQL ke gold/silver, subscribe NATS | REST `/v1/*`, SSE `/v1/stream/events`, static dashboard | Stateless; restart tidak menghilangkan data; fail-closed auth |
| **ML** | `mlflow`, `stream-inference`, `ml/batch_inference.py` | Registry model (`mlflow_db` + bucket `mlflow`), `model_predictions`, `model_performance_daily` | Tabel silver/gold, event `realtime.silver.merged` | Tulis `model_predictions`, publish `wmata.realtime.inference` | Fallback 30 s + heartbeat; auto-bootstrap `@champion` bila registry kosong |
| **Observability** | `victoriametrics`, `victorialogs`, `vector`, `monitor`, `vmalert`, `*-exporter`, `cadvisor` | Metrik, log, status alert (tidak menulis data pipeline) | Scrape metrik, log JSON dari semua service | Alert Telegram, endpoint `/health`, `/v1/ops/*` | Gagal tidak menghentikan pipeline |

Kontrak kepemilikan dataset (owner, retensi) ada di `docs/data_catalog.md` dan
`docs/batch_contract.md` (bagian Ownership & Change policy).

---

## 3. Kontrak Integrasi Antar Boundary

### 3.1 Bronze event contract (Ingest → Broker)

Subject: `wmata.realtime.bronze_data`, `traffic.realtime.bronze_data`.

```json
{
  "event_id": "deterministic-id",
  "event_time": "2020-01-06T12:00:00+00:00",
  "ingest_time": "2026-11-18T12:00:00+00:00",
  "payload_version": "v1",
  "source": "seaweedfs",
  "bucket": "wmata",
  "s3_key": "bronze_2020/bus_positions/....jsonl.gz",
  "etag": "...",
  "event_type": "create",
  "size": 12345
}
```

- `tools/backfill_bronze.py` membuat `event_id = sha256(bucket|key|etag|last_modified)`.
- Event dari bridge yang hanya berisi `key` dinormalisasi oleh `consumer/bronze_consumer.py`.

### 3.2 Silver contract (Broker → Silver)

- Business key: `bus_trip_snapshot (trip_key, snapshot_ts)` dengan `trip_key = trip_id|trip_start`;
  `route_stats (route_id)`; `tomtom_flow_segment (corridor_id, snapshot_ts)`;
  `tomtom_traffic_incident (incident_id, snapshot_ts)`;
  `tomtom_move_corridor_stats (corridor_id, snapshot_ts)`; DDOT `objectid`/`taz`.
- Spark (`spark/jobs/bronze_to_silver.py`) hanya menulis `*_staging`.
- `consumer/merge_silver.py` melakukan `INSERT ... ON CONFLICT (pk) DO UPDATE SET ...`
  per chunk (`SILVER_MERGE_CHUNK`, default 20000), commit per chunk, lalu truncate staging.
- Policy update: **upsert last-write-wins per business key**, bukan append.

### 3.3 Gold contract (Silver → Gold)

- `spark/jobs/build_gold.py --mode incremental` membaca watermark
  `training_watermark.last_snapshot_ts`, mulai baca dari `watermark - 20 menit`,
  menulis `trip_delay_features_staging`.
- `gold/finalize_gold.py` menjalankan quarantine baris invalid, lalu
  `ON CONFLICT (trip_key, snapshot_ts) DO UPDATE`, truncate staging, dan memajukan watermark.
- Orkestrasi `dagster/assets/retrain.py` (`gold_trip_delay_features`): quality gate
  silver → Spark → GX/quality gate staging → finalize → quality gate gold, dengan
  `RetryPolicy(max_retries=2, delay=10)`.

### 3.4 ML & Serving contract

- `ml/stream_inference.py` menulis `model_predictions` (PK logis
  `input_record_id, model_version`; upsert), `model_performance_daily`, dan
  mem-publish ringkasan ke `wmata.realtime.inference`.
- `serving-api` subscribe `wmata.realtime.inference` dan `realtime.silver.merged`,
  fan-out ke SSE `/v1/stream/events` (event `inference`, `silver_merged`,
  `bronze_wmata`, `bronze_traffic`). Prediksi per-trip dibaca lewat REST dari
  `model_predictions`.

### 3.5 Observability contract

- Log JSON wajib memuat `timestamp`, `level`, `service`, `run_id`
  (`shared/logging.py`; field tambahan `domain`, `layer`, `job`, `duration_ms`,
  `row_count`, `error_type`).
- Metrik pipeline: `wmata_stream_events_total`, `wmata_stream_processing_lag_seconds`,
  `wmata_stream_inference_scored_total`,
  `wmata_stream_ground_truth_reconciled_total`,
  `wmata_stream_last_event_timestamp{stream=...}`.

---

## 4. Mekanisme Konsistensi Integrasi

| Masalah | Mekanisme | Lokasi |
|---|---|---|
| Event dikirim ulang / duplikat | Dedup key `bucket\|key\|etag` + TTL 72 jam; `event_id` deterministik untuk backfill | `consumer/bronze_consumer.py` (`dedup_key`, `prune_dedup_keys`), `tools/backfill_bronze.py` |
| Event terlambat | Watermark per bucket + `CONSUMER_ALLOWED_LATENESS_MIN=20`; event lebih tua dari `watermark - 20m` ditolak ke DLQ | `consumer/bronze_consumer.py` (`is_late_event`), `compose.dev.yaml` |
| Pesan rusak / poison pill | `CONSUMER_MAX_DELIVER=3` → DLQ `wmata-dlq`, sisanya NACK dengan backoff `CONSUMER_ERROR_BACKOFF=30` | `consumer/bronze_consumer.py` (`handle_failures`, `safe_nak`) |
| Tulis ulang batch yang sama | Upsert `ON CONFLICT` per business key + staging di-truncate | `consumer/merge_silver.py`, `gold/finalize_gold.py` |
| Proses incremental | Watermark `training_watermark` + window 20 menit | `spark/jobs/build_gold.py`, `gold/finalize_gold.py` |
| Backfill aman diulang | Replay event deterministik, `tools/replay_dlq.py` dengan `Nats-Msg-Id` deterministik | `tools/backfill_bronze.py`, `tools/replay_dlq.py` |
| Perubahan skema | Change policy: update `docs/batch_contract.md` & `docs/data_dictionary.md` sebelum merge | `docs/batch_contract.md` |
| Kegagalan node DB | HAProxy failover ke `spock-silver-2` / `spock-gold-2` (health check `fall 3 rise 2`), replikasi Spock | `configs/haproxy/haproxy.cfg`, `configs/spock/` |
| Kegagalan job | Retry Dagster, status `failed` + `error` di `pipeline_runs`, retry per-hari di state dlt | `dagster/assets/*.py`, `governance/run_log.py` |
| Kehilangan data | Backup DB + S3 + state + config dengan `SHA256SUMS` + `manifest.json`; verifikasi digest before-after | `tools/backup.sh`, `tools/restore.sh`, `docs/recovery_runbook.md` |

Semantik pengiriman: broker memberi **at-least-once**; tulis akhir dibuat
**idempoten** lewat dedup + upsert sehingga efeknya *effectively-once*.

---

## 5. Matriks Boundary × Konsistensi

| Boundary | Sumber risiko utama | Jaminan | Bukti verifikasi |
|---|---|---|---|
| Ingest → Broker | Upload ganda, objek lama tidak memicu webhook | `event_id` deterministik, backfill replay | `tools/backfill_bronze.py`, drill F-03/F-05 |
| Broker → Consumer | Redelivery, late event, payload rusak | Dedup TTL, watermark + lateness, DLQ | `docs/f05_f08_f12_evidence.md` §1 |
| Consumer → Silver | Tulis sebagian, batch diulang | Upsert per chunk, commit per chunk, staging truncate | `tests/test_merge_silver.py` |
| Silver → Gold | Data belum lengkap, baris invalid | Watermark + window, quality gate, quarantine, upsert | `quality/reports/latest.json`, `docs/f05_f08_f12_evidence.md` §2 |
| ML → Serving | Registry kosong, model baru | Auto-bootstrap `@champion`, `model_predictions` upsert | `ml/stream_inference.py`, `docs/f11_report.md` |
| Storage | Node mati | HAProxy failover, Spock replicating, RPO 0 | `docs/recovery_runbook.md` §4 (drill failover) |
| Backup/Restore | Backup korup / restore parsial | `sha256sum -c`, digest before-after | `docs/recovery_runbook.md` §3 |

---

## 6. Celah & Risiko yang Diakui

1. **Akses tulis langsung ke DB** — `consumer`, Spark, `dlt`, dan `stream-inference`
   menulis langsung ke Postgres milik boundary Storage, bukan lewat API pemilik data.
   Boundary yang berlaku adalah kepemilikan tabel/skema, bukan API.
2. **Orkestrator men-spawn service lain** — `dagster-user-code` menjalankan container
   `dlt`/Spark/ML via Docker socket, sehingga batas deployment antar service tipis.
3. **Volume/state dibagi** — `dlt-state` dan `consumer-state` di-mount ke lebih dari
   satu service; `bronze_batch.json` ditimpa per batch.
4. **NATS message body tidak ikut backup** — `tools/backup.sh` hanya menyimpan
   metadata `/jsz` + `consumer_state.json`; pemulihan pesan hilang bergantung pada
   objek S3 + `tools/backfill_bronze.py`.
5. **Restore DB memakai `psql -v ON_ERROR_STOP=0`** — error SQL bisa terlewat;
   verifikasi hanya di hitungan baris dan digest akhir (`tools/restore.sh`).
6. **Staging di-overwrite penuh per run** — dua Spark job bersamaan untuk tabel yang
   sama bisa saling menimpa staging.
7. **Schedule batch utama `STOPPED`** — `batch_ingest`, `batch_inference`,
   `weekly_retrain` sengaja tidak aktif; eksekusi manual yang menjadi bukti.

---

## 7. Referensi

- `compose.dev.yaml` — definisi service, network, volume, resource limit.
- `docs/batch_contract.md` — kontrak bronze/silver, event-time, ownership, change policy.
- `docs/data_catalog.md`, `docs/data_dictionary.md` — owner, retensi, skema.
- `docs/recovery_runbook.md` — inventaris state, backup/restore, timeline failover.
- `docs/evidence_matrix.md` — pemetaan requirement F-01…F-20 ke bukti.
- `consumer/bronze_consumer.py`, `consumer/merge_silver.py`,
  `spark/jobs/bronze_to_silver.py`, `spark/jobs/build_gold.py`,
  `gold/finalize_gold.py`, `ml/stream_inference.py`, `serving/api/main.py`,
  `tools/backup.sh`, `tools/restore.sh`, `tools/proof_drills.sh`.
