# Trade-off, Failure Path, dan ADR

Dokumen ini merangkum tiga hal yang saling terkait:

1. **Trade-off** — keputusan arsitektur yang diambil beserta alternatif yang ditolak.
2. **Failure path** — apa yang terjadi saat komponen gagal, bagaimana terdeteksi,
   dan bagaimana pulih.
3. **ADR** — indeks Architecture Decision Record yang sudah ada, plus catatan
   ringkas untuk keputusan yang belum punya ADR sendiri.

Sumber: `docs/adr/ADR-01…05, 07`, `docs/benchmark.md`, `docs/recovery_runbook.md`,
`docs/security_audit.md`, `docs/f05_f08_f12_evidence.md`, `configs/vmalert/alerts.yml`,
dan kode di `consumer/`, `ml/`, `serving/`, `tools/`.

---

## 1. Trade-off Arsitektur

| # | Keputusan | Dipilih | Alternatif ditolak | Alasan utama | Konsekuensi / risiko | Ref |
|---|---|---|---|---|---|---|
| T1 | Message broker | **NATS JetStream** (single binary, file storage, pull consumer, dedup window) | Kafka/Redpanda (RAM 1–2 GB ekstra), RabbitMQ (bukan log), Redis Streams | Ringan di satu host, replay + lag terlihat, subject wildcard | Tanpa partitioning; ordering hanya per subject; dedup broker 2 menit | `ADR-01` |
| T2 | Semantik pengiriman | **At-least-once + idempoten di tulis akhir** | Exactly-once end-to-end | Lebih sederhana; dedup key `bucket\|key\|etag` + upsert | Dedup jangka panjang bergantung state consumer (TTL 72 jam) | `ADR-01` |
| T3 | Object store | **SeaweedFS** (S3-compatible, satu host) | MinIO, S3 cloud | Lokal (aturan TBP), ringan, kompatibel `boto3`/Spark/MLflow | Single node; kerusakan disk butuh backup objek | `ADR-02` |
| T4 | Format bronze | **JSONL.GZ / GeoJSON apa adanya**, partisi per tanggal | Konversi ke kolom/format tabel sejak awal | Bisa di-replay penuh, kompresi ±10× | Pruning berbasis nama file, bukan metadata tabel | `ADR-02` |
| T5 | Serving layer | **PostgreSQL ACID + Spock** | Iceberg/Delta/Hudi sebagai store utama | Butuh upsert transaksional + query latensi rendah untuk API | Skema dikelola manual; bukan table format lakehouse | `ADR-02`, `ADR-07` |
| T6 | Analytical copy | **Parquet snapshot imutabel + Trino** | Iceberg/Delta (time travel, merge-on-read) | Cukup untuk ML/audit; hemat RAM/CPU host lokal | Tanpa time-travel SQL; retensi 7 versi manual; schema evolution per snapshot | `ADR-07` |
| T7 | Processor stream | **Consumer Python + Spark micro-batch** (`persistent`, fallback `submit`) | Spark Structured Streaming, Flink, pandas/polars | Satu bahasa; manifest per batch; reuse SparkSession 22× lebih cepat (0,72 s vs 16,3 s) | Watermark/lateness dikelola sendiri; single Spark worker jadi SPOF transformasi | `ADR-03`, `benchmark.md` |
| T8 | Processor batch | **Dagster assets + Spark job + `merge_silver.py`** | dbt (placeholder, models kosong) | Upsert per business key, lineage `pipeline_runs`, retry policy | Transformasi tersebar di Python/Spark, bukan SQL dbt | `ADR-03`, `dagster/definitions.py` |
| T9 | Inference | **Stream inference (utama) + batch inference (backfill)**, LightGBM | Online request/response, deep learning, ARIMA | Prediksi otomatis mengikuti event; model tabular cukup gradient boosting; mudah dijelaskan | Satu model global untuk semua rute; tanpa online learning | `ADR-04` |
| T10 | Model registry | **MLflow** lokal (`mlflow_db` + bucket `mlflow`) | File model langsung di repo/container | Versi, alias `@champion`, artefak terpisah dari kode | Registry kosong → bootstrap otomatis (akurasi awal lebih rendah) | `ADR-04` |
| T11 | High availability | **Spock 2 node + HAProxy pinned failover** di satu host | Multi-host cluster, keepalived VIP | Cukup untuk membuktikan failover nyata di lab lokal | Bukan HA untuk NATS/SeaweedFS/`postgres-infra`; entry point tunggal HAProxy | `ADR-05` |
| T12 | Backup | **Logical dump (`pg_dump`) + S3 download + state/config + `SHA256SUMS`** | WAL archiving/PITR, snapshot disk | Sederhana, bisa diverifikasi checksum, selektif per DB | Bukan point-in-time recovery; RPO bergantung jadwal backup manual | `ADR-05` |
| T13 | Keamanan serving | **Sesi email/password (JWT `jti`) + API key RBAC** | OIDC/SSO eksternal | Tidak butuh identity provider eksternal | Revocation `jti` & counter lockout in-memory (reset saat restart); tanpa TLS di host demo | `security_audit.md` |
| T14 | Observability | **VictoriaMetrics + VictoriaLogs + Vector + vmalert → monitor → Telegram** | Stack managed / ELK | Ringan, satu bahasa query, log JSON `run_id` | Alert & metrik bergantung `monitor` sebagai relay | `alerts.yml`, `shared/logging.py` |
| T15 | Konkurensi & resource | **Limit `mem_limit`/`cpus` per container, single Spark worker (2 core / 2 GB)** | Autoscaling, multi-worker | Deterministik di satu host; total terukur 8,3–11 GB dari 31 GB | Throughput batch dibatasi ±2 core; backlog >10k file harus dipecah | `ADR-03`, `benchmark.md` |

---

## 2. Failure Path

Format: **pemicu → deteksi → respons sistem → dampak data → pemulihan → bukti**.

### 2.1 Event rusak (malformed JSON)

```text
publish payload invalid → consumer gagal parse → route ke wmata-dlq (reason=malformed_json)
→ ack agar antrean tidak macet → alert DlqMessagesPresent (warning)
```

- **Dampak**: event tidak masuk Silver; tidak ada data setengah jadi.
- **Pemulihan**: `tools/replay_dlq.py --list`, perbaiki payload/sumber, `--replay`.
- **Bukti**: `docs/f05_f08_f12_evidence.md` §1 (seq=35 `malformed_json`).

### 2.2 Event terlambat (late event)

```text
event_time < watermark - 20 menit → tolak ke DLQ (reason=late_event) → ack
```

- **Dampak**: event tidak diproses di jalur live; data historis tetap bisa masuk lewat backfill.
- **Pemulihan**: `tools/backfill_bronze.py` untuk objek lama (event deterministik) atau `--replay` DLQ.
- **Bukti**: `docs/f05_f08_f12_evidence.md` §1 (seq=36 `late_event`).

### 2.3 Event dikirim ulang / consumer crash

```text
consumer mati / ack tidak terkirim → pesan tetap pending di JetStream
→ consumer restart → pull durable silver-wmata/silver-traffic melanjutkan posisi terakhir
→ dedup state (72 jam) + upsert ON CONFLICT mencegah duplikat
```

- **Dampak**: at-least-once; efek akhir idempoten.
- **Pemulihan**: restart container `consumer`; bila perlu reset SparkSession otomatis saat error fatal.
- **Deteksi**: `StreamConsumerLagHigh` (`jetstream_consumer_num_pending > 1000` 3 m), `ServiceDown`.
- **Bukti**: `ADR-01`, `ADR-03`, `docs/silver-consumer.md`.

### 2.4 Kegagalan sementara S3/DB saat konsumsi

```text
Spark/merge gagal → safe_nak(delay=ERROR_BACKOFF=30s) → redelivery
→ setelah CONSUMER_MAX_DELIVER=3 → DLQ (reason=max_deliver_exceeded) → ack
```

- **Dampak**: tidak ada ack palsu; data tetap di staging/target sampai commit per chunk berhasil.
- **Pemulihan**: pulihkan dependensi, replay DLQ bila sudah terlanjur ke DLQ.
- **Bukti**: `consumer/bronze_consumer.py` (`handle_failures`, `safe_nak`).

### 2.5 Baris invalid di Gold staging

```text
build_gold menulis *_staging → quality.quarantine memindahkan baris invalid ke tabel quarantine
→ baris valid di-merge ON CONFLICT → watermark maju
```

- **Dampak**: baris invalid tidak masuk Gold, tetapi tercatat (`reason`, `business_key`, `raw_payload`).
- **Pemulihan**: perbaiki aturan/data, jalankan ulang backfill rentang tersebut.
- **Bukti**: `docs/f05_f08_f12_evidence.md` §2 (`quarantined_count=1`, `bad_left_in_staging=0`).

### 2.6 Job batch gagal (Dagster/Spark/dlt)

```text
asset gagal → run_log mencatat status='failed' + error di pipeline_runs
→ RetryPolicy (max_retries=2) → alert PipelineJobFailed
```

- **Dampak**: watermark tidak maju untuk job Gold; data staging bisa tersisa dan akan di-truncate/merge pada run berikutnya.
- **Pemulihan**: perbaiki penyebab, materialize ulang asset atau backfill `--start-ts/--end-ts`.
- **Catatan risiko**: `dlt/ingest_wmata_2020.py` menangkap error per hari dan tetap exit 0 (`ALL DONE`), sehingga asset Dagster bisa tercatat `success` walau ada hari `ERROR`; status sebenarnya ada di `/work/dlt_2020_done.json`.
- **Bukti**: `dagster/assets/retrain.py`, `governance/run_log.py`, `alerts.yml` (Alert A).

### 2.7 Node database mati (`spock-silver-1` / `spock-gold-1`)

```text
stop node primary → HAProxy health check gagal (fall 3, inter 2s)
→ trafik pindah ke node backup (spock-*-2) → tulis/baca tetap jalan
→ node dinyalakan lagi → Spock subscription kembali 'replicating'
```

- **Dampak**: RPO 0 untuk transaksi yang sudah tereplikasi; data in-flight di NATS tertahan sementara (retry NACK), estimasi ≤ 5 menit.
- **Deteksi**: `HAProxyBackendDown`, `SpockReplicationDown`, `/v1/ops/overview` (`replication.nodes`).
- **Pemulihan**: otomatis oleh HAProxy; `start` node yang mati; verifikasi `spock.sub_show_status()`.
- **Bukti**: `docs/recovery_runbook.md` §4 (timeline T0–T3, failover +23 s, pulih +23 s, 590.501 baris utuh), `tools/proof_drills.sh failover`.

### 2.8 `stream-inference` mati / registry model kosong

```text
registry kosong → auto-bootstrap: train + register + promote @champion
→ heartbeat /tmp/stream_inference_heartbeat; fallback timer 30 s bila tidak ada event
→ bila tetap mati → ServiceDown (1 m) → alert Telegram
```

- **Dampak**: `model_predictions` berhenti diperbarui; dashboard menampilkan prediksi terakhir sampai pulih.
- **Pemulihan**: restart `stream-inference`; atau materialize `batch_inference` untuk mengisi celah historis.
- **Bukti**: `ml/stream_inference.py`, `ADR-04`, `compose.dev.yaml` (healthcheck heartbeat 1800 s).

### 2.9 `serving-api` restart / down

```text
serving-api down → ServingApiDown (1 m) → restart container
→ stateless, koneksi DB & NATS dibuka ulang; SSE client reconnect otomatis
```

- **Dampak**: dashboard kehilangan stream SSE sementara; data tidak terpengaruh. Sesi login & revocation in-memory hilang saat restart (pengguna login ulang).
- **Pemulihan**: `docker compose restart serving-api`.
- **Bukti**: `serving/api/main.py`, `alerts.yml` (Alert E).

### 2.10 Ingest dlt gagal per hari

```text
download/parse error → status 'error' di /work/dlt_2020_done.json → lanjut hari berikutnya
→ run berikutnya: hari berstatus 'ok' di-SKIP, hari 'error' dicoba ulang
```

- **Dampak**: hari gagal tidak masuk bronze; hari sukses tetap jalan.
- **Pemulihan**: jalankan ulang ingest (manual/schedule) atau `--full-s3` tidak relevan di sini; cek log `ERROR <day>`.
- **Bukti**: `dlt/ingest_wmata_2020.py`, `docs/batch_runbook.md`.

### 2.11 Backup korup / restore

```text
restore.sh → sha256sum -c SHA256SUMS gagal → berhenti sebelum menyentuh DB/S3
→ bila lolos → restore → bandingkan row count & digest before/after
```

- **Dampak**: restore parsial mungkin terjadi karena `psql -v ON_ERROR_STOP=0`; verifikasi akhir adalah pengaman utama.
- **Pemulihan**: gunakan backup lain yang lolos checksum; ulangi restore.
- **Bukti**: `tools/backup.sh`, `tools/restore.sh`, `docs/recovery_runbook.md` §3 (digest `1f5c75c8…` identik, 4.519 baris).

### 2.12 Host / volume hilang

```text
host mati → compose up -d → restore volume terakhir (DB, S3, state, config)
→ bila NATS volume hilang: replay objek Bronze via tools/backfill_bronze.py
```

- **Dampak**: pesan in-flight hilang, tetapi dapat direkonstruksi dari objek Bronze karena `event_id` deterministik.
- **Pemulihan**: `tools/restore.sh <backup> --all` + backfill bronze.
- **Bukti**: `ADR-05`, `docs/recovery_runbook.md`.

---

## 3. ADR

### 3.1 Indeks ADR yang ada

| ADR | Topik | Status | Keputusan inti | Konsekuensi utama |
|---|---|---|---|---|
| `docs/adr/ADR-01-broker.md` | Broker, delivery semantics, topologi stream | Accepted | NATS JetStream, durable pull, ack setelah merge, NACK backoff, DLQ setelah 3× | Tanpa partitioning; dedup broker 2 menit |
| `docs/adr/ADR-02-storage-format.md` | Format file, object store, partisi, retensi | Accepted | SeaweedFS + JSONL.GZ; Postgres+Spock; Parquet snapshot; upsert `ON CONFLICT` | Parquet bukan tabel transaksional |
| `docs/adr/ADR-03-processing.md` | Processor batch & stream + batas resource | Accepted | Consumer Python + Spark micro-batch (`persistent`/`submit`), Dagster untuk batch | Watermark manual; single Spark worker |
| `docs/adr/ADR-04-ml-inference.md` | Metode inference, karakteristik data, keamanan endpoint, baseline | Accepted | Stream inference utama + batch; LightGBM; bootstrap `@champion` | Model global; tanpa online learning |
| `docs/adr/ADR-05-recovery-ha.md` | Recovery, backup, kegagalan yang ditoleransi | Accepted | Spock 2 node + HAProxy pinned failover; `pg_dump` + S3 + state + checksum | Bukan HA untuk NATS/SeaweedFS/infra; tanpa PITR |
| `docs/adr/ADR-07-storage.md` | Analytical storage & consistency | Accepted | Dua tier: Postgres ACID + Parquet snapshot + Trino | Tanpa time travel/merge-on-read; retensi 7 versi |

> Catatan: `ADR-06` belum ada (nomor terlewat); tidak ada keputusan yang merujuknya.

### 3.2 Keputusan yang belum punya ADR sendiri (ringkas)

**ADR-ringkas A — Autentikasi & RBAC serving**
- *Context*: API harus aman tanpa identity provider eksternal di host demo.
- *Decision*: sesi email/password (PBKDF2-HMAC-SHA256 200k) + JWT `jti` HttpOnly/SameSite TTL 12 jam, revocation server-side saat logout; API key dengan peran `viewer < operator < admin`; lockout 12/5 menit per IP+akun dan 40/5 menit per IP.
- *Consequences*: revocation & counter lockout in-memory (reset saat restart); tanpa TLS karena port loopback; produksi perlu reverse proxy TLS + `AUTH_COOKIE_SECURE=true`.
- *Evidence*: `serving/api/auth.py`, `docs/security_audit.md`, `tests/test_serving_api.py`.

**ADR-ringkas B — Stack observability**
- *Context*: butuh metrik, log terstruktur, dan alert tanpa layanan managed.
- *Decision*: VictoriaMetrics (metrik) + VictoriaLogs (log JSON) + Vector (pengumpul) + vmalert → `monitor` → Telegram; log wajib memuat `timestamp/level/service/run_id`.
- *Consequences*: `monitor` menjadi titik relay alert; 10 rule alert dalam 5 kategori (job gagal, lag/freshness, service/resource, replikasi/HA, DLQ/serving).
- *Evidence*: `configs/vmalert/alerts.yml`, `shared/logging.py`, `docs/observability-standard.md`, `docs/runbooks/alerts.md`.

**ADR-ringkas C — Transformasi batch tanpa dbt**
- *Context*: kebutuhan SQL transformasi vs tooling yang tersedia.
- *Decision*: transformasi memakai Spark + Python (`spark/jobs/*.py`, `consumer/merge_silver.py`, `gold/finalize_gold.py`); `dbt/` hanya placeholder (`sources.yml`, folder model kosong).
- *Consequences*: lineage dicatat di `pipeline_runs`, bukan dari dbt; perubahan logika tidak lewat review model SQL terpusat.
- *Evidence*: `dagster/assets/retrain.py`, `spark/jobs/`, `dbt/models/`.

**ADR-ringkas D — Parquet + Trino sebagai jalur analitik sekunder**
- *Context*: F-07 meminta Parquet + table format atau ACID setara.
- *Decision*: snapshot Parquet imutabel per `version=<run_id>` + manifest `_latest.json`, diekspos ke Trino lewat katalog `lake_parquet`; Postgres tetap sumber kebenaran untuk serving.
- *Consequences*: dua store dengan konsistensi eventual (snapshot harian 03:30); query lintas katalog dilakukan di Trino.
- *Evidence*: `docs/adr/ADR-07-storage.md`, `docs/parquet_storage.md`, `dagster/assets/parquet_export.py`.

---

## 4. Ringkasan Cepat

| Area | Trade-off utama | Failure path paling kritis | ADR |
|---|---|---|---|
| Broker & stream | NATS ringan vs tanpa partitioning | consumer crash / late event / poison pill → NACK, dedup, DLQ | ADR-01 |
| Storage | Postgres+Spock vs lakehouse; Parquet snapshot vs Iceberg | node DB mati → HAProxy failover; restore dari backup ber-checksum | ADR-02, ADR-05, ADR-07 |
| Processing | Spark micro-batch vs Flink/Structured Streaming | job gagal → retry Dagster + status `failed`; dlt error per hari | ADR-03 |
| ML | LightGBM + stream inference vs online/deep learning | registry kosong → bootstrap; service mati → heartbeat/alert | ADR-04 |
| Serving & security | sesi + API key vs OIDC; loopback tanpa TLS | restart stateless; sesi in-memory hilang | ADR-ringkas A |
| Observability | self-hosted ringan vs managed | relay `monitor`/Telegram putus | ADR-ringkas B |

---

## 5. Referensi

- `docs/adr/ADR-01-broker.md`, `ADR-02-storage-format.md`, `ADR-03-processing.md`,
  `ADR-04-ml-inference.md`, `ADR-05-recovery-ha.md`, `ADR-07-storage.md`
- `docs/service_boundaries.md` — peta boundary & konsistensi integrasi
- `docs/recovery_runbook.md` — timeline failover & bukti restore
- `docs/security_audit.md` — ancaman, mitigasi, batasan
- `docs/benchmark.md` — angka trade-off performa & resource
- `docs/f05_f08_f12_evidence.md` — bukti drill DLQ, quarantine, validasi inference
- `docs/runbooks/alerts.md` — langkah penanganan per alert
- `configs/vmalert/alerts.yml`, `configs/haproxy/haproxy.cfg`, `configs/spock/`
- `tools/backup.sh`, `tools/restore.sh`, `tools/proof_drills.sh`, `tools/replay_dlq.py`
