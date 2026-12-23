# Bukti: Retry, Idempotent Rerun, Backfill, Correctness Test & Run Metadata

Dokumen bukti untuk klaim F-03 (transform incremental, retry, backfill),
F-02 (batch & penjadwalan), F-08 (quality gate), F-09 (metadata & lineage),
dan F-18 (tests). Format: **klaim → mekanisme → bukti → cara reproduksi**.

Bukti angka di dokumen ini dikutip dari file bukti yang sudah ada
(`docs/test_report.md`, `docs/recovery_runbook.md`, `docs/f05_f08_f12_evidence.md`,
`docs/evidence_matrix.md`); belum dijalankan ulang saat dokumen ini ditulis
(lihat § 8).

---

## 1. Ringkasan Klaim

| # | Klaim | Status | Bukti utama | Reproduksi |
|---|---|---|---|---|
| K1 | Kegagalan job/event di-retry otomatis, bukan hilang diam-diam | ✅ | `RetryPolicy` Dagster, `_download` dlt 3×, NACK+backoff+DLQ consumer | § 2 |
| K2 | Rerun batch yang sama tidak menggandakan data | ✅ | skip state + scan bronze, `ON CONFLICT` upsert, `event_id` deterministik | § 3 |
| K3 | Backfill rentang yang sama memberi hasil semantik sama | ✅ | digest before-after identik, rerun `SKIP` | § 4 |
| K4 | Transformasi benar menurut test & quality gate | ✅ | `94 passed, 1 skipped`, 32 check (`31 pass / 1 warn / 0 fail`), GX, quarantine drill | § 5 |
| K5 | Setiap run tercatat (lineage, status, row count, error) | ✅ | `public.pipeline_runs`, `training_watermark`, log `run_id` | § 6 |

---

## 2. Retry

### 2.1 Mekanisme & lokasi

| Lapisan | Mekanisme | Lokasi |
|---|---|---|
| Asset Dagster | `RetryPolicy(max_retries=2, delay=10)` untuk `bronze_ingest`, `gold_trip_delay_features`, `trip_delay_model`, `model_promotion`, `batch_inference` | `dagster/assets/ingest.py`, `retrain.py`, `inference.py` |
| Asset Dagster | `RetryPolicy(max_retries=1, delay=30)` untuk `data_quality_audit`, `gold_parquet_export` | `dagster/assets/quality_audit.py`, `parquet_export.py` |
| dlt download | `_download()` retry 3× dengan backoff `10 * attempt` detik | `dlt/ingest_wmata_2020.py` |
| dlt per hari | error ditangkap → `state[day] = {status: "error", error, at}`, lanjut hari berikutnya; hari `ok` di-skip pada run berikutnya | `dlt/ingest_wmata_2020.py` |
| Stream consumer | `safe_nak(delay=CONSUMER_ERROR_BACKOFF=30)` untuk kegagalan sementara | `consumer/bronze_consumer.py` (`handle_failures`, `safe_nak`) |
| Stream consumer | `CONSUMER_MAX_DELIVER=3` → pindah ke DLQ `wmata-dlq` (`reason=max_deliver_exceeded`) lalu ack | `consumer/bronze_consumer.py`, `compose.dev.yaml` |
| Event terlambat | `event_time < watermark - 20 menit` → DLQ (`reason=late_event`) | `consumer/bronze_consumer.py` (`is_late_event`), `CONSUMER_ALLOWED_LATENESS_MIN=20` |
| Status gagal | `run_log.safe_finish_run(run_id, "failed", error=...)` sebelum exception dilempar ulang | `dagster/assets/*.py`, `governance/run_log.py` |

### 2.2 Bukti

- **Kode**: baris `retry_policy=RetryPolicy(...)` di setiap asset Dagster
  (cek `grep -n "RetryPolicy" dagster/assets/*.py`).
- **Tes helper consumer**: `tests/test_consumer_helpers.py` — 23 test mencakup
  dedup, routing late-event/DLQ, payload MOVE.
- **Drill DLQ**: `docs/f05_f08_f12_evidence.md` § 1 — payload rusak dan event
  terlambat masuk `wmata-dlq` dengan `reason=malformed_json` (seq=35) dan
  `reason=late_event` (seq=36); consumer tetap hidup dan memproses event lain.
- **Alert**: `PipelineJobFailed` (`increase(wmata_pipeline_job_runs_total{status="failed"}[5m]) > 0`)
  dan `DlqMessagesPresent` (`configs/vmalert/alerts.yml`).

---

## 3. Idempotent Rerun

### 3.1 Mekanisme & lokasi

| Objek | Mekanisme idempotensi | Lokasi |
|---|---|---|
| Bronze 2020 | Skip bila `state[day].status == "ok"` **dan** skip bila `service_date` sudah ada di objek bronze (`_existing_bronze_dates`) | `dlt/ingest_wmata_2020.py` |
| Silver (staging → target) | `INSERT ... ON CONFLICT (pk) DO UPDATE SET ...` per chunk; commit per chunk; hapus chunk dari staging via `ctid`; truncate staging di akhir | `consumer/merge_silver.py` (`merge_table`) |
| Gold | `INSERT ... ON CONFLICT (trip_key, snapshot_ts) DO UPDATE` setelah quarantine; truncate staging; majukan watermark | `gold/finalize_gold.py` |
| Prediksi | `INSERT ... ON CONFLICT (input_record_id, model_version) DO UPDATE` | `ml/stream_inference.py` |
| Event backfill/replay | `event_id = sha256(bucket\|key\|etag\|last_modified)` (deterministik) | `tools/backfill_bronze.py` |
| Event stream | Dedup key `bucket\|key\|etag`, TTL 72 jam (`CONSUMER_DEDUP_TTL_HOURS`) + `Nats-Msg-Id` (`duplicate_window` 2 menit di broker) | `consumer/bronze_consumer.py`, `seaweedfs/bridge/app.py` |
| Incremental Gold | Watermark `training_watermark.last_snapshot_ts`; window baca `watermark - 20 menit` | `spark/jobs/build_gold.py`, `gold/finalize_gold.py` |
| Batch merge retry | `merge_silver.py --run-id <id>` mencatat `row_counts` ke run yang sama (tidak membuat run baru) | `consumer/merge_silver.py`, `governance/run_log.py` |

### 3.2 Bukti uji

- `tests/test_merge_silver.py` — **7 test**: truncate staging, merge chunk
  `ctid` + upsert, `DO NOTHING` untuk tabel PK-only, validasi target/PK,
  rollback + `run_log`.
- `tests/test_consumer_helpers.py` — **23 test**: dedup key, late-event, DLQ,
  payload MOVE.
- `tests/test_quality_integration.py` — 2 test round-trip quarantine.

### 3.3 Bukti eksekusi

- **Rerun ingest**: log `existing bronze dates=N`, `SKIP ...`, `ALL DONE` tanpa
  menambah objek baru (`docs/batch_runbook.md` § Historical bronze ingest,
  `docs/evidence_matrix.md` F-02).
- **Digest before-after**: `gold_predictions_digest`
  `1f5c75c805b3197f3b91301b386074ea` identik sebelum dan sesudah
  `TRUNCATE` → restore; jumlah baris `4.519` sama
  (`docs/recovery_runbook.md` § 3, `docs/evidence_matrix.md` F-03/F-17).
- **Upsert replay**: `ON CONFLICT` diuji lewat `tests/test_merge_silver.py`
  (`test_merge_table_chunks_upserts_and_truncates`,
  `test_merge_table_pk_only_uses_do_nothing`).

---

## 4. Backfill

### 4.1 Mekanisme & perintah

| Kebutuhan | Perintah | File |
|---|---|---|
| Replay objek bronze ke NATS | `backfill_bronze.py --since <ISO> --until <ISO> --limit N [--dry-run]` | `tools/backfill_bronze.py` |
| Backfill fitur Gold rentang waktu | `build_gold.py --mode incremental --start-ts <ISO> --end-ts <ISO>`, lalu `merge_silver.py --run-id <id>` / `gold/finalize_gold.py` | `spark/jobs/build_gold.py`, `consumer/merge_silver.py`, `gold/finalize_gold.py` |
| Replay DLQ | `replay_dlq.py --list` / `--replay --bucket wmata --reason max_deliver_exceeded [--dry-run] [--delete-after-replay]` | `tools/replay_dlq.py` |
| Batch inference historis | `batch_inference.py --model-alias champion --limit 500 [--since <ISO> --until <ISO>] [--dry-run]` | `ml/batch_inference.py` |

Contoh lengkap ada di `docs/batch_runbook.md` § Backfill dan § Batch inference.
Event hasil backfill memakai `event_id` deterministik sehingga rerun rentang
yang sama tidak menghasilkan baris ganda di Silver.

### 4.2 Bukti

- **Digest before-after identik** setelah restore/backfill rentang yang sama:
  `docs/recovery_runbook.md` § 3 (4.519 baris, MD5 `1f5c75c8…`).
- **Rerun ingest** tanggal yang sudah ada: `SKIP` (state + scan bronze).
- **Backfill rentang Gold** yang sama dua kali: `ON CONFLICT` pada
  `(trip_key, snapshot_ts)` membuat hasil semantik sama (row count & digest
  tidak berubah); mekanisme diuji di `tests/test_merge_silver.py`.
- **Replay DLQ**: drill `docs/f05_f08_f12_evidence.md` § 1; opsi `--dry-run`
  tersedia sebelum publikasi.

---

## 5. Correctness Test

### 5.1 Suite unit test (`docs/test_report.md`)

```bash
pytest -q
# 94 passed, 1 skipped
```

| File | Tests | Cakupan |
|---|---:|---|
| `tests/test_serving_api.py` | 30 | route API, login/lockout, RBAC, audit, CSV, header keamanan, revocation `jti` |
| `tests/test_consumer_helpers.py` | 23 | dedup, late-event/DLQ, payload MOVE |
| `tests/test_quality_checks.py` | 8 | 32 quality check, penanganan `skipped` |
| `tests/test_merge_silver.py` | 7 | merge chunk/upsert, truncate, rollback, `run_log` |
| `tests/test_shared_observability.py` | 6 | logging JSON + guard alert |
| `tests/test_health_monitor.py` | 5 | probe, relay Telegram, quota reader |
| `tests/test_batch_inference.py` | 4 | helper skor batch |
| `tests/test_promote_gate.py` | 4 | gate promosi MLflow |
| `tests/test_quality_integration.py` | 2 | round-trip quarantine |
| `tests/test_quality_quarantine.py` | 2 | aturan row-level quarantine |
| `tests/test_run_log.py` | 2 | lineage `pipeline_runs` |
| `tests/test_run_log_db.py` | 1 | jalur tulis DB |
| `tests/test_train_helpers.py` | (ML image) | helper training; di-skip di host tanpa `lightgbm` |

Di image `wmata-ml`, suite subset dijalankan dengan `coverage` →
**35 passed, 54% statement coverage** (`docs/test_report.md`).

### 5.2 Quality gate & quarantine

| Pemeriksaan | Hasil | Bukti |
|---|---|---|
| `quality.checks --layer all` | `total 32 / pass 31 / warn 1 / fail 0 / skipped 0` | `quality/reports/latest.json`, `docs/evidence_matrix.md` F-08 |
| GX gate staging/gold | `success=true` | `quality/reports/gx_latest.json` |
| Quarantine drill | `quarantined_count=1`, `bad_left_in_staging=0`, alasan `out_of_range_target_deviation_15m` | `docs/f05_f08_f12_evidence.md` § 2 |
| Validasi input inference | valid `200`, malformed `422` + daftar error | `docs/f05_f08_f12_evidence.md` § 3 |

Perintah reproduksi:

```bash
docker exec -e PYTHONPATH=/opt/dagster/app \
  wmata-lateness-dagster-user-code-1 \
  python -m quality.checks --layer all

docker exec -e PYTHONPATH=/opt/dagster/app \
  wmata-lateness-dagster-user-code-1 \
  python -m quality.gx_gate --dataset gold --fail-on-error
```

---

## 6. Run Metadata & Lineage

### 6.1 Skema `public.pipeline_runs` (`gold/ddl/005_pipeline_runs.sql`)

| Kolom | Tipe | Isi |
|---|---|---|
| `run_id` (PK) | text | `context.run_id` Dagster atau `run_log.new_run_id()` |
| `parent_run_id` | text | opsional, run turunan |
| `job_name` | text | `bronze_ingest`, `gold_trip_delay_features`, `trip_delay_model`, `model_promotion`, `batch_inference`, `gold_parquet_export`, `data_quality_audit`, `stream_inference`, `silver_consumer`, … |
| `layer` | text | `bronze`, `silver`, `gold`, `ml`, `quality` |
| `status` | text | `running` → `success` / `failed` |
| `started_at`, `finished_at` | timestamptz | waktu mulai/selesai |
| `input_datasets`, `output_datasets` | jsonb | dataset masukan/keluaran |
| `source_manifest` | jsonb | konteks run (`batch_id`, `start_date`, `end_date`, `watermark`, `max_silver`, `limit`, …) |
| `row_counts` | jsonb | hasil per job |
| `git_commit` | text | commit repo saat run |
| `error` | text | pesan error bila `failed` |

Metadata pendukung: `training_watermark` (`pipeline`, `last_snapshot_ts`) —
`gold/ddl/003_retrain.sql`; log JSON dengan `run_id` (`shared/logging.py`);
metrik `wmata_pipeline_job_runs_total{status=...}`.

### 6.2 Contoh isi `row_counts` per job (dari kode)

| Job | `row_counts` |
|---|---|
| `bronze_ingest` | `days_started`, `days_done`, `days_skipped` |
| `gold_trip_delay_features` | `staged`, `merged`, `silver_max` |
| `batch_inference` | `rows_read`, `success`, `errors`, `model_version` |
| `data_quality_audit` | `checks`, `pass`, `fail`, `warn`, `gx_success` |
| `gold_parquet_export` | jumlah baris snapshot Parquet |
| `merge_silver --run-id` | `{database.table: {staged, merged}}` |

### 6.3 Verifikasi

```sql
-- Lineage semua run batch
SELECT run_id, job_name, layer, status, started_at, finished_at,
       input_datasets, output_datasets, source_manifest, row_counts, git_commit, error
FROM public.pipeline_runs
ORDER BY started_at DESC
LIMIT 20;

-- Hanya kegagalan
SELECT run_id, job_name, error, started_at
FROM public.pipeline_runs
WHERE status = 'failed'
ORDER BY started_at DESC;

-- Watermark Gold
SELECT * FROM public.training_watermark;
```

Tes metadata: `tests/test_run_log.py` (2) dan `tests/test_run_log_db.py` (1).

---

## 7. Reproduksi Cepat

```bash
# 1. Unit test (host)
pytest -q

# 2. Quality gate + GX
docker exec -e PYTHONPATH=/opt/dagster/app \
  wmata-lateness-dagster-user-code-1 python -m quality.checks --layer all

# 3. Lineage & status run
docker compose -f compose.dev.yaml --profile dev exec -T spock-gold-1 \
  psql -U postgres -d wmata -c \
  "SELECT job_name, status, count(*) FROM public.pipeline_runs GROUP BY 1,2 ORDER BY 1;"

# 4. Rerun ingest (harus SKIP semua tanggal yang sudah ada)
docker compose -f compose.dev.yaml --profile dev run --rm dlt

# 5. Backfill dry-run (tidak mengubah apa pun)
docker run --rm --network wmata-lateness_wmata-lateness-dev \
  --env-file .env -v "$PWD/tools:/app/tools:ro" \
  wmata-lateness-consumer python3 /app/tools/backfill_bronze.py --limit 5 --dry-run

# 6. Inspeksi DLQ
python3 tools/replay_dlq.py --list --limit 20
```

---

## 8. Batasan & Kejujuran Bukti

1. **Angka dikutip dari dokumen**: `94 passed, 1 skipped`, digest
   `1f5c75c8…`, `32 check (31/1/0)` berasal dari `docs/test_report.md`,
   `docs/recovery_runbook.md`, `docs/evidence_matrix.md` — belum dijalankan
   ulang saat dokumen ini dibuat (upaya `pytest -q` di host gagal karena
   binary tidak executable di lingkungan ini).
2. **dlt error per hari**: `dlt/ingest_wmata_2020.py` menangkap error dan tetap
   exit 0 (`ALL DONE`); status sebenarnya di `/work/dlt_2020_done.json`, bukan
   exit code atau status asset Dagster.
3. **Objek bronze parsial**: `_existing_bronze_dates()` menganggap tanggal
   selesai bila ada objek dengan `service_date` tersebut; objek parsial bisa
   ter-skip.
4. **`row_counts` dlt** berisi jumlah hari, bukan jumlah record.
5. **Staging Spark** di-`overwrite` penuh per run; dua job bersamaan untuk
   tabel yang sama bisa saling menimpa staging.
6. **`merge_silver.py` commit per chunk**: bila gagal di tengah, sebagian chunk
   sudah masuk target dan sisanya masih di staging; rerun aman karena upsert,
   tetapi tidak atomik untuk seluruh batch.

---

## 9. Referensi

- `docs/batch_ingestion_transform.md` — narasi alur batch lengkap
- `docs/test_report.md` — daftar test & hasil
- `docs/recovery_runbook.md` — drill restore/failover + digest before-after
- `docs/f05_f08_f12_evidence.md` — drill DLQ, quarantine, validasi inference
- `docs/evidence_matrix.md` — pemetaan requirement → bukti
- `docs/batch_runbook.md` — perintah manual/backfill
- `governance/run_log.py`, `gold/ddl/005_pipeline_runs.sql`,
  `gold/ddl/003_retrain.sql`
- `dagster/assets/*.py`, `consumer/bronze_consumer.py`,
  `consumer/merge_silver.py`, `gold/finalize_gold.py`,
  `tools/backfill_bronze.py`, `tools/replay_dlq.py`, `tests/`
