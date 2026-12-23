# Batch Ingestion + Transform Terjadwal, Retry/Idempoten/Backfill, Correctness Test & Run Metadata

Dokumen ini merangkum jalur batch platform WMATA: bagaimana data masuk ke Bronze,
bagaimana transformasi dijadwalkan, bagaimana kegagalan diulang dengan aman, cara
backfill, pengujian kebenaran, dan metadata run yang tercatat. Relevan untuk
F-02, F-03, F-08, F-09, dan F-18 (`docs/evidence_matrix.md`).

Sumber utama: `dlt/`, `dagster/`, `spark/jobs/`, `consumer/merge_silver.py`,
`gold/finalize_gold.py`, `quality/`, `governance/run_log.py`, `docs/batch_runbook.md`,
`docs/test_report.md`.

---

## 1. Batch Ingestion

### 1.1 WMATA 2020 (arsip historis) — `dlt/ingest_wmata_2020.py`

| Aspek | Detail |
|---|---|
| Sumber | `http://busdata-00-us-west-2.s3.amazonaws.com/<date>.tar.gz` (publik, tanpa API key) |
| Target | `s3://wmata/bronze_2020/bus_positions/*.jsonl.gz` (SeaweedFS, dataset `bronze_2020`, tabel `bus_positions`) |
| Rentang tanggal | `START_DATE`..`END_DATE` (default `2020-01-06`..`2020-02-08`); via Dagster diambil dari `DLT_START_DATE`/`DLT_END_DATE` di `compose.dev.yaml` |
| Format | JSONL gzip, append, satu record per bus per snapshot |
| Field penting | `vehicle_id`, `route_id`, `trip_id`, `trip_start`, `event_time`, `snapshot_ts`, `service_date`, `hour_local`, `dow_local`, `source_file`, `deviation_min` |
| Normalisasi | Waktu Eastern (`America/New_York`) → UTC (`_to_utc`, `_local_parts`) |
| State | `/work/dlt_2020_done.json` di volume `dlt-state` (status per hari: `ok` / `error`, `loaded_at`, `error`) |

Alur per hari:

```text
for day in START..END:
  state[day] == "ok"            -> SKIP
  day ada di bronze (scan S3)   -> SKIP (catat ok, reason="existing bronze object")
  selain itu                    -> download tar.gz -> ekstrak buses/*.json
                                   -> dlt pipeline.run(bus_positions(day))
                                   -> state[day] = ok / error (ditulis atomik)
```

Idempotensi dijaga dua lapis: state JSON dan `_existing_bronze_dates()` yang
membaca baris pertama objek bronze untuk mengambil `service_date`.

### 1.2 Tiga jalur menjalankan ingest

| Jalur | Cara | Kapan aktif |
|---|---|---|
| Auto one-shot | service `dlt` di `compose.dev.yaml` (`restart: "no"`, profile `dev`) | otomatis saat `docker compose --profile dev up -d` |
| Manual | `dagster asset materialize -f /opt/dagster/app/definitions.py --select bronze_ingest` atau `docker compose run --rm dlt` | kapan saja |
| Terjadwal | `batch_ingest_job_schedule` (cron `0 1 * * *`, America/New_York) | `STOPPED` by choice; tinggal diaktifkan |

### 1.3 Ingest lain (pelengkap)

| Data | File | Tujuan |
|---|---|---|
| Bus positions live 2026 | `dlt/poll_wmata_live.py` (service `wmata-poller`) | `s3://wmata/bronze_2026/bus_positions/` |
| TomTom flow, incidents, MOVE stats | `dlt/poll_tomtom_traffic.py` (service `tomtom-poller`) | `s3://traffic/tomtom/{flow,incidents,move_stats}/` |
| DDOT GeoJSON + GTFS reference | `dlt/ingest_ddot.py` | `s3://traffic/ddot/`, `s3://wmata/reference/` |

Ketiganya menulis objek bronze yang kemudian memicu event NATS lewat
`seaweedfs-bridge` (jalur stream, dibahas di `docs/service_boundaries.md`).

---

## 2. Transform Terjadwal

### 2.1 Jadwal Dagster (`dagster/definitions.py`)

7 asset, 5 job, 5 schedule:

| Schedule | Cron (America/New_York) | Status | Job / asset | Fungsi |
|---|---|---|---|---|
| `parquet_export_schedule` | `30 3 * * *` | **RUNNING** | `parquet_export_job` → `gold_trip_delay_features`, `gold_parquet_export` | Export snapshot Parquet gold + sinkron partisi Trino |
| `data_quality_audit_schedule` | `0 5 * * *` | **RUNNING** | `data_quality_audit_job` → `data_quality_audit` | `quality.checks --layer all` + GX gate gold |
| `batch_ingest_job_schedule` | `0 1 * * *` | STOPPED | `batch_ingest_job` → `bronze_ingest` | Ingest arsip WMATA 2020 via dlt |
| `batch_inference_job_schedule` | `0 4 * * *` | STOPPED | `batch_inference_job` → `batch_inference` | Skor batch `gold.trip_delay_features` → `model_predictions` |
| `weekly_retrain_job_schedule` | `0 2 * * 1` | STOPPED | `weekly_retrain_job` → `gold_trip_delay_features`, `trip_delay_model`, `model_promotion` | Refresh fitur, training, promosi `@champion` |

Schedule yang `STOPPED` sengaja tidak diaktifkan agar tidak menumpuk data saat
volume live belum stabil; eksekusi manual tetap tersedia
(`docs/batch_runbook.md`). Dua schedule yang `RUNNING` membuktikan penjadwalan
benar-benar berjalan.

### 2.2 Transform Silver → Gold (jalur utama batch)

Asset `gold_trip_delay_features` (`dagster/assets/retrain.py`):

```text
cek watermark (training_watermark) vs max(snapshot_ts) silver
  └─ tidak ada data baru -> SKIP (MaterializeResult skipped)
quality.checks layer=silver (fail_on_critical)
spark-submit /opt/spark/jobs/build_gold.py --mode full|incremental
  └─ incremental: baca mulai watermark - 20 menit, tulis trip_delay_features_staging
jika staging kosong -> finalize (majukan watermark) tanpa gagal quality gate
quality.gx_gate dataset=staging + quality.checks layer=gold_staging
gold/finalize_gold.py
  ├─ quality.quarantine.quarantine_gold_staging (baris invalid dipindahkan)
  ├─ INSERT ... ON CONFLICT (trip_key, snapshot_ts) DO UPDATE
  ├─ TRUNCATE staging
  └─ UPDATE training_watermark
quality.checks layer=gold
run_log.safe_finish_run(success, row_counts={staged, merged, silver_max})
```

### 2.3 Transform lain

- **`gold_parquet_export`** (`dagster/assets/parquet_export.py`): tulis snapshot
  Parquet `version=<run_id>` + manifest `_latest.json`, sinkron partisi Trino,
  retensi 7 versi, catat `row_counts` di `pipeline_runs`.
- **`data_quality_audit`** (`dagster/assets/quality_audit.py`): `run_checks(layer=all)`
  + `run_gx_gate(dataset=gold)`, ringkasan `checks/pass/fail/warn/gx_success`
  dicatat ke `pipeline_runs`.
- **`batch_inference`** (`dagster/assets/inference.py`): `ml/batch_inference.py
  --model-alias champion --limit 500 --run-id <run_id>`, ringkasan
  `rows_read/success/errors/model_version` dicatat.
- **`weekly_retrain`** (`dagster/assets/retrain.py`): `trip_delay_model` +
  `model_promotion` (gate MAE/RMSE/F1, alias `@champion` di MLflow).

### 2.4 Silver dari jalur stream (micro-batch)

Untuk data live, `consumer/bronze_consumer.py` memicu
`spark/jobs/bronze_to_silver.py` per manifest batch (≤200 event), lalu
`consumer/merge_silver.py` melakukan upsert staging → silver. Logika upsert-nya
sama dengan yang dipakai batch.

---

## 3. Retry, Idempotent Rerun, Backfill

### 3.1 Retry

| Lapisan | Mekanisme | Lokasi |
|---|---|---|
| Asset Dagster | `RetryPolicy(max_retries=2, delay=10)` untuk `bronze_ingest`, `gold_trip_delay_features`, `trip_delay_model`, `model_promotion`, `batch_inference`; `max_retries=1, delay=30` untuk `data_quality_audit`, `gold_parquet_export` | `dagster/assets/*.py` |
| dlt download | `_download()` retry 3× dengan backoff `10 * attempt` detik | `dlt/ingest_wmata_2020.py` |
| dlt per hari | error ditangkap, `state[day] = {status: error}`, lanjut hari berikutnya; hari `ok` di-skip pada run berikutnya | `dlt/ingest_wmata_2020.py` |
| Stream consumer | `safe_nak(delay=CONSUMER_ERROR_BACKOFF=30)` untuk kegagalan sementara; `CONSUMER_MAX_DELIVER=3` → DLQ lalu ack | `consumer/bronze_consumer.py` |
| Status gagal | `run_log.safe_finish_run(run_id, "failed", error=...)` sebelum exception dilempar ulang | `dagster/assets/*.py`, `governance/run_log.py` |

### 3.2 Idempotent rerun

| Objek | Kenapa aman diulang |
|---|---|
| Bronze 2020 | state `/work/dlt_2020_done.json` + scan `service_date` objek yang sudah ada → `SKIP` |
| Silver/Gold | staging ditulis ulang penuh, lalu merge `ON CONFLICT (business key) DO UPDATE`; replay batch sama menghasilkan baris yang sama, bukan duplikat |
| Chunk merge | `merge_silver.py` commit per chunk 20k, hapus chunk dari staging setelah commit, truncate staging di akhir |
| Event stream/backfill | `event_id` deterministik `sha256(bucket\|key\|etag\|last_modified)`; dedup consumer `bucket\|key\|etag` TTL 72 jam |
| Gold incremental | watermark `training_watermark`; window baca `watermark - 20 menit` menyerap data terlambat tanpa menggandakan baris |
| Prediksi | `model_predictions` upsert `ON CONFLICT (input_record_id, model_version)` |

### 3.3 Backfill

| Kebutuhan | Perintah | File |
|---|---|---|
| Replay objek bronze ke NATS | `python3 /app/tools/backfill_bronze.py --since <ISO> --until <ISO> --limit N [--dry-run]` | `tools/backfill_bronze.py` |
| Backfill fitur Gold rentang waktu | `spark-submit /opt/spark/jobs/build_gold.py --mode incremental --start-ts <ISO> --end-ts <ISO>`, lalu `merge_silver.py --run-id <id>` / `gold/finalize_gold.py` | `spark/jobs/build_gold.py`, `docs/batch_runbook.md` |
| Replay DLQ | `python3 tools/replay_dlq.py --list` / `--replay --bucket wmata --reason max_deliver_exceeded [--dry-run]` | `tools/replay_dlq.py` |
| Batch inference historis | `python /app/batch_inference.py --model-alias champion --limit 500 [--dry-run]` | `ml/batch_inference.py` |

### 3.4 Celah yang diakui

- `dlt/ingest_wmata_2020.py` menelan error per hari dan tetap exit 0 (`ALL DONE`);
  asset Dagster bisa tercatat `success` walau ada hari `ERROR` — status sebenarnya
  ada di `/work/dlt_2020_done.json`.
- `_existing_bronze_dates()` menganggap tanggal selesai bila ada objek dengan
  `service_date` tersebut; objek parsial berisiko di-skip.
- `write_jdbc()` Spark memakai `overwrite` + `truncate` pada staging; dua job
  bersamaan untuk tabel yang sama bisa saling menimpa staging.
- `row_counts` ingest dlt berisi jumlah hari (`days_started/days_done/days_skipped`),
  bukan jumlah record.

---

## 4. Correctness Test

### 4.1 Unit test relevan (`docs/test_report.md`)

`pytest -q` → **94 passed, 1 skipped**.

| File | Jumlah | Cakupan |
|---|---:|---|
| `tests/test_merge_silver.py` | 7 | truncate staging, merge chunk `ctid`, upsert/do-nothing, rollback, `run_log` |
| `tests/test_quality_checks.py` | 8 | 32 quality check, penanganan `skipped` |
| `tests/test_quality_integration.py` | 2 | round-trip quarantine |
| `tests/test_quality_quarantine.py` | 2 | aturan row-level quarantine |
| `tests/test_run_log.py` | 2 | lineage `pipeline_runs` |
| `tests/test_run_log_db.py` | 1 | jalur tulis DB |
| `tests/test_batch_inference.py` | 4 | helper skor batch |
| `tests/test_train_helpers.py` | (ML image) | helper training, di-skip di host tanpa `lightgbm` |
| `tests/test_consumer_helpers.py` | 23 | dedup, late event/DLQ, payload MOVE |

### 4.2 Quality gate

- `quality/checks.py`: 32 check untuk silver, gold, gold staging (`run_checks`,
  `summarize`, `write_report`), hasil ke `public.data_quality_runs` +
  `quality/reports/latest.json`.
- `quality/gx_gate.py`: Great Expectations untuk dataset staging & gold.
- `quality/quarantine.py`: baris invalid dipindahkan ke tabel quarantine
  (`reason`, `business_key`, `raw_payload`), tidak masuk Gold.
- Dipanggil otomatis di `gold/finalize_gold.py`, `dagster/assets/retrain.py`,
  dan `data_quality_audit`.

Bukti drill: `docs/f05_f08_f12_evidence.md` §2 (`quarantined_count=1`,
`bad_left_in_staging=0`, alasan `out_of_range_target_deviation_15m`).

### 4.3 Bukti idempotensi & backfill

- Restore/backfill Gold: digest `gold_predictions_digest`
  `1f5c75c805b3197f3b91301b386074ea` identik before-after, 4.519 baris
  (`docs/recovery_runbook.md` §3).
- Rerun ingest: log `existing bronze dates=N`, `SKIP ...`, `ALL DONE` tanpa objek
  baru (`docs/batch_runbook.md`).
- Drill DLQ: malformed + late event tercatat di `wmata-dlq`
  (`docs/f05_f08_f12_evidence.md` §1).

---

## 5. Run Metadata & Lineage

### 5.1 Tabel `public.pipeline_runs`

DDL: `gold/ddl/005_pipeline_runs.sql` (database gold `wmata`).

| Kolom | Isi |
|---|---|
| `run_id` (PK) | UUID Dagster `context.run_id` atau `run_log.new_run_id()` |
| `parent_run_id` | opsional, untuk run turunan |
| `job_name` | `bronze_ingest`, `gold_trip_delay_features`, `trip_delay_model`, `model_promotion`, `batch_inference`, `gold_parquet_export`, `data_quality_audit`, `stream_inference`, `silver_consumer`, … |
| `layer` | `bronze`, `silver`, `gold`, `ml`, `quality` |
| `status` | `running` → `success` / `failed` |
| `started_at`, `finished_at` | timestamptz |
| `input_datasets`, `output_datasets` | JSONB daftar dataset |
| `source_manifest` | JSONB konteks run (mis. `batch_id`, `start_date`, `end_date`, `watermark`, `max_silver`, `limit`) |
| `row_counts` | JSONB hasil (mis. `days_started/done/skipped`, `staged/merged`, `checks/pass/fail`) |
| `git_commit` | commit repo saat run |
| `error` | pesan error bila `failed` |

### 5.2 API `governance/run_log.py`

- `safe_start_run(run_id, job_name, layer, input_datasets, output_datasets, source_manifest, parent_run_id)` — insert/upsert status `running`.
- `safe_finish_run(run_id, status, row_counts, error, output_datasets)` — update status, `finished_at`, `row_counts`, `error`.
- `safe_record_row_counts(run_id, counts)` — update `row_counts` saja (dipakai `merge_silver.py --run-id`).
- `new_run_id()`, `git_commit()`.

### 5.3 Metadata lain

- `training_watermark` (`gold/ddl/003_retrain.sql`): `pipeline`, `last_snapshot_ts` — batas incremental Gold.
- Log JSON setiap service memuat `timestamp`, `level`, `service`, `run_id`
  (`shared/logging.py`); trace satu run di VictoriaLogs dengan `run_id:<id>`.
- Metrik: `wmata_pipeline_job_runs_total{status=...}` memicu alert
  `PipelineJobFailed`; `wmata_stream_*` untuk jalur stream.

### 5.4 Query verifikasi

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

-- Audit kualitas
SELECT * FROM public.data_quality_runs ORDER BY checked_at DESC LIMIT 10;
```

---

## 6. Referensi

- `dlt/ingest_wmata_2020.py`, `dlt/ingest_ddot.py`, `dlt/poll_wmata_live.py`, `dlt/poll_tomtom_traffic.py`
- `dagster/definitions.py`, `dagster/assets/ingest.py`, `dagster/assets/retrain.py`,
  `dagster/assets/inference.py`, `dagster/assets/parquet_export.py`, `dagster/assets/quality_audit.py`
- `spark/jobs/build_gold.py`, `spark/jobs/bronze_to_silver.py`, `gold/finalize_gold.py`,
  `consumer/merge_silver.py`
- `quality/checks.py`, `quality/gx_gate.py`, `quality/quarantine.py`
- `governance/run_log.py`, `gold/ddl/005_pipeline_runs.sql`, `gold/ddl/003_retrain.sql`
- `tools/backfill_bronze.py`, `tools/replay_dlq.py`
- `docs/batch_runbook.md`, `docs/batch_contract.md`, `docs/test_report.md`,
  `docs/recovery_runbook.md`, `docs/f05_f08_f12_evidence.md`, `docs/evidence_matrix.md`
