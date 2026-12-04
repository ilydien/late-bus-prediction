# Evidence Matrix — TBP Advanced Data Platform (`F-01` … `F-20`)

Setiap baris memetakan requirement ke **implementasi**, **cara verifikasi**, dan
**bukti** yang bisa diperiksa penilai. Status memakai konvensi:

- ✅ terpenuhi penuh dengan bukti eksekusi
- 🟡 terpenuhi dengan batasan terdokumentasi
- ❌ belum

| Req | Status | Implementasi | Cara verifikasi | Bukti |
|---|---|---|---|---|
| **F-01** Deployment & isolasi service | ✅ | `compose.dev.yaml`: 32 service, network `wmata-lateness-dev`, 6 volume, `healthcheck` (27 dipantau), `mem_limit`/`cpus` per layanan, job terpisah dari storage (`consumer` ≠ `seaweedfs`) | `docker compose -f compose.dev.yaml --profile dev up -d` dari clone bersih; `docker compose ps` | `README.md` (Layout, Ports), `docs/resource_budget.md`, `curl localhost:8090/health` → 27/27 |
| **F-02** Batch & penjadwalan | ✅ | `dlt/ingest_wmata_2020.py` (batch_id/state), Dagster `batch_ingest_job` (cron `0 1 * * *`, STOPPED by choice), manual: `docker compose run --rm dlt` | Rerun ingest → tanggal sudah ada di-skip (idempoten); `SELECT * FROM pipeline_runs WHERE job_name='bronze_ingest'` | `docs/batch_runbook.md`, log `dlt-1 … SKIP / ALL DONE`, state volume `dlt-state` |
| **F-03** Transform incremental, retry, backfill | ✅ | `consumer/merge_silver.py` (upsert per chunk), `spark/jobs/build_gold.py --mode incremental --start-ts/--end-ts`, `tools/backfill_bronze.py`, `tools/replay_dlq.py` | Backfill rentang sama dua kali → row count & digest sama; retry via NATS `nak` | `docs/recovery_runbook.md` (digest before/after), `docs/batch_runbook.md` |
| **F-04** Stream processing | ✅ | NATS JetStream + `seaweedfs-bridge` + `consumer` durable pull; `nats-init` membuat 7 stream | Upload objek → event muncul di stream tanpa trigger manual; restart consumer → pending diproses | `docs/silver-consumer.md`, `docs/adr/ADR-01-broker.md`, `jetstream_consumer_num_pending` |
| **F-05** Event-time, late, dedup, DLQ | ✅ | `event_time` vs `ingest_time`; watermark per bucket + `CONSUMER_ALLOWED_LATENESS_MIN=20`; dedup `bucket|key|etag` (TTL 72 h); DLQ `wmata-dlq` (`max_deliver=3`) | Kirim event duplikat, late, dan JSON rusak | `docs/f05_f08_f12_evidence.md` §1 (DLQ `malformed_json`, `late_event`) |
| **F-06** Medallion (bronze/silver/gold) | ✅ | Bronze SeaweedFS (`bronze_2020/`, `bronze_2026/`, `tomtom/`, `ddot/`, `reference/`), Silver `bus_trip_snapshot`/`route_stats`/`tomtom_*`/`ddot_*`, Gold `trip_delay_features`, marts, `model_predictions` | Query per layer; `\dt` per database | `docs/data_catalog.md`, `docs/data_dictionary.md`, `silver/ddl/`, `gold/ddl/` |
| **F-07** Analytical storage & consistency | 🟡 | ACID PostgreSQL+Spock sebagai tabel format setara; Parquet snapshot `s3://wmata/gold_parquet/version=<run_id>/` + manifest | Upsert/replay idempoten; cek manifest & row count | `docs/adr/ADR-07-storage.md`, `docs/parquet_storage.md` — **batasan**: bukan Iceberg/Delta (tanpa time travel/merge-on-read) |
| **F-08** Data quality sebagai gate | ✅ | `quality/checks.py` (32 check, dataset yang belum di-ingest berstatus `skipped`), `quality/gx_gate.py` (GX 1.25), `quality/quarantine.py` (row-level) + hook di `gold/finalize_gold.py` & `dagster/assets/retrain.py` | Jalankan `python -m quality.checks --layer all`; insert baris invalid ke staging | `quality/reports/latest.json` (`pass 25 / warn 0 / fail 0 / skipped 4`), `public.data_quality_runs`, `docs/f05_f08_f12_evidence.md` §2 (`quarantined=1`, `bad_left_in_staging=0`) |
| **F-09** Metadata, ownership, lineage | ✅ | `docs/data_catalog.md` (owner/klasifikasi/retensi), `docs/data_dictionary.md`, `docs/lineage.json`, `governance/run_log.py` → `public.pipeline_runs` (run_id, input/output dataset, row_counts, git_commit) | Telusuri satu `run_id` dari Bronze ke Gold | `SELECT * FROM pipeline_runs ORDER BY started_at DESC`; panel `/pipeline` kolom Run ID |
| **F-10** Serving SQL & API | ✅ | `gold/ddl/007_serving.sql` (5 view), FastAPI `serving/api/main.py` (25+ endpoint: read-only marts, session login/logout, ops, admin) | `curl` endpoint; tanggal invalid → `422`; role kurang → `403`; login → cookie sesi | `docs/serving_api.md` (tabel endpoint + status code), `docs/serving_queries.md` |
| **F-11** Dataset ML, eksperimen, versioning | ✅ | `ml/train_trip_delay.py` (22 fitur, split time-based, seed, MLflow tags `git_commit`/`dataset_hash`/`feature_hash`), `ml/promote_model.py` (gate MAE/RMSE/F1) | Bandingkan 2 eksperimen pada test set sama | `docs/f11_report.md` (v1/v2/v3: MAE 2.1876/2.1861/2.1835), MLflow UI `:5000` |
| **F-12** Integrasi inference ML | ✅ | `ml/stream_inference.py` (primary) + `ml/batch_inference.py`; `model_predictions` menyimpan `input_record_id`, `model_version`, `predicted_at`, score, `status`, `error`, `inference_run_id`; `POST /v1/predictions/validate` | Kirim payload valid & malformed | `docs/f05_f08_f12_evidence.md` §3 (200 vs 422 dengan daftar error) |
| **F-13** Dashboard analitik | ✅ | MetroPulse DC 5 halaman (`/`, `/live-map`, `/root-cause`, `/ml-forecast`, `/pipeline`) membaca layer serving secara dinamis; login sesi + gate admin; ≥4 metrik bisnis, filter tanggal & rute, freshness, insight ML | Buka `http://localhost:18000/login`, sign in, ubah filter tanggal → angka berubah; analyst tidak bisa membuka konten `/pipeline` | `serving/api/static/`, `docs/serving_api.md`, screenshot di laporan |
| **F-14** Metrics & structured logs | ✅ | VictoriaMetrics (10 scrape target) + Vector → VictoriaLogs; log JSON wajib `timestamp/level/service/run_id`; dashboard `/pipeline` menampilkan CPU/RAM/disk, durasi job, lag, error, versi model | Query `run_id:<id>` di VictoriaLogs untuk melacak satu error | `docs/observability-standard.md`, `docs/observability` panel `/pipeline`, `shared/logging.py` |
| **F-15** Tiga alert teruji end-to-end | ✅ | `configs/vmalert/alerts.yml` (10 rule: A job gagal, B lag/freshness, C service/resource, + D replikasi/HAProxy, E DLQ) → `monitor` relay → Telegram | Matikan service / picu DLQ → alert `FIRING` masuk Telegram → pulihkan → `RESOLVED` | `monitor` counter `wmata_alert_notifications_total` (**34F/28R**), `POST /api/monitoring/test-alert` → `{"status":"sent"}`, `docs/runbooks/alerts.md` |
| **F-16** Kontrol keamanan & audit | ✅ | Dua jalur auth: sesi email/password (PBKDF2-HMAC-SHA256 200k, JWT HttpOnly/SameSite, TTL 12 h) + API key, keduanya lewat satu `require_role()` (`viewer`<`operator`<`admin`); lockout 12/5 menit per IP+akun; startup fail-closed tanpa `AUTH_*`; CORS restricted; audit `/v1/admin/audit`; secret hanya di `.env` | Login admin → `200`; password demo lama → `401`; analyst ke `/v1/ops/*` & `/v1/admin/*` → `403`; 12 login gagal → `429` + `Retry-After`; halaman login tidak memuat password | `docs/security_audit.md`, `serving/api/auth.py`, `tests/test_serving_api.py` (`test_login_lockout_after_repeated_failures`, `test_auth_module_fails_closed_without_secrets`, `SecurityRbacTest`) |
| **F-17** Recovery, backup, restore | ✅ | `tools/backup.sh` (DB + S3 + state + config + `SHA256SUMS` + manifest), `tools/restore.sh` (verify → restore → compare), HAProxy pinned failover + Spock | `TRUNCATE` → restore → bandingkan digest; `stop spock-silver-1` → failover → start → replicating | `docs/recovery_runbook.md` (drill 1 & 2 dengan timeline), `docs/adr/ADR-05-recovery-ha.md` |
| **F-18** Tests, version control, reproducibility | ✅ | 85 pytest (unit + integration-lite), termasuk auth lockout/fail-closed, `pyproject.toml` pythonpath, git repo | `PYTHONPATH=.:ml:serving/api pytest tests/ --ignore=tests/test_train_helpers.py -q` | `85 passed`; `docs/test_report.md` |
| **F-19** Profiling & trade-off | ✅ | `tools/benchmark.py` (throughput batch, lag p50/p95, serving p95, resource), A/B `CONSUMER_SPARK_MODE` | Jalankan benchmark 2 mode; bandingkan CSV | `docs/benchmark.md`, `docs/benchmark_results.csv` (0,72 s vs 16,32 s; API p95 26 ms; lag p95 11 s) |
| **F-20** Demo & laporan | 🟡 | `docs/evidence_matrix.md` (dokumen ini), `docs/demo_script.md`, `docs/team_contributions.md`, README sinkron | Ikuti skrip demo | **Perlu diisi tim**: file PPT final + rekaman video + nama anggota yang tampil |

## Catatan batasan yang dinyatakan terbuka

1. **F-07**: Parquet bersifat snapshot imutabel, bukan tabel transaksional
   (tanpa merge-on-read / time travel). Keterbatasan + alasan ada di `ADR-07`.
2. **F-02**: schedule `batch_ingest` & `weekly_retrain` sengaja `STOPPED` agar
   tidak menumpuk data duplikat saat volume live belum stabil; bukti eksekusi
   manual + idempotensi tersedia.
3. **F-16**: TLS tidak diaktifkan karena seluruh port terikat ke loopback
   (`127.0.0.1`) pada host demo; logout tidak mencabut JWT yang sudah dicuri
   (stateless, berlaku sampai `exp` ≤ 12 jam). Risiko terdaftar di
   `docs/security_audit.md`.
4. **F-20**: PPT, video, dan daftar kontribusi per anggota harus dilengkapi
   manual oleh tim sebelum pengumpulan.
