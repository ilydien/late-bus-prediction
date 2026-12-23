# Runbook: ML Inference & Model Registry

Operasi layanan ML: `stream-inference`, `batch_inference`, training/promosi
model di MLflow, dan rekonsiliasi ground truth. Terkait alert
`ServiceDown` (service `stream-inference`) dan `PipelineJobFailed`.

Referensi kode: `ml/stream_inference.py`, `ml/batch_inference.py`,
`ml/train_trip_delay.py`, `ml/promote_model.py`, `dagster/assets/inference.py`,
`dagster/assets/retrain.py`, `docs/adr/ADR-04-ml-inference.md`,
`docs/retraining.md`, `docs/f11_report.md`.

---

## 1. Cek Cepat

```bash
# Status service ML
docker compose -f compose.dev.yaml --profile dev ps | grep -E "stream-inference|mlflow"

# Heartbeat stream-inference (< 1800 s = sehat)
docker exec wmata-lateness-stream-inference-1 \
  python3 -c "import os,time; p='/tmp/stream_inference_heartbeat'; print(open(p).read(), time.time()-os.path.getmtime(p))"

# Log inference
docker compose -f compose.dev.yaml --profile dev logs --tail=100 stream-inference

# Prediksi terbaru & performa harian
docker compose -f compose.dev.yaml --profile dev exec -T spock-gold-1 \
  psql -U postgres -d wmata -c \
  "SELECT max(predicted_at), count(*) FROM public.model_predictions WHERE status='success';"
docker compose -f compose.dev.yaml --profile dev exec -T spock-gold-1 \
  psql -U postgres -d wmata -c \
  "SELECT * FROM public.model_performance_daily ORDER BY service_date DESC LIMIT 5;"

# Registry MLflow (alias champion/challenger)
curl -s "http://127.0.0.1:5000/api/2.0/mlflow/registered-models/alias?name=trip_delay_lgbm&alias=champion" | jq

# Endpoint serving
curl -s http://127.0.0.1:18000/v1/model/performance | head -c 400
```

---

## 2. Diagnosa

| Gejala | Kemungkinan penyebab | Cek |
|---|---|---|
| `model_predictions` tidak bertambah | `stream-inference` mati, Silver kosong, MLflow unreachable | heartbeat, log, `GET /v1/freshness` |
| Prediksi ada tapi `actual_*` kosong | rekonsiliasi belum jalan (< 15 menit) atau `trip_key` tidak cocok | `reconcile_ground_truth_15m`, umur prediksi |
| Error "no champion" | registry kosong / alias hilang | cek alias MLflow; bootstrap otomatis saat start |
| Prediksi melonjak error | model buruk/stale, data Silver berubah | `model_performance_daily`, bandingkan `model_version` |
| `batch_inference` gagal | tidak ada `@champion`, tabel fitur kosong | log Dagster run, `pipeline_runs` |

---

## 3. Tindakan Pemulihan

### 3.1 Restart `stream-inference`

```bash
docker compose -f compose.dev.yaml --profile dev restart stream-inference
```

Saat start, service:
- memuat `models:/trip_delay_lgbm@champion` dari MLflow;
- bila registry kosong → **bootstrap**: training + register + promote `@champion`;
- mulai loop event-driven (`realtime.silver.merged`, debounce 1,5 s) dengan
  fallback timer 30 s.

### 3.2 Isi celah prediksi dengan batch inference

```bash
docker run --rm --network wmata-lateness_wmata-lateness-dev \
  --env-file .env wmata-ml \
  python /app/batch_inference.py --model-alias champion --limit 500 --dry-run

docker run --rm --network wmata-lateness_wmata-lateness-dev \
  --env-file .env wmata-ml \
  python /app/batch_inference.py --model-alias champion --limit 500
```

Opsi: `--since`, `--until` (rentang waktu), `--model-version` (override alias),
`--run-id` (korelasi ke `pipeline_runs`).

### 3.3 Retrain & promosi manual

```bash
# Materialize fitur Gold terbaru (jika perlu)
docker exec -e DAGSTER_HOME=/tmp/dagster_home \
  wmata-lateness-dagster-user-code-1 \
  sh -c 'mkdir -p /tmp/dagster_home && dagster asset materialize \
    -f /opt/dagster/app/definitions.py --select gold_trip_delay_features'

# Latih model baru (MLflow run)
docker run --rm --network wmata-lateness_wmata-lateness-dev \
  --env-file .env wmata-ml python /app/train_trip_delay.py

# Promosi kandidat (gate MAE/RMSE/F1)
docker run --rm --network wmata-lateness_wmata-lateness-dev \
  --env-file .env wmata-ml \
  python /app/promote_model.py --candidate-version <N>
```

Kandidat yang lolos mendapat alias `champion`; yang gagal mendapat
`challenger` dan champion lama tetap. Detail gate & window training:
`docs/retraining.md`.

### 3.4 Rollback `@champion`

```bash
# Lihat semua versi
curl -s "http://127.0.0.1:5000/api/2.0/mlflow/model-versions/search?filter=name='trip_delay_lgbm'" | jq

# Set alias champion ke versi sebelumnya
curl -s -X POST http://127.0.0.1:5000/api/2.0/mlflow/registered-models/alias \
  -H 'Content-Type: application/json' \
  -d '{"name":"trip_delay_lgbm","version":"<N-1>","alias":"champion"}'

docker compose -f compose.dev.yaml --profile dev restart stream-inference
```

Verifikasi `model_version` pada prediksi baru berubah ke versi rollback.

### 3.5 Aktifkan / matikan schedule ML

Di Dagster UI (`http://localhost:3000`) atau:

```bash
docker exec -e DAGSTER_HOME=/tmp/dagster_home \
  wmata-lateness-dagster-user-code-1 \
  dagster schedule list -f /opt/dagster/app/definitions.py
```

`batch_inference_job_schedule` (04:00) dan `weekly_retrain_job_schedule`
(Senin 02:00) default `STOPPED`; aktifkan hanya setelah data live mencukupi
(`docs/retraining.md` § Activation checklist).

---

## 4. Verifikasi

```bash
# Prediksi baru masuk dengan versi model terbaru
docker compose -f compose.dev.yaml --profile dev exec -T spock-gold-1 \
  psql -U postgres -d wmata -c \
  "SELECT model_version, count(*), max(predicted_at)
   FROM public.model_predictions
   WHERE predicted_at > now() - interval '10 minutes'
   GROUP BY model_version;"

# Ringkasan run inference (sukses/gagal)
docker compose -f compose.dev.yaml --profile dev exec -T spock-gold-1 \
  psql -U postgres -d wmata -c \
  "SELECT run_id, status, row_counts, error
   FROM public.pipeline_runs
   WHERE job_name IN ('stream_inference','batch_inference','trip_delay_model','model_promotion')
   ORDER BY started_at DESC LIMIT 10;"
```

---

## 5. Batasan yang Diketahui

- Satu model global untuk semua rute; tidak ada online learning.
- Bila Silver kosong, siklus inference gagal dan tercatat `failed` di
  `pipeline_runs` (bukan silent).
- Bootstrap saat registry kosong memakai data yang ada → akurasi awal bisa
  lebih rendah.
- Revocation/alias di MLflow bergantung container `mlflow` dan volume
  `mlflow_db` + bucket `mlflow` (ikut backup `tools/backup.sh`).

---

## 6. Referensi

- `ml/stream_inference.py`, `ml/batch_inference.py`, `ml/train_trip_delay.py`,
  `ml/promote_model.py`
- `dagster/assets/inference.py`, `dagster/assets/retrain.py`
- `gold/ddl/006_inference.sql`, `gold/ddl/003_retrain.sql`
- `docs/adr/ADR-04-ml-inference.md`, `docs/retraining.md`, `docs/f11_report.md`
- `docs/runbooks/alerts.md` — Alert A & C
