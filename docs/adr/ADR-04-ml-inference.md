# ADR-04: Inference method, data characteristics, endpoint security, baseline model

## Status
Accepted — `ml/stream_inference.py`, `ml/batch_inference.py`,
`ml/train_trip_delay.py`, `serving/api/main.py`.

## Context

Target bisnis: memprediksi **proyeksi keterlambatan bus 14–16 menit ke depan**
(`target_deviation_15m`, jendela +15 menit pada `trip_key` yang sama dengan fitur
`progress_pct` dan `time_to_end_min`). Prediksi harus
tersedia saat operasional berjalan, dapat dikaitkan ke input record, dan
tidak boleh membebani jalur kritis.

Kandidat pendekatan:

| Opsi | Kelebihan | Kekurangan |
|---|---|---|
| **Batch inference harian** | murah, mudah diuji | tidak cocok untuk keputusan real-time |
| **Online API inference (request/response)** | latensi rendah per request | klien harus tahu kapan memanggil; stream posisi bus harus dipetakan manual |
| **Stream inference (konsumsi event + skor + publish)** | otomatis mengikuti data baru, hasil bisa dipakai dashboard/alert | butuh orkestrasi event + model registry |

## Decision

**Dua jalur inference, dengan stream inference sebagai jalur utama:**

1. **Stream inference (primary)** — `stream-inference` service
   - Terpicu event NATS `realtime.silver.merged` (fallback timer 30 s).
   - Menyinkronkan snapshot Silver terbaru → Gold features
     (`trip_delay_features`, `route_hourly_delay`, `route_daily_reliability`).
   - Memuat model `models:/trip_delay_lgbm@champion` dari MLflow; bila registry
     kosong, melakukan **bootstrap** (train + register + promote) agar platform
     tidak pernah "mati karena belum ada model".
   - Menulis `model_predictions` (`input_record_id = trip_key|snapshot_ts`,
     `model_version`, `predicted_at`, `predicted_delay_min`, `status`, `error`,
     `inference_run_id`) — idempoten via `ON CONFLICT`.
   - Publikasi hasil ke `wmata.realtime.inference` untuk SSE dashboard.
2. **Batch inference (offline/backfill)** — `ml/batch_inference.py`
   untuk mengisi ulang prediksi historis tanpa mengganggu jalur real-time.

### Karakteristik data
- Grain input: satu baris per `(trip_key, snapshot_ts)` setiap ±5 menit.
- 22 fitur: deviasi sekarang, speed, progress, sisa waktu, headway,
  jumlah stop, AADT/kecepatan koridor TomTom/DDOT, dan siklik waktu
  (`hour_sin/cos`, `dow_sin/cos`).
- Target: `target_deviation_15m` (deviasi 14–16 menit ke depan) +
  `target_late_5` (biner).
- Split time-based (train / valid / test) tanpa overlap → mencegah leakage.
- Cold-start: bila data < 4 minggu, training/promotion ditolak (`TRAIN_MIN_WEEKS`).

### Keamanan endpoint inference
- `POST /v1/predictions/validate` (role `viewer`): kontrak validasi payload —
  input tidak valid → `422` dengan daftar error, input valid → `200` dengan
  `predicted_delay_min` + `predicted_late`.
- API produksi bersifat **read-only** terhadap Gold; tidak ada endpoint yang
  menulis model atau menjalankan training.
- Autentikasi/RBAC + audit tercatat (`docs/security_audit.md`).
- Model artifact dimuat dari registry internal (MLflow di jaringan Docker),
  bukan dari URL publik.

### Mengapa LightGBM (bukan deep learning / ARIMA)?
- Data tabular, sedikit fitur, ukuran sedang (ratusan ribu baris) → gradient
  boosting adalah baseline kuat dan cepat.
- Inference latency rendah (ms) — cocok untuk siklus 30 detik.
- Mudah dijelaskan (feature importance) untuk kebutuhan audit/akademik.
- Baseline pembanding: naive persistence (`deviation_now` dibawa ke depan);
  model harus mengalahkan baseline ini pada test set.

## Consequences

**Positif**
- Prediksi selalu mengikuti data baru tanpa trigger manual.
- Setiap prediksi dapat ditelusuri ke `model_version` + `inference_run_id`.
- Rekonsiliasi ground truth 14–16 menit otomatis mengisi `actual_delay_min`
  dan memperbarui `model_performance_daily` (MAE/RMSE/accuracy).

**Negatif / batasan**
- Skor model mengikuti kualitas Silver; bila Silver kosong, siklus inference
  gagal (tercatat sebagai `failed` di `pipeline_runs`, bukan silent).
- Satu model global untuk semua rute (bukan model per rute).
- Bila MLflow belum berisi model, bootstrap memakai data yang ada — akurasi
  awal lebih rendah sampai data live mencukupi.
- Tidak ada online learning; pembaruan model lewat retrain terjadwal.

## Evidence
- `ml/stream_inference.py` (bootstrap, scoring, NATS publish, rekonsiliasi)
- `ml/train_trip_delay.py`, `ml/promote_model.py` (split, MLflow tags, gate)
- `docs/f11_report.md` (3 eksperimen: MAE 2.18 / RMSE 3.37 / R² 0.80)
- `gold/ddl/006_inference.sql` (kolom status/error/inference_run_id)
- Drill valid vs malformed: `docs/f05_f08_f12_evidence.md`
