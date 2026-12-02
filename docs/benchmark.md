# Benchmark & Profiling Report (`F-19`)

Pengukuran dijalankan pada satu host Docker lokal:

| Item | Nilai |
|---|---|
| CPU | 28 logical cores |
| RAM | 31,1 GB |
| Disk | 297 GB (NVMe), pemakaian ±233 GB saat uji |
| Stack | `compose.dev.yaml --profile dev` (34 container) |
| Data | Silver 593.631 `bus_trip_snapshot`, Gold 7.948 `model_predictions`, 1.296 MB object storage |
| Alat | `tools/benchmark.py` (CSV append-only) |

Metode: sampel diambil **berurutan** dengan urutan sama untuk kedua mode,
jumlah request tetap (40 × `/v1/freshness`, 20 × `/v1/routes/delay`), sampel
metrik VictoriaMetrics diambil dari jendela 30 menit terakhir dengan step 15 s
(±150–320 titik). Request pertama tidak dibuang, tetapi karena jumlah sampel
besar efek warm-up tidak material (p50 ≈ p95).

## 1. Hasil agregat (CSV: `docs/benchmark_results.csv`)

| Metrik | `persistent` | `submit` |
|---|---:|---:|
| API `/v1/freshness` p95 | 26,1 ms | 21,4 ms |
| API `/v1/routes/delay` p95 | 27,3 ms | 40,7 ms |
| Stream lag p50 / p95 | 6,5 s / 11,3 s | 7,9 s / 12,3 s |
| Stream freshness p50 / p95 | 27,7 s / 496,0 s | 27,5 s / 496,0 s |
| Total memori container | 11.009,8 MB | 8.276,2 MB |
| Storage dir | 1.296 MB | 1.296 MB |
| Silver rows | 593.631 | 593.915 |
| Gold predictions | 7.948 | 8.232 |

Catatan: nilai `p95 freshness 496 s` berasal dari stream **`wmata-inference`
saat idle** (tidak ada event inference baru bila tidak ada data baru), bukan
keterlambatan pemrosesan. Lag pemrosesan sebenarnya (`wmata_stream_processing_lag_seconds`)
adalah **6–12 detik**.

## 2. Throughput batch (dari `public.pipeline_runs`)

| Job | Runs | Avg | Max |
|---|---:|---:|---:|
| `tomtom_traffic_poller` | 5 | 14,26 s | 17,94 s |
| `silver_consumer` (semua) | 30 | 3,91 s | 50,74 s |
| `wmata_live_poller` | 23 | 2,34 s | 4,57 s |
| `stream_inference` | 96 | 2,25 s | 11,02 s |

Distribusi `silver_consumer` (26 run < 5 s, 4 run ≥ 5 s):

| p50 | p95 | max |
|---:|---:|---:|
| 0,964 s | 15,729 s | 50,736 s |

Run ≥ 5 s adalah **backfill besar** (1 file arsip WMATA 2020 = 587.533 baris
diserap dalam ±50,7 s → **≈ 11.600 baris/detik** untuk merge + upsert JDBC).

Throughput nyata operasional (data live 2026): 1 file ≈ 300 bus / 60 s,
selesai ±0,7–1,3 s per batch → **≈ 300–430 baris/detik**, jauh di bawah
kapasitas, sehingga aman untuk penambahan rute.

## 3. Eksperimen before/after: `CONSUMER_SPARK_MODE`

Ini satu-satunya knob yang punya dampak besar dan mudah diukur.

**Hipotesis:** mode `submit` men-spawn `spark-submit` baru per batch sehingga
membayar JVM startup (~6–15 s) setiap batch.

**Perlakuan:** satu event Bronze traffic di-replay identik pada kedua mode.

| Mode | Durasi batch | Catatan |
|---|---:|---|
| `persistent` | **0,72 s** | SparkSession dipakai ulang (285 baris) |
| `submit` | **16,32 s** | `spark-submit` + JVM init + job (285 baris) |

**Selisih: ±15,6 s per batch** (≈ **22× lebih lambat** untuk batch kecil).
Karena polling berjalan setiap 60 detik, mode `submit` menghabiskan 27 % dari
siklus hanya untuk startup JVM dan menaikkan lag.

**Keputusan:** `CONSUMER_SPARK_MODE=persistent` sebagai default produksi demo,
dengan `submit` disimpan sebagai fallback saat JVM dianggap tidak sehat
(`SparkRunner` otomatis reset bila terdeteksi error fatal).

## 4. Analisis bottleneck

| # | Bottleneck | Bukti | Dampak | Mitigasi terpasang |
|---|---|---|---|---|
| 1 | JVM startup per batch | 16,3 s vs 0,72 s | lag stream naik saat backlog | `persistent` + reset otomatis hanya pada error fatal |
| 2 | Merge upsert JDBC per chunk 20k | run backfill 50,7 s untuk 587k baris; `n_dead_tup` Gold naik | tabel membengkak (dead tuples) | `VACUUM` manual + index `(route_id, snapshot_ts)` |
| 3 | Single Spark worker | 2 core / 2 GB | paralelisme batch terbatas | `CONSUMER_BATCH_SIZE` dipecah; worker bisa dinaikkan |
| 4 | `stream-inference` membaca 1.000 baris terbaru tiap 30 s | avg 2,25 s, max 11 s | prediksi tertinggal bila backlog | trigger event-driven + debounce 1,5 s |
| 5 | `tomtom-poller` | avg 14,3 s (17 request HTTP berurutan ke TomTom) | siklus poll 10 menit, aman; kuota 2.450/hari | `TOMTOM_MAX_DAILY_REQUESTS` guard + `requests_used_today` |
| 6 | Spark memori | `spark-worker` 1,7 GB saat aktif | berpotensi OOM bila file lebih besar | `mem_limit 2.5 GB`, shuffle partition 8 |
| 7 | Serving latency | p95 20–41 ms, 0 error | baik | query hanya ke read-only frontend + index Gold |

## 5. Analisis resource

- Total memori seluruh container terukur **8,3–11,0 GB** dari host 31,1 GB
  (headroom ±65 %). Batas `mem_limit` total (worst case) ≈24,8 GB sehingga
  konfigurasi masih aman meski semua job berjalan bersamaan — rincian di
  `docs/resource_budget.md`.
- Object storage 1.296 MB: 49 file `bronze_2020` (±1 GB) + `gold_parquet` +
  artifact MLflow.
- Ukuran tabel Gold terbesar: `model_predictions` 4,0 MB,
  `trip_delay_features` 2,8 MB — sangat kecil dibanding kapasitas disk.

## 6. Kesimpulan

1. Jalur kritis (API + stream lag) nyaman: **p95 API < 45 ms**, **lag p95 ≈ 11–12 s**.
2. Perubahan konfigurasi paling berdampak adalah **reuse SparkSession**
   (22× lebih cepat untuk batch kecil).
3. Bottleneck berikutnya bila volume naik: merge JDBC (dead tuples) dan
   single Spark worker — bukan broker, bukan API.
4. Rekomendasi lanjutan: `VACUUM (ANALYZE)` terjadwal, naikkan `--cores`
   worker, dan pertimbangkan partitioning `service_date` bila
   `trip_delay_features` > 10 juta baris.

## 7. Reproduksi

```bash
# baseline
python3 tools/benchmark.py --label baseline_persistent --out docs/benchmark_results.csv

# A/B: mode submit
CONSUMER_SPARK_MODE=submit docker compose -f compose.dev.yaml --profile dev \
  up -d --no-deps --force-recreate consumer
docker compose -f compose.dev.yaml --profile dev exec -T consumer \
  python3 - --wmata-prefix __none__ --traffic-prefix __none__ \
  --tomtom-prefix tomtom/flow/ --limit 1 < tools/backfill_bronze.py
python3 tools/benchmark.py --label submit_mode --out docs/benchmark_results.csv --append

# kembali ke default
docker compose -f compose.dev.yaml --profile dev up -d --no-deps --force-recreate consumer
```
