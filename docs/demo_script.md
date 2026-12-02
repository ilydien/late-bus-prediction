# Demo Script (F-20)

Skrip 15–20 menit untuk video demo / presentasi. Urutkan supaya setiap klaim
langsung terlihat, bukan hanya dijelaskan.

## 0. Persiapan (5 menit sebelum mulai)

```bash
docker compose -f compose.dev.yaml --profile dev up -d
docker compose -f compose.dev.yaml --profile dev ps          # semua healthy
export OP=$(grep ^API_OPERATOR_KEY .env | cut -d= -f2)
export AD=$(grep ^API_ADMIN_KEY .env | cut -d= -f2)
```

Tab browser yang disiapkan: `http://localhost:18000` (Executive Pulse),
`/pipeline`, `http://localhost:5000` (MLflow), `http://localhost:31311` (NATS NUI),
`http://localhost:8404` (HAProxy stats), Telegram desktop.

## 1. Problem statement & arsitektur (2 menit)

- Masalah: penumpang butuh tahu apakah bus akan **terlambat saat tiba di halte
  akhir rute** (contoh A→B→C→D; yang diprediksi adalah delay di D).
- Tunjukkan diagram: sources → Bronze (SeaweedFS) → NATS → Spark → Silver/Gold
  (Postgres+Spock) → MLflow/inference → Dashboard.
- Sebut 3 keputusan arsitektur: `ADR-01` broker, `ADR-02` storage, `ADR-04` ML.

## 2. Sumber data & batch (2 menit)

```bash
docker compose -f compose.dev.yaml --profile dev logs --tail=5 wmata-poller
docker compose -f compose.dev.yaml --profile dev logs --tail=5 dlt
```
- Tunjukkan poller live menulis `s3://wmata/bronze_2026/…` (306 bus / 60 s).
- Tunjukkan `dlt` melewati tanggal yang sudah ada (`SKIP … ALL DONE`) → idempotensi.

## 3. Streaming & event-time (3 menit)

- Jalankan `python3 tools/backfill_bronze.py --limit 1` → event masuk.
- Di `consumer` log: `Collected batch` → `merged chunk` → `Acked batch dur=…`.
- Demo DLQ:

```bash
python3 tools/replay_dlq.py --list --limit 5
```
- Jelaskan dedup (`bucket|key|etag`), watermark 20 menit, `max_deliver=3`.

## 4. Quality gate & quarantine (2 menit)

```bash
docker exec -e PYTHONPATH=/opt/dagster/app wmata-lateness-dagster-user-code-1 \
  python -m quality.checks --layer all
docker compose -f compose.dev.yaml --profile dev exec -T spock-gold-1 psql -U postgres -d wmata \
  -c "SELECT reason, count(*) FROM public.data_quality_quarantine GROUP BY 1;"
```
- Klik panel **Data Quality** di `/pipeline` → badge `Quarantined`.

## 5. ML: training, registry, inference (3 menit)

- MLflow UI: experiment `wmata-trip-delay`, model `trip_delay_lgbm` versi + alias
  `champion`, metrik MAE/RMSE.
- Log `stream-inference`: `Scored 1000 predictions (… late)` dan publikasi NATS.
- Tunjukkan tabel `model_predictions` punya `input_record_id`, `model_version`,
  `inference_run_id`.
- Uji input invalid:

```bash
curl -s -X POST http://localhost:18000/v1/predictions/validate \
  -H "Content-Type: application/json" -H "X-API-Key: $OP" \
  -d '{"trip_key":"","route_id":"70","deviation_now":999}'
# -> 422 dengan daftar error
```

## 6. Dashboard (3 menit)

- Executive Pulse: SLA %, distribusi delay, hotspot rute/koridor.
- Live Fleet Map: posisi bus + diagnosa penyebab per bus.
- ML Forecast: prediksi +15 menit vs aktual, MAE.
- `/pipeline`: Tier 1/2/3, Spock per-node, TomTom quota, job performance,
  Live Log Explorer (klik baris → JSON inspector).
- Ganti tema ☀/☾ untuk menunjukkan konsistensi desain.

## 7. Security (2 menit)

```bash
curl -s -o /dev/null -w "%{http_code}\n" http://localhost:18000/v1/freshness       # 401
curl -s -o /dev/null -w "%{http_code}\n" -H "X-API-Key: $(grep ^API_VIEWER_KEY .env|cut -d= -f2)" \
  http://localhost:18000/v1/ops/overview                                            # 403
curl -s -H "X-API-Key: $AD" http://localhost:18000/v1/admin/audit | head -c 400     # 200 + audit
```
- Tunjukkan `.env.example` tidak berisi key; `.env` di `.gitignore`.

## 8. Alerting nyata (2 menit)

```bash
docker compose -f compose.dev.yaml --profile dev stop seaweedfs-bridge
# tunggu ~60-90 s -> Telegram: ServiceDown FIRING
docker compose -f compose.dev.yaml --profile dev start seaweedfs-bridge
# -> Telegram: RESOLVED
```
Sekaligus tunjukkan `/pipeline` Tier 1 berubah `DEGRADED/DOWN` lalu kembali `UP`.

## 9. Fault injection & recovery (3 menit)

```bash
docker compose -f compose.dev.yaml --profile dev stop spock-silver-1
curl -s http://localhost:8404/ | grep spock-silver-1      # DOWN
# query tetap jalan lewat node 2
docker compose -f compose.dev.yaml --profile dev start spock-silver-1
docker compose -f compose.dev.yaml --profile dev exec -T spock-silver-1 \
  psql -U postgres -d wmata -c "SELECT subscription_name,status FROM spock.sub_show_status();"
```
- Lanjutkan dengan restore cepat: `./tools/restore.sh <backup> --verify-only`.

## 10. Benchmark & penutup (2 menit)

- `docs/benchmark.md`: API p95 26 ms, lag p95 11 s, 11.600 rows/s, 22× speed-up
  SparkSession reuse.
- Sebut batasan terbuka (Parquet bukan Iceberg, schedule retrain STOPPED, tanpa TLS
  pada host demo) — menunjukkan kejujuran teknis.

## Checklist bukti yang harus terlihat di video

- [ ] Semua container healthy
- [ ] Poller live menulis ke S3
- [ ] Consumer ack batch + DLQ berisi event rusak
- [ ] Quality report + quarantine row
- [ ] MLflow registry + alias champion
- [ ] Dashboard 5 halaman (minimal 4 KPI bisnis + 2 filter)
- [ ] `401` dan `403` nyata
- [ ] Telegram FIRING & RESOLVED
- [ ] Failover Spock + query tetap jalan
- [ ] Angka benchmark ditampilkan
