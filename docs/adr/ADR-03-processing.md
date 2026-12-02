# ADR-03: Batch & stream processor choice and resource bounds

## Status
Accepted — `consumer/bronze_consumer.py`, `spark/jobs/*`, `dagster/`, `dlt/`.

## Context

Kebutuhan: batch ingest terjadwal, transformasi incremental dengan retry &
backfill, serta stream consumer yang bisa replay. Host: 1 Docker host
(28 core / 31 GB RAM di mesin uji, target minimum 8 vCPU / 16 GB).

Kandidat:

| Opsi | Kelebihan | Kekurangan |
|---|---|---|
| **Python consumer + Apache Spark (micro-batch)** | satu bahasa, Spark dipakai untuk batch & stream, JDBC langsung ke PostgreSQL | JVM startup mahal bila per-batch submit |
| Spark Structured Streaming | checkpoint & watermark bawaan | butuh cluster continu, sulit "satu batch = satu file manifest", lebih berat di host tunggal |
| Flink | event-time terbaik | RAM/JVM besar, kompleks untuk lab |
| Pure Python (pandas/polars) | sangat ringan | file GTFS/GeoJSON besar (30 MB+/file) → memory pressure, tidak ada paralelisme |

## Decision

**Micro-batch Spark yang dikendalikan consumer Python**, dengan dua mode:

1. `CONSUMER_SPARK_MODE=persistent` (default, dipakai produksi demo)
   Satu `SparkSession` hidup di proses consumer; setiap batch memanggil
   `process_manifest(spark, manifest)` langsung.
2. `CONSUMER_SPARK_MODE=submit` (fallback)
   Setiap batch men-spawn `spark-submit` baru.

Siklus per batch:

```text
pull NATS (<=200 event)
  -> validasi JSON / event-time / dedup / DLQ
  -> truncate staging
  -> Spark baca S3 -> tulis *_staging
  -> merge_silver.py upsert ON CONFLICT per 20k chunk
  -> ack NATS + publish realtime.silver.merged
```

Batch terjadwal & backfill:

- `dlt` (one-shot/asset `bronze_ingest`) menarik arsip 2020 → Bronze.
- Dagster: `gold_trip_delay_features` (Spark incremental), `trip_delay_model`,
  `model_promotion`, `batch_inference`, `data_quality_audit`,
  `gold_parquet_export`.
- Backfill/retry: `tools/backfill_bronze.py` (replay objek Bronze),
  `spark/jobs/build_gold.py --mode incremental --start-ts/--end-ts`,
  `tools/replay_dlq.py`.

### Batas sumber daya yang diketahui

| Komponen | Limit | Alasan |
|---|---|---|
| `consumer` | 1.5 GB / 1.5 CPU | JVM driver + pandas kecil + psycopg2 |
| `spark-worker` | 2.5 GB / 2.0 CPU (`--cores 2 --memory 2g`) | satu worker, tidak ada autoscaling |
| `spark-master` | 768 MB / 0.75 CPU | koordinasi saja |
| `trino` | 1 GB / 1 CPU | query ad-hoc, bukan jalur kritis |
| `dagster-user-code` | 1 GB / 1 CPU | menjalankan container Spark/ML via docker socket |

Batasan yang diakui: satu worker berarti throughput batch dibatasi
±2 core paralel; backlog besar (>10k file) harus dipecah (`CONSUMER_BATCH_SIZE`).

## Consequences

**Positif**
- Satu bahasa (Python) untuk ingest, transform, ML, dan API.
- Manifest per batch memberi provenance (`source_manifest` di `pipeline_runs`).
- Mode `persistent` menghindari JVM startup per batch (lihat benchmark: 0.72 s vs
  16.3 s untuk batch kecil).
- Fallback `submit` membuat consumer tahan terhadap JVM crash.

**Negatif / batasan**
- Bukan Structured Streaming: tidak ada checkpoint/watermark bawaan Spark;
  watermark & lateness dikelola sendiri di consumer.
- Backlog besar butuh waktu drain; tidak ada autoscaling.
- `spark-worker` adalah single point of failure untuk semua transformasi.

## Evidence
- `consumer/bronze_consumer.py` (mode, ack, DLQ, watermark)
- `spark/jobs/bronze_to_silver.py`, `spark/jobs/build_gold.py`
- `dagster/definitions.py` (5 job + 5 schedule)
- `docs/batch_runbook.md`, `docs/retraining.md`
- `docs/benchmark.md` (persistent vs submit)
