# ADR-02: File format, object store, table format, partition key, and retention

## Status
Accepted — diimplementasikan di `dlt/`, `spark/jobs/bronze_to_silver.py`,
`spark/jobs/export_gold_parquet.py`, `configs/seaweedfs/s3.json`.

## Context

TBP F-06/F-07 menuntut raw/bronze yang bisa di-replay, validated/silver,
curated/gold, plus Parquet dan "table format atau ACID setara". Host hanya satu
Docker host dengan disk ±120–300 GB.

## Decision

### 1. Bronze — objek imutabel di SeaweedFS (S3)
| Aspek | Keputusan | Alasan |
|---|---|---|
| Format | `JSONL.GZ` (streaming) & `GeoJSON` (DDOT) | sumber apa adanya, mudah di-replay, kompresi ±10× |
| Object store | **SeaweedFS** (`:8333`, path-style S3) | ringan, S3-compatible, satu binary, tanpa lisensi cloud |
| Partisi | `bucket/prefix/date=YYYY-MM-DD/filename.jsonl.gz` | pruning per tanggal untuk backfill |
| Retensi | `bronze_2026` & `reference` dijaga; `bronze_2020` statis | replay historis tanpa biaya storage berulang |

### 2. Silver & Gold — PostgreSQL ACID (Spock multi-master)
| Aspek | Keputusan | Alasan |
|---|---|---|
| Format | tabel PostgreSQL (bukan Parquet langsung) | butuh upsert transaksional, FK-free grain ketat, query latensi rendah untuk API |
| Table/ACID | **PostgreSQL ACID + Spock** sebagai pengganti Iceberg/Delta | lihat `ADR-07-storage.md` untuk analisis lengkap keterbatasan |
| Business key | `bus_trip_snapshot(trip_key, snapshot_ts)`, `route_stats(route_id)`, `trip_delay_features(trip_key, snapshot_ts)`, `model_predictions(input_record_id, model_version)` | dedup & upsert idempoten |
| Update policy | `INSERT ... ON CONFLICT DO UPDATE` (upsert), staging + merge per chunk 20k | idempoten saat replay/backfill |
| Partisi | tidak dipartisi fisik; pruning lewat index `(route_id, snapshot_ts)` dan `service_date` | volume masih ±600k baris; partitioning prematur menambah kompleksitas |

### 3. Analytical copy — Parquet snapshot
| Aspek | Keputusan |
|---|---|
| Path | `s3://wmata/gold_parquet/<table>/version=<run_id>/` |
| Kompresi | Snappy |
| Partisi | `service_date` (dan `model_version` untuk prediksi) |
| Manifest | `_manifest/<run_id>.json` + `_latest.json` (row count, partitions, watermark, git commit) |
| Retensi | 7 snapshot terakhir |

### Alasan memilih SeaweedFS, bukan MinIO/S3 cloud
- SeaweedFS lebih ringan untuk satu host (filer + volume + S3 gateway sekaligus).
- Tetap S3-compatible sehingga `boto3`, Spark `s3a://`, dan MLflow tidak perlu
  kode khusus.
- Sumber data wajib lokal (aturan TBP), jadi cloud storage tidak boleh dipakai
  sebagai komponen utama.

## Consequences

**Positif**
- Bronze bisa di-replay penuh (`tools/backfill_bronze.py`), tidak ada data loss
  saat pipeline diubah.
- Upsert transaksional menjamin replay/backfill menghasilkan hasil semantik sama.
- Parquet snapshot memberi pembacaan kolumnar untuk ML/audit/benchmark.

**Negatif / batasan**
- Parquet di sini **immutable snapshot**, bukan tabel transaksional
  (tanpa merge-on-read, time travel, atau schema evolution otomatis).
- Tidak ada kompaksi otomatis; retensi harus dikelola job/manual.
- Trino belum punya katalog S3/Iceberg sehingga Parquet tidak di-query langsung.
- Partition key level objek (bukan level tabel) berarti pruning ditentukan nama
  file, bukan metadata tabel.

## Evidence
- `docs/parquet_storage.md`, `docs/adr/ADR-07-storage.md`
- `spark/jobs/export_gold_parquet.py`, `spark/jobs/verify_parquet.py`
- `s3://wmata/gold_parquet/_latest.json` (manifest aktif)
- `silver/ddl/*.sql`, `gold/ddl/*.sql` (business key + index)
- Backup/inventaris objek: `tools/backup.sh` → `s3/s3_manifest.json`
