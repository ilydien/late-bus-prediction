# ADR-07: Analytical storage and consistency

## Context

The platform already has an ACID serving layer:

- PostgreSQL silver/gold via Spock
- idempotent `ON CONFLICT` upserts
- backfill and replay
- versioned model artifacts in MLflow

The TBP F-07 requirement asks for:

- Parquet for analytical datasets
- a table format (Iceberg/Delta/Hudi) **or** an equivalent ACID
  database with documented limitations
- evidence of write/update/upsert/replay
- a table version/snapshot
- schema evolution

The local environment is a single Docker host. Running Iceberg/Delta/Hudi
would add JVM/table-format dependencies and operational overhead without a
second storage tier.

## Decision

Use a **two-tier analytical design**:

1. **PostgreSQL gold** remains the ACID serving layer.
   - API/dashboard read from PostgreSQL.
   - Upserts, retries, and backfills are transactional.

2. **Parquet snapshots in SeaweedFS (plus Trino SQL catalog)** are the analytical copy.
   - Versioned immutable snapshots:

     ```text
     s3://wmata/gold_parquet/<table>/version=<run_id>/
     ```

   - Stable latest query path for Trino (`lake_parquet.gold.*`):

     ```text
     s3://wmata/gold_parquet_latest/<table>/
     ```

   - Partitioned by `service_date` (or `model_version` for `model_predictions`) where applicable.
   - Snappy compression.
   - Immutable per `run_id`, with automatic 7-version retention cleanup and Trino partition sync inside `dagster/assets/parquet_export.py`.

3. A manifest is written for each snapshot:

   ```text
   s3://wmata/gold_parquet/_manifest/<run_id>.json
   s3://wmata/gold_parquet/_latest.json
   ```

   The manifest records row counts, paths, partitions, source watermark, and
   git commit.

4. Runtime lineage is recorded in `public.pipeline_runs`.

## Why not Iceberg/Delta/Hudi?

- The local Docker host has limited RAM/CPU for an additional table-format
  catalog and compaction workload.
- PostgreSQL already provides ACID, upsert, replay, and schema evolution.
- Parquet snapshots give the analytical/reproducibility benefit without
  replacing the serving layer.
- The limitation is documented here: Parquet snapshots are immutable, not a
  transactional table. Updates are made in PostgreSQL and exported as a new
  snapshot.

## Consequences

### Positive

- F-07 Parquet requirement is met.
- Snapshot/version is explicit via `version=<run_id>`.
- ML/audit/benchmark can use a stable snapshot.
- Serving remains low-latency in PostgreSQL.
- No API/dashboard rewrite.

### Negative

- Parquet files are not ACID/table-format; there is no merge-on-read or time-travel syntax (`AS OF` SQL).
- Schema evolution is snapshot-level: old snapshots keep their old schema.
- Cross-catalog SQL access works through Trino (`lake_parquet.gold.*` using Hive FileMetastore + native S3) alongside PostgreSQL (`gold_wmata.public.*`), while Trino partitions sync automatically during `gold_parquet_export` (`configs/trino/init_lake_parquet.sql`).
- Retention keeps the latest 7 successful export versions (`PARQUET_RETENTION_VERSIONS=7`).

## Evidence

- `spark/jobs/export_gold_parquet.py`
- `spark/jobs/verify_parquet.py`
- `configs/trino/catalog/lake_parquet.properties` & `configs/trino/init_lake_parquet.sql`
- Dagster `gold_parquet_export` (2+ versioned snapshots in `pipeline_runs` & SeaweedFS `_manifest/`)
- Cross-catalog Trino SQL join between `lake_parquet.gold.*` and `gold_wmata.public.*`
- schema evolution: `model_predictions` includes `status`, `error`,
  `inference_run_id`
