# Data quality automation

## Layers

| Layer | Gate |
|---|---|
| Silver | custom SQL checks |
| Gold staging | Great Expectations + custom SQL |
| Gold | custom SQL checks |
| Gold audit | GX gold + all custom checks |

## Gold asset

`gold_trip_delay_features` runs:

```text
Spark staging
→ GX staging gate
→ custom staging checks
→ finalize gold
→ custom gold checks
```

If GX or custom staging fails, gold finalize is not executed.

## Daily audit

Asset:

```text
data_quality_audit
```

Job:

```text
data_quality_audit_job
```

Schedule:

```text
data_quality_audit_schedule
cron: 0 5 * * *
timezone: America/New_York
status: RUNNING
```

The audit runs even when gold is skipped, and checks the current silver/gold
state.

## Output

```text
public.data_quality_runs
quality/reports/latest.json
quality/reports/gx_latest.json
gx_quality/gx/uncommitted/data_docs/local_site/index.html
public.pipeline_runs
```

## Manual run

```bash
docker exec -e DAGSTER_HOME=/tmp/dagster_home \
  wmata-lateness-dagster-user-code-1 \
  sh -c 'mkdir -p /tmp/dagster_home && dagster asset materialize \
    -f /opt/dagster/app/definitions.py --select data_quality_audit'
```

## Current result

```json
{
  "checks": 32,
  "pass": 31,
  "warn": 1,
  "fail": 0,
  "gx_success": true
}
```

The warning is freshness because the current gold data is from 2020.

## Row-level quarantine (F-08)

Gold staging rows that violate business rules are moved before merge:

```text
trip_delay_features_staging
        │ rule scan (quality/quarantine.py)
        ▼
public.data_quality_quarantine   (reason, business_key, raw_payload, run_id)
        │ valid rows only
        ▼
public.trip_delay_features
```

- DDL: `gold/ddl/008_quarantine.sql`
- Runner: `python -m quality.quarantine --dataset gold_staging --run-id <id>`
- Hook: `gold/finalize_gold.py` runs the quarantine scan automatically before the
  upsert when the table exists, so invalid rows never reach curated Gold.
- Rules: `null_primary_key`, `null_required_dimension`,
  `null_target_deviation_15m`, `out_of_range_target_deviation_15m`,
  `out_of_range_deviation_now`, `out_of_range_progress_pct`,
  `out_of_range_speed_kmh`.
- Evidence: `SELECT reason, count(*) FROM public.data_quality_quarantine GROUP BY 1;`
  and the `quarantined` counter in `GET /v1/ops/overview` → `data_quality.summary`.

## Failure behavior

- critical custom check failure → asset fails
- GX failure → asset fails
- invalid staging rows → quarantined (row-level) and excluded from Gold
- source not ingested yet → check reported as `skipped` (severity `info`), so it
  does not fail the gate and does not mask real failures
  (current example: DDOT GeoJSON has not been loaded into `s3://traffic/ddot/`)
- `pipeline_runs.status = failed`
- report JSON contains the failing check
- no gold mutation in the audit itself

## Maintenance

Heavy upserts leave dead tuples behind. Run periodically (or schedule it):

```bash
./tools/maintenance.sh            # VACUUM (ANALYZE) + quality audit
./tools/maintenance.sh --vacuum   # reclaim only
./tools/maintenance.sh --quality  # refresh the /pipeline DQ panel only
```

## Known gaps

- data-quality alerts are not wired to the monitor
- DDOT datasets are `skipped` until the GeoJSON sources are ingested
- freshness warning is expected when only the 2020 archive is loaded
