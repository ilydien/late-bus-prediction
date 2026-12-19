# WMATA Real-Time Lateness Platform

A medallion-architecture data platform for **WMATA** (Washington Metropolitan Area Transit Authority) transit and traffic data, predicting **bus lateness at the route's final stop** in near real time. Bronze objects live in **SeaweedFS** (S3), silver and gold tables live in two-node **PostgreSQL + Spock** multi-master clusters, and changes are streamed into **NATS JetStream** through **Debezium** and SeaweedFS filer webhooks. Every database client reaches the silver and gold clusters through **HAProxy**. Predictions are served by a FastAPI backend and the **MetroPulse DC** dashboard, with metrics/logs/alerts in VictoriaMetrics, VictoriaLogs, and vmalert.

> **Status: end-to-end operational on a local Docker host (34 containers).** Live polling (WMATA + TomTom), NATS → Spark → Silver merge, Gold features, LightGBM training + MLflow registry, stream inference, the MetroPulse DC dashboard (5 pages), 27-service health monitoring, 10 alert rules with Telegram relay, email/password session login + API-key RBAC with audit, row-level quarantine, verified backup/restore, and measured benchmarks are all implemented and exercised. This repository is the submission for **TBP: Advanced Data Platform Engineering** — see [docs/evidence_matrix.md](docs/evidence_matrix.md) for the requirement-by-requirement proof index.

---

## Table of Contents

- [Architecture](#architecture)
- [Layer Model](#layer-model)
- [Repository Layout](#repository-layout)
- [Data Flow](#data-flow)
- [NATS JetStream](#nats-jetstream)
- [Debezium CDC](#debezium-cdc)
- [SeaweedFS and the Event Bridge](#seaweedfs-and-the-event-bridge)
- [NATS NUI](#nats-nui)
- [Spark & Trino](#spark--trino)
- [Serving API & Dashboard](#serving-api--dashboard)
- [Observability, Alerting & Security](#observability-alerting--security)
- [Operations: Backup, Recovery & Benchmarks](#operations-backup-recovery--benchmarks)
- [Tech Stack](#tech-stack)
- [Prerequisites](#prerequisites)
- [Setup & Run](#setup--run)
- [Service Ports](#service-ports)
- [Configuration Files](#configuration-files)
- [Smoke Tests](#smoke-tests)
- [Status & Roadmap](#status--roadmap)
- [Known Issues](#known-issues)
- [Troubleshooting](#troubleshooting)

---

## Architecture

```mermaid
flowchart LR
    src[WMATA + traffic sources] -->|dlt, planned| s3[(SeaweedFS bronze S3)]

    s3 -->|filer webhook| bridge[seaweedfs-bridge]
    bridge -->|bronze events| nats[[NATS JetStream]]

    subgraph silver_cluster[Silver: Spock multi-master]
        silver[(spock-silver-1)]
        silver2[(spock-silver-2)]
        silver <-->|bidirectional replication| silver2
    end

    haproxy[HAProxy] -->|RW 5433 / RO 5435| silver_cluster
    dbt[dbt] -->|RW 5433| haproxy
    debezium[Debezium Server x2] -->|RW 5433| haproxy
    debezium -->|silver CDC| nats

    subgraph gold_cluster[Gold: Spock multi-master]
        gold[(spock-gold-1)]
        gold2[(spock-gold-2)]
        gold <-->|bidirectional replication| gold2
    end

    haproxy -->|RW 5434 / RO 5436| gold_cluster
    dagster[Dagster assets] -->|RW 5434| haproxy
    trino[Trino] -->|RO 5435 / 5436| haproxy
    spark[Spark] -->|RW 5433| haproxy

    nats --> consumers[inference + dashboard, planned]
    gold --> consumers
```

The silver and gold layers are each a **two-node Spock active-active cluster**: both nodes accept writes, both hold the full dataset, and there is no sharding or partitioning. Spock replicates changes in both directions. HAProxy is the only network entry point; application containers never resolve `spock-*` hostnames directly.

HAProxy uses **Mode A pinned failover** for write traffic. `balance first` sends every RW connection to node 1 while it is healthy; node 2 is a hot `backup` and takes over automatically when node 1 fails its health check. Pinning batch writers avoids two nodes running the same DDL or bulk load concurrently. Read-only frontends use `balance roundrobin` across both nodes.

| Frontend | Port | Backends | Balance |
|----------|------|----------|---------|
| `silver_rw` | `5433` | `spock-silver-1`, `spock-silver-2` (backup) | `first` |
| `silver_ro` | `5435` | both silver nodes | `roundrobin` |
| `gold_rw` | `5434` | `spock-gold-1`, `spock-gold-2` (backup) | `first` |
| `gold_ro` | `5436` | both gold nodes | `roundrobin` |
| HAProxy stats | `8404` | — | — |

Spock is configured in `configs/spock/init/` (per-node Postgres settings, databases, extensions, `pg_hba.conf`) and `configs/spock/wire/` (one-shot node definitions and bidirectional subscriptions). The wiring job is idempotent and waits for each subscription to reach `replicating`.

**Spock caveats for this stack:**

- Every replicated table needs a primary key or a unique index used as replica identity. Spock does not support standalone `REPLICA IDENTITY FULL`, and `spock.repset_add_all_tables` silently skips tables that lack an index-based identity. dbt models must therefore define a primary key.
- DDL is replicated only when `spock.enable_ddl_replication` and the `ddl_sql` replication set are active. Keep DDL writes on one node at a time (HAProxy Mode A does this) or wrap them with `spock.replicate_ddl`.
- Sequences are not conflict-free across nodes. `snowflake` is installed where available; otherwise use explicit IDs rather than `serial`.
- `UNLOGGED` and `TEMPORARY` tables are not replicated.
- Replication is asynchronous. A conflict is resolved by the configured `last_update_wins` policy; check `spock.resolutions` when investigating divergence.
- Debezium replication slots are node-bound. After an HAProxy failover, the new node may not have the same slot/LSN, so expect to re-snapshot. See [Known Issues](#known-issues).

---

## Layer Model

| Layer | Store | Written by | Read by | Databases / buckets | Schema |
|-------|-------|------------|---------|---------------------|--------|
| **Bronze** | SeaweedFS S3 | dlt (planned) | nobody in dbt/Dagster | `wmata`, `traffic` buckets | n/a |
| **Silver** | Spock cluster `spock-silver-1` + `spock-silver-2` (via `haproxy`) | dbt | Debezium, Dagster, Trino, Spark | `wmata`, `traffic` | `public` |
| **Gold** | Spock cluster `spock-gold-1` + `spock-gold-2` (via `haproxy`) | Dagster assets | dashboard / consumers (planned), Trino | `wmata`, `traffic` | `public` |

The infrastructure database (`postgres-infra`) is separate and remains a single node: it holds `dagster_db` and `mlflow_db`. It is not part of the Spock replication topology.

---

## Repository Layout

```text
.
├── compose.dev.yaml            # All 32 services (dev profile)
├── .env.example                # Environment template (no secrets)
├── dlt/                        # Ingestion (poller + archive ingest)
│   ├── ingest_wmata_2020.py    # WMATA 2020 archive -> bronze
│   ├── poll_wmata_live.py      # WMATA live BusPositions poller (60 s)
│   └── poll_tomtom_traffic.py  # TomTom flow + incidents poller (10 min)
├── seaweedfs/bridge/           # Filer webhook -> NATS JetStream
├── consumer/                   # NATS -> Spark -> silver (long-running)
│   ├── bronze_consumer.py
│   └── merge_silver.py         # idempotent ON CONFLICT upsert
├── spark/
│   ├── jobs/                   # bronze_to_silver, build_gold, parquet export
│   ├── conf/spark-defaults.conf
│   └── Containerfile
├── silver/ddl/                 # silver + staging tables
├── gold/ddl/                   # gold tables, quality, lineage, inference, serving, quarantine
├── gold/finalize_gold.py       # quarantine -> upsert -> watermark
├── geo/build_route_ddot.py     # route x DDOT feature build
├── quality/                    # custom checks, GX gate, row-level quarantine
├── governance/run_log.py       # pipeline_runs lineage helper
├── ml/                         # train, promote, batch inference, stream inference
├── serving/api/                # FastAPI + MetroPulse DC dashboard (static/)
├── monitor/health_monitor.py   # 27 probes + vmalert -> Telegram relay
├── shared/                     # logging (JSON+run_id), metrics, alerts, retry
├── tools/                      # backfill, DLQ replay, backup, restore, benchmark
├── dagster/                    # 7 assets, 5 jobs, 5 schedules, IO managers
├── dbt/                        # profiles + sources (validation target)
├── configs/                    # spock, haproxy, debezium, vector, vmalert, trino, mlflow, grafana
├── docs/                       # runbooks, contracts, ADRs, evidence, reports
│   ├── adr/                    # ADR-01 broker, ADR-02 storage, ADR-03 processing,
│   │                           # ADR-04 ML, ADR-05 recovery, ADR-07 analytical storage
│   ├── evidence_matrix.md      # F-01..F-20 requirement -> code -> proof
│   ├── security_audit.md       # access matrix, secrets, threat checklist
│   ├── recovery_runbook.md     # backup/restore + failover drill timeline
│   ├── benchmark.md            # F-19 results & bottleneck analysis
│   └── runbooks/alerts.md      # alert A..E troubleshooting
├── tests/                      # 94 host unit tests + LightGBM helpers (pytest)
└── storage/                    # gitignored; created at runtime
```

---

## Data Flow

1. **Ingestion.** `wmata-poller` (60 s) and `tomtom-poller` (10 min) write raw objects to `s3://wmata/bronze_2026/…` and `s3://traffic/tomtom/…`; the one-shot `dlt` job backfills the 2020 WMATA archive into `s3://wmata/bronze_2020/…`.
2. **Bronze events.** The SeaweedFS filer emits a webhook per create/update/delete. `seaweedfs-bridge` maps the object path to a subject and publishes the envelope to JetStream; an upload therefore never waits for a scheduler.
3. **Silver.** The `consumer` service pulls events, validates/dedups/enforces event-time lateness, runs the Spark `bronze_to_silver` job into staging, then `merge_silver.py` upserts into Silver through HAProxy RW (`haproxy:5433`). Spock replicates each commit to the other node.
4. **Silver CDC.** Two Debezium Server instances tail the Silver WAL (`pgoutput`, filtered to non-staging tables) and publish change events to the silver streams.
5. **Gold.** Dagster/Spark assets build `trip_delay_features`, route marts, DDOT features, and Parquet snapshots through HAProxy RW (`haproxy:5434`); invalid staging rows are quarantined first.
6. **Consumers.** `stream-inference` scores the newest features with `trip_delay_lgbm@champion`, writes `model_predictions`, publishes to `wmata.realtime.inference`, and `serving-api` exposes it to the MetroPulse DC dashboard (SSE for live updates).

### Event payloads

- **Bronze:** the raw SeaweedFS envelope (SeaweedFS 4.53 uses `message`, which holds the filer `old_entry`/`new_entry`)

  ```json
  {"event_type": "create", "key": "/buckets/wmata/...", "message": {...}}
  ```

- **Silver:** Debezium change events on `<domain>.realtime.silver_data.public.<table>`.
- **Inference:** reserved for the lateness inference service (`wmata.realtime.inference`).

---

## NATS JetStream

`nats-init` creates the streams once and owns their retention; Debezium and the bridge only publish.

| Stream | Subjects | Retention | Max bytes |
|--------|----------|-----------|-----------|
| `wmata-bronze` | `wmata.realtime.bronze_data`, `wmata.realtime.bronze_data.>` | 3 days | 2 GB |
| `traffic-bronze` | `traffic.realtime.bronze_data`, `traffic.realtime.bronze_data.>` | 3 days | 2 GB |
| `wmata-silver` | `wmata.realtime.silver_data`, `wmata.realtime.silver_data.>` | 7 days | 5 GB |
| `traffic-silver` | `traffic.realtime.silver_data`, `traffic.realtime.silver_data.>` | 7 days | 5 GB |
| `wmata-inference` | `wmata.realtime.inference`, `wmata.realtime.inference.>` | 7 days | 1 GB |

All streams use file storage, `limits` retention, `discard old`, and a **2 minute duplicate window**. Subject convention:

```text
<domain>.realtime.<layer>_data[.<schema>.<table>]
```

with `domain ∈ {wmata, traffic}` and `layer ∈ {bronze, silver}`.

---

## Debezium CDC

Debezium Server runs **one connector per instance**, so there are two containers.

| Setting | `debezium-wmata` | `debezium-traffic` |
|---------|------------------|--------------------|
| Source | `haproxy:5433` | `haproxy:5433` |
| Database | `wmata` | `traffic` |
| Slot | `wmata_silver` | `traffic_silver` |
| Publication | `wmata_silver_pub` | `traffic_silver_pub` |
| Topic prefix | `wmata.realtime.silver_data` | `traffic.realtime.silver_data` |
| Sink | NATS JetStream | NATS JetStream |

Both use `plugin.name=pgoutput`, `schema.include.list=public`, and `create-stream=false`. The sink subject list must contain **both** the bare prefix and `<prefix>.>` because schema-change events are emitted at the bare prefix.

`table.include.list` is still a placeholder, so every table in the `public` schema is currently captured. Debezium tails the Postgres WAL only; it never reads SeaweedFS.

**Slot failover.** A logical replication slot belongs to one physical node and stores its own LSN. Under normal operation Debezium connects to HAProxy and lands on `spock-silver-1`. If node 1 fails, HAProxy moves the connection to `spock-silver-2`, which does not have that slot. Debezium will either recreate the publication/slot from its saved offset (if the slot exists and the LSN is valid there) or require a reset. The accepted fallback for this dev stack is:

1. Pre-create the same slot and publication on both silver nodes, or
2. Reset the Debezium offset and let it **re-snapshot** the captured tables.

Both behaviours must be verified at runtime; see [Known Issues](#known-issues).

---

## SeaweedFS and the Event Bridge

### Buckets

| Bucket | Purpose | Identity |
|--------|---------|----------|
| `wmata` | Bronze objects for the WMATA domain | `wmata-key-id` |
| `traffic` | Bronze objects for the traffic domain | `traffic-key-id` |
| `mlflow` | MLflow artifacts | `mlflow-key-id` |

Buckets are created by `seaweedfs-init` after the filer is up. Credentials live in `configs/seaweedfs/s3.json` and the S3 gateway listens on `:8333`.

### Notifications

`configs/seaweedfs/notification.toml` configures the filer webhook:

- endpoint `http://seaweedfs-bridge:8080/events`
- event types `create`, `update`, `delete`
- `path_prefixes` limited to `/buckets/wmata/` and `/buckets/traffic/`

SeaweedFS has no native NATS notification target, and the S3 `PutBucketNotificationConfiguration` API is not used. The webhook is the supported path.

### Bridge

`seaweedfs/bridge/app.py` is a small stdlib HTTP server:

- `POST /events` — receives the SeaweedFS envelope, routes by path prefix, publishes to JetStream.
- `GET /health` — liveness probe.

Routing:

```text
/buckets/wmata/...   -> wmata.realtime.bronze_data
/buckets/traffic/... -> traffic.realtime.bronze_data
```

Each publish sets `Nats-Msg-Id` to the SHA-256 of the payload so retries are deduplicated inside the stream's 2 minute window. If NATS is unavailable the bridge returns `503`, which makes SeaweedFS retry with backoff.

---

## NATS NUI

`configs/nui/contexts/` is mounted read-only at `/nui-contexts` and imported at startup via `--nats-cli-contexts`. Imports are persisted in the `/db` volume and are idempotent (matched by import path), so restarting the container does not create duplicates.

| Context file | Connection name | Subject family |
|--------------|-----------------|----------------|
| `wmata-bronze.json` | `wmata-bronze` | `wmata.realtime.bronze_data` |
| `wmata-silver.json` | `wmata-silver` | `wmata.realtime.silver_data` |
| `wmata-inference.json` | `wmata-inference` | `wmata.realtime.inference` |
| `traffic-bronze.json` | `traffic-bronze` | `traffic.realtime.bronze_data` |
| `traffic-silver.json` | `traffic-silver` | `traffic.realtime.silver_data` |

Open <http://localhost:31311> and the connections are already listed.

---

## Spark & Trino

### Apache Spark (standalone)

`spark-master`, `spark-worker` and the one-shot `spark-submit` share one image built from `spark/Containerfile`. The image adds the jars the dev stack needs on top of `apache/spark:4.3.0`:

| Jar | Why |
|-----|-----|
| `hadoop-aws:3.5.0` | S3A filesystem (matches the Hadoop bundled with Spark 4.3) |
| `analyticsaccelerator-s3:1.3.1` | Required by hadoop-aws 3.5; S3A fails with `ClassNotFoundException` without it |
| `software.amazon.awssdk:bundle:2.35.4` | AWS SDK v2 used by `hadoop-aws` |
| `postgresql:42.7.14` | JDBC driver for the silver/gold clusters |

`spark/conf/spark-defaults.conf` points S3A at `http://seaweedfs:8333` (path-style, no TLS) and takes credentials from `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY`, which compose sets from the `SEAWEEDFS_*` variables. No secrets are stored in the config file. The explicit credential-provider class was removed because hadoop-aws 3.5 dropped `EnvironmentVariableCredentialsProvider`; the SDK v2 default chain reads the same environment variables.

```bash
# Connectivity check: SeaweedFS over S3A + PostgreSQL over JDBC
docker compose -f compose.dev.yaml --profile dev run --rm spark-submit \
  --master spark://spark-master:7077 /opt/spark/jobs/bronze_check.py

# Run any other job the same way
docker compose -f compose.dev.yaml --profile dev run --rm spark-submit \
  --master spark://spark-master:7077 /opt/spark/jobs/<job>.py
```

Master UI: <http://localhost:8082> · Worker UI: <http://localhost:8083>.

### Trino

Single-node Trino (`trinodb/trino:484`) with one PostgreSQL catalog per database **plus** an S3 Parquet catalog (`lake_parquet`) backed by Hive FileMetastore:

| Catalog | Connector target |
|---------|------------------|
| `silver_wmata` | `haproxy:5435/wmata` (PostgreSQL) |
| `silver_traffic` | `haproxy:5435/traffic` (PostgreSQL) |
| `gold_wmata` | `haproxy:5436/wmata` (PostgreSQL) |
| `gold_traffic` | `haproxy:5436/traffic` (PostgreSQL) |
| `lake_parquet` | `s3a://wmata/gold_parquet_latest/` (`hive` FileMetastore + native S3) |

Catalog files use `${ENV:...}` substitution. PostgreSQL catalogs point at the HAProxy read-only frontends, which round-robin both Spock nodes; `lake_parquet.gold.*` reads the latest Snappy Parquet snapshots exported from Gold in SeaweedFS (`configs/trino/init_lake_parquet.sql`) and supports cross-catalog SQL joins against `gold_wmata.public.*`.

```bash
# Interactive CLI
docker compose -f compose.dev.yaml --profile dev exec trino \
  trino --catalog lake_parquet --schema gold

# SHOW CATALOGS;
# SHOW TABLES FROM lake_parquet.gold;
# SELECT * FROM lake_parquet.gold.route_daily_reliability LIMIT 10;
```

Trino UI: <http://localhost:8080>. Raw Bronze JSONL/CSV files remain unindexed in SeaweedFS; Gold analytical tables are exposed to Trino via `lake_parquet.gold.*`.

---

## Serving API & Dashboard

**MetroPulse DC** — 5-page dashboard served by FastAPI at `http://localhost:18000`:

| Page | Path | Purpose |
|---|---|---|
| Executive Pulse | `/` | SLA, delay distribution, hotspot routes/corridors |
| Live Fleet Map | `/live-map` | GPS fleet, TomTom flow & incidents, per-bus cause diagnosis |
| Root Cause | `/root-cause` | delay cascade along trip progress, feature correlations |
| ML Forecast | `/ml-forecast` | +15 min predictions, MAE/RMSE, calibration scatter |
| Pipeline Health | `/pipeline` | Tier 1/2/3 service health, replication, job performance, DQ, live logs |

API: 25+ endpoints (see [docs/serving_api.md](docs/serving_api.md)) covering routes,
reliability, predictions, model performance, live buses, TomTom corridors/incidents,
coverage, stream status/events, ops overview/logs, auth, and admin governance.

Authentication & RBAC (`F-16`) has two paths that resolve to the same
`viewer < operator < admin` ladder:

- **Dashboard session** — sign in at `http://localhost:18000/login` with
  `AUTH_ADMIN_EMAIL` or `AUTH_USER_EMAIL` from `.env` and its password. The session
  is an HttpOnly, SameSite=lax JWT cookie (12 h, or 1 h without "remember").
  Admin can open `/pipeline`; the analyst account is a `viewer` and sees the admin gate.
- **API keys** — `API_VIEWER_KEY` / `API_OPERATOR_KEY` / `API_ADMIN_KEY` via
  `X-API-Key`, `Bearer`, or `?api_key=` (SSE). The `operator` tier is API-key only.

`serving-api` refuses to start without `AUTH_SECRET_KEY` (≥ 32 chars) and both
passwords (≥ 12 chars); there is no built-in credential. Login is rate-limited
(12 failures / 5 min per IP+account, 40 / 5 min per IP → `429`), HTTP security
headers + CSP (`frame-ancestors 'none'`) are enforced across responses, `/v1/auth/logout`
revokes JWT `jti` tokens server-side (`401` on replay), and every
`401`/`403`/login/logout event is audited at `/v1/admin/audit`.

---

## Observability, Alerting & Security

| Concern | Implementation |
|---|---|
| Metrics | VictoriaMetrics scrapes 10 targets (cAdvisor, HAProxy, NATS, 3× Postgres exporters, monitor, vmalert, VM, VL) |
| Logs | Vector parses Docker logs → JSON with `service`, `level`, `run_id`, `log_format` → VictoriaLogs |
| Health | `monitor` probes **27 services** every 30 s (HTTP/TCP, heartbeat files, cAdvisor liveness) |
| Alerts | 10 vmalert rules → `monitor` relay → Telegram (`FIRING` / `RESOLVED`) |
| Audit | RBAC denials + sensitive access logged as `job="security_audit"` and exposed to admins |
| Secrets | `.env` only (gitignored); `.env.example` carries placeholders, no live keys |

Alert rules: `PipelineJobFailed`, `StreamConsumerLagHigh`, `StreamFreshnessStale`,
`ServiceDown`, `HostResourceHigh`, `VictoriaMetricsDiskLow`, `SpockReplicationDown`,
`HAProxyBackendDown`, `DlqMessagesPresent`, `ServingApiDown`.
Runbooks: [docs/runbooks/alerts.md](docs/runbooks/alerts.md).
Security posture & threat checklist: [docs/security_audit.md](docs/security_audit.md).

---

## Operations: Backup, Recovery & Benchmarks

```bash
./tools/backup.sh                        # DB dumps + S3 inventory + state + configs + SHA256SUMS
./tools/restore.sh <backup> --verify-only
./tools/restore.sh <backup> --db-gold    # or --db-silver | --db-infra | --s3 | --all

./tools/backfill_bronze.py --limit 1     # replay existing bronze objects into NATS
python3 tools/replay_dlq.py --list       # inspect dead-letter queue
python3 tools/benchmark.py --label baseline --out docs/benchmark_results.csv
./tools/maintenance.sh                   # VACUUM (ANALYZE) + refresh the DQ panel
```

Verified drills (details in [docs/recovery_runbook.md](docs/recovery_runbook.md)):

| Drill | Result |
|---|---|
| Backup → `TRUNCATE` → restore Gold | 4.519 rows and MD5 digest identical |
| `stop spock-silver-1` | HAProxy moved RW to node 2, 590.501 rows still readable (RPO 0) |
| `start spock-silver-1` | `spock.sub_show_status() = replicating` again in ±23 s |

Performance: [docs/benchmark.md](docs/benchmark.md) — API p95 26 ms, stream lag p95 11 s,
batch merge ≈11.600 rows/s, and a 22× speed-up from reusing the SparkSession.

---

## Tech Stack

| Area | Technology |
|------|------------|
| Orchestration | Dagster (webserver, daemon, gRPC user code) |
| Transformations | dbt-postgres `1.9.0` |
| Ingestion | dlt (`dlt[postgres]`) |
| Databases (infra) | PostgreSQL `18.4-alpine3.24` (single node) |
| Databases (silver/gold) | pgEdge Postgres `18.7` + Spock `5.0.14`, two-node multi-master per layer |
| Database proxy | HAProxy `3.2-alpine` (RW pinned failover, RO round-robin) |
| Object storage | SeaweedFS `4.53` (S3 gateway + filer) |
| Messaging | NATS `2.15.2-alpine3.22` with JetStream |
| CDC | Debezium Server `3.0.0.Final` |
| Batch compute | Apache Spark `4.3.0` (standalone master + worker) |
| Federated SQL | Trino `484` (4 Postgres catalogs + `lake_parquet` S3 Parquet catalog) |
| ML tracking | MLflow `3.14.0` (Postgres backend, SeaweedFS artifacts) |
| Metrics | VictoriaMetrics |
| Logs | VictoriaLogs + Vector |
| Runtime | Python `3.12`, `nats-py==2.16.0` |
| Alerting | Telegram Bot API (optional) |

The Dagster user-code image also installs `great_expectations`, `xgboost`, `scikit-learn`, `pandas`, `numpy`, and `boto3` for the planned modeling work.

---

## Prerequisites

- Docker or Podman with Compose v2 (`docker compose`, not `docker-compose`)
- A POSIX filesystem for `storage/` (ext4, xfs, btrfs, ...). `postgres-infra` runs `initdb`, which cannot `chmod` its data directory on NTFS/exFAT/SMB mounts; if the repo lives on one, point `storage/` at a POSIX path with a symlink
- (Optional) AWS CLI or any S3 client for the smoke tests
- (Optional) Telegram bot token + chat ID for alerts

---

## Setup & Run

### 1. Configure the environment

```bash
cp .env.example .env
```

Then fill the **required** auth block — compose refuses to start while
`AUTH_SECRET_KEY` or the two passwords are empty:

```bash
openssl rand -hex 32   # paste as AUTH_SECRET_KEY
openssl rand -hex 12   # paste as AUTH_ADMIN_PASSWORD
openssl rand -hex 12   # paste as AUTH_USER_PASSWORD
```

Login accepts the email **or** username (`admin` / `analyst`). Passwords are never
committed; the login page lists accounts but not credentials.

Environment groups:

| Group | Variables |
|-------|-----------|
| Host binding | `HOST_IP` |
| Databases | `POSTGRES_DB_{INFRA,WMATA,TRAFFIC}`, `POSTGRES_{INFRA,SILVER,GOLD}_{HOST,USER,PASSWORD,PORT,READ_PORT,HOST_PORT}` |
| Host ports | `POSTGRES_SILVER_READ_HOST_PORT`, `POSTGRES_GOLD_READ_HOST_PORT`, `HAPROXY_STATS_HOST_PORT`, `MLFLOW_HOST_PORT` |
| Retention | `VM_RETENTION`, `VL_RETENTION` |
| SeaweedFS | `SEAWEEDFS_S3_ENDPOINT`, `SEAWEEDFS_ACCESS_KEY`, `SEAWEEDFS_SECRET_KEY`, bucket names, per-domain keys |
| Session login | `AUTH_SECRET_KEY`, `AUTH_ADMIN_EMAIL`, `AUTH_ADMIN_PASSWORD`, `AUTH_USER_EMAIL`, `AUTH_USER_PASSWORD`, `AUTH_SESSION_TTL_SECONDS`, `AUTH_COOKIE_SECURE`, `AUTH_TRUST_PROXY` |
| API-key RBAC | `API_AUTH_ENABLED`, `API_VIEWER_KEY`, `API_OPERATOR_KEY`, `API_ADMIN_KEY`, `CORS_ALLOW_ORIGINS` |
| Alerts | `TELEGRAM_BOT_API_KEY`, `TELEGRAM_CHAT_ID` |

`POSTGRES_*_HOST_PORT` and the other `*_HOST_PORT` variables only change the **host** binding; the in-network ports (`5433`-`5436`, `8404`, `5000`) stay the same for every container. Override them in `.env` when another local stack already owns the default ports. With the defaults the host ports match the table in [Service Ports](#service-ports).

Silver and gold clients must use `POSTGRES_SILVER_HOST=haproxy` / `POSTGRES_GOLD_HOST=haproxy` with the RW ports `5433` / `5434`. Read-only consumers use `POSTGRES_*_READ_PORT` (`5435` / `5436`). These are HAProxy ports and are the same inside the compose network and on the host. `postgres-infra` keeps `POSTGRES_INFRA_HOST=postgres-infra` and port `5432`.

### 2. Start services

```bash
docker compose -f compose.dev.yaml --profile dev up -d
```

Startup order is enforced with health and completion checks:

1. `postgres-infra` becomes healthy; all four `spock-*` nodes become healthy (image init scripts configure Spock and create `wmata` + `traffic`).
2. `spock-wire-silver` and `spock-wire-gold` create node definitions and bidirectional subscriptions, then exit.
3. `haproxy` becomes healthy; `db-ready` confirms both RW frontends answer `pg_isready`, then exits.
4. `seaweedfs` becomes healthy, then `seaweedfs-init` creates the buckets.
5. `nats` becomes healthy, then `nats-init` creates the streams.
6. `seaweedfs-bridge` starts after the streams exist.
7. `debezium-*`, `dbt`, `trino` and `spark-submit` wait for `db-ready` and the relevant `spock-wire-*` job.
8. `mlflow` starts after `postgres-infra` and `seaweedfs-init`.

### 3. Verify

```bash
docker compose -f compose.dev.yaml --profile dev ps
```

Wait until infrastructure services report `healthy` and one-shot services report `exited (0)`.

### 4. dbt

```bash
# Parse for a specific target
docker compose -f compose.dev.yaml --profile dev run --rm dbt parse --target silver_wmata

# Build silver for one domain
docker compose -f compose.dev.yaml --profile dev run --rm dbt run --target silver_wmata
```

Available targets: `silver_wmata` (default), `gold_wmata`, `silver_traffic`, `gold_traffic`.

### 5. Trino

```bash
docker compose -f compose.dev.yaml --profile dev exec trino \
  trino --catalog silver_wmata --schema public
```

### 6. Spark

```bash
docker compose -f compose.dev.yaml --profile dev run --rm spark-submit \
  --master spark://spark-master:7077 /opt/spark/jobs/bronze_check.py
```

### 7. Dagster

Open <http://localhost:3000>. `dagster/definitions.py` registers **7 assets, 5 jobs, and 5 schedules** (`parquet_export_schedule` and `data_quality_audit_schedule` `RUNNING`; `weekly_retrain`, `batch_inference`, and `batch_ingest` intentionally `STOPPED`).

---

## Service Ports

| Service | Host port | Container port | Notes |
|---------|-----------|----------------|-------|
| `postgres-infra` | `5432` | `5432` | `dagster_db`, `mlflow_db`; single node |
| `haproxy` (silver RW) | `5433` | `5433` | `wmata`, `traffic`; pinned to node 1 |
| `haproxy` (gold RW) | `5434` | `5434` | `wmata`, `traffic`; pinned to node 1 |
| `haproxy` (silver RO) | `5435` | `5435` | Round-robin both silver nodes |
| `haproxy` (gold RO) | `5436` | `5436` | Round-robin both gold nodes |
| `haproxy` (stats) | `8404` | `8404` | Backend health dashboard |
| `seaweedfs` (S3) | `8333` | `8333` | S3 gateway |
| `seaweedfs` (filer) | `8888` | `8888` | Filer HTTP |
| `seaweedfs` (master) | — | `9333` | Internal only |
| `seaweedfs-bridge` | `8081` | `8080` | Webhook receiver |
| `nats` | `4222` | `4222` | Client connections |
| `nats` | `8222` | `8222` | Monitoring HTTP |
| `nats-nui` | `31311` | `31311` | Web GUI |
| `trino` | `8080` | `8080` | Trino UI + `/v1/info` |
| `spark-master` | `7077` | `7077` | Cluster RPC |
| `spark-master` | `8082` | `8080` | Master UI |
| `spark-worker` | `8083` | `8081` | Worker UI |
| `dagster-webserver` | `3000` | `3000` | Dagster UI |
| `mlflow` | `5000` | `5000` | Tracking UI |
| `victoriametrics` | `8428` | `8428` | Metrics HTTP |
| `victorialogs` | `9428` | `9428` | Logs HTTP |
| `debezium-*` | — | `8080` | Health endpoint, internal only |
| `vector` | — | — | No exposed port |

All host ports bind to `${HOST_IP:-127.0.0.1}`.

---

## Configuration Files

| Path | Purpose |
|------|---------|
| `configs/postgres/init-dbs-infra.sh` | Creates `dagster_db` + `mlflow_db` |
| `configs/spock/init/*.sh` | Per-node Postgres/Spock config, databases, extensions, `pg_hba.conf` |
| `configs/spock/wire/run.sh` | Idempotent Spock node definitions and bidirectional subscriptions |
| `configs/haproxy/haproxy.cfg` | Silver/gold RW+RO frontends and stats |
| `configs/seaweedfs/s3.json` | S3 identities and credentials |
| `configs/seaweedfs/notification.toml` | Filer webhook target, filters, retry policy |
| `configs/debezium/wmata.properties` | Silver CDC for the `wmata` database |
| `configs/debezium/traffic.properties` | Silver CDC for the `traffic` database |
| `configs/nui/contexts/*.json` | NUI connections imported at startup |
| `configs/dagster/dagster.yaml` | Dagster storage + scheduler |
| `configs/dagster/workspace.yaml` | gRPC user-code location |
| `configs/vector/vector.yaml` | Container log collection |
| `configs/mlflow/Containerfile` | MLflow image with Postgres + S3 drivers |
| `configs/trino/*` | Trino config + 4 Postgres catalogs + `lake_parquet` S3 Parquet catalog (`init_lake_parquet.sql`) |
| `spark/Containerfile` | Spark image with S3A + JDBC jars |
| `spark/conf/spark-defaults.conf` | S3A endpoint/credentials provider, shuffle |
| `spark/jobs/*` | Spark jobs (example: `bronze_check.py`) |
| `configs/dashboard.placeholder/Caddyfile` | Reverse-proxy plan (no service yet) |

---

## Smoke Tests

```bash
# 1. Streams exist
docker compose -f compose.dev.yaml --profile dev \
  run --rm --entrypoint nats nats-init -s nats:4222 stream ls

# 2. NATS NUI imported the contexts
docker compose -f compose.dev.yaml --profile dev logs nats-nui | grep -i 'imported connection'

# 3. Upload an object and watch the bronze stream
echo '{"test":1}' > /tmp/sample.json
AWS_ACCESS_KEY_ID=wmata-key-id AWS_SECRET_ACCESS_KEY=wmata-secret-key \
  aws --endpoint-url http://localhost:8333 s3 cp /tmp/sample.json s3://wmata/sample.json
docker compose -f compose.dev.yaml --profile dev \
  run --rm --entrypoint nats nats-init -s nats:4222 sub 'wmata.realtime.bronze_data.>'

# 4. Debezium readiness
docker compose -f compose.dev.yaml --profile dev \
  exec debezium-wmata curl -sf http://localhost:8080/q/health/ready

# 5. dbt project parses
docker compose -f compose.dev.yaml --profile dev run --rm dbt parse --target silver_wmata

# 6. Trino lists its catalogs
docker compose -f compose.dev.yaml --profile dev exec trino trino --execute 'SHOW CATALOGS'

# 7. Spark reaches SeaweedFS (S3A) and Postgres (JDBC via HAProxy)
docker compose -f compose.dev.yaml --profile dev run --rm spark-submit \
  --master spark://spark-master:7077 /opt/spark/jobs/bronze_check.py

# 8. HAProxy sees both backends on each cluster
curl -s http://localhost:8404/ | grep -E 'spock-(silver|gold)-[12]'

# 9. Spock nodes and subscriptions are replicating
docker compose -f compose.dev.yaml --profile dev exec spock-silver-1 \
  psql -U postgres -d wmata -c 'SELECT * FROM spock.node;' \
  -c 'SELECT subscription_name, status FROM spock.sub_show_status();'

# 10. Writes replicate in both directions (run on node 1, read on node 2)
docker compose -f compose.dev.yaml --profile dev exec spock-silver-1 \
  psql -U postgres -d wmata -c \
  'CREATE TABLE IF NOT EXISTS public.spock_probe (id int PRIMARY KEY, note text);
   INSERT INTO public.spock_probe VALUES (1, $$from-node-1$$)
   ON CONFLICT (id) DO UPDATE SET note = EXCLUDED.note;'
docker compose -f compose.dev.yaml --profile dev exec spock-silver-2 \
  psql -U postgres -d wmata -c 'TABLE public.spock_probe;'
```

Step 3 requires the AWS CLI (or any S3 client). Deleting the object should also appear on the stream as a `delete` event.

---

## Status & Roadmap

| Area | State |
|------|-------|
| Compose infrastructure (Spock silver x2, Spock gold x2, postgres-infra, SeaweedFS, NATS, Debezium x2, MLflow, VictoriaMetrics, VictoriaLogs) | Implemented; all services healthy |
| Spock multi-master bootstrap (`configs/spock/init`) | Implemented; `output_plugin_libraries` includes `spock_output` and the replication role can call Spock control functions |
| Spock bidirectional wiring (`spock-wire-silver`, `spock-wire-gold`) | Implemented; validated, all subscriptions `replicating`, idempotent on rerun |
| HAProxy RW/RO routing and stats | Implemented; both backends per frontend report `UP` |
| Bucket bootstrap (`seaweedfs-init`) | Implemented; fails if a bucket is missing after creation |
| Stream bootstrap (`nats-init`) | Implemented; creates the 7 streams (`wmata-bronze`, `traffic-bronze`, `wmata-silver`, `traffic-silver`, `realtime-events`, `wmata-dlq`, `wmata-ml`) through the JetStream API |
| Bronze webhook bridge | Implemented; create/update/delete validated end to end |
| NUI context import | Implemented; five connections imported |
| Spark standalone cluster (`spark-master`, `spark-worker`, `spark-submit`) | Implemented; S3A + JDBC smoke test passes |
| Trino catalogs over silver/gold Postgres & Parquet | Implemented; 5 catalogs verified (`silver_*`, `gold_*`, plus `lake_parquet` S3 Parquet) |
| Silver CDC configuration | Implemented; change event validated on a probe table |
| dbt models | dbt is used for connectivity/validation (`sources.yml`); transformations run in Spark + SQL DDL because Spock needs explicit primary keys and staging/upsert control |
| NATS -> silver consumer | Implemented as a long-running service; Spark writes staging, then an idempotent upsert merges silver. See [docs/silver-consumer.md](docs/silver-consumer.md) |
| Historical bronze ingest | Implemented: auto one-shot `dlt` on compose up + `bronze_ingest` Dagster asset, state volume, existing-date skip, daily schedule STOPPED |
| Parquet analytical storage | Implemented: versioned Parquet snapshots, daily 03:30 ET schedule, retention 7, manifest, replay; see [docs/parquet_storage.md](docs/parquet_storage.md) |
| Serving SQL/API | Implemented: `gold/ddl/007_serving.sql`, FastAPI `serving/api`, 20+ read-only endpoints; see [docs/serving_api.md](docs/serving_api.md) |
| Batch inference | Implemented: `ml/batch_inference.py`, Dagster `batch_inference`, `model_predictions.status/error/inference_run_id`; v3 inference verified |
| Tests | `94 passed, 1 skipped` on host via plain `pytest` (`pyproject.toml` `pythonpath = [".", "ml", "serving/api"]`), plus 35 tests / **54% coverage** in `wmata-ml` |
| Data quality automation | GX staging gate + daily 05:00 ET `data_quality_audit`; 32 custom checks (`31 pass, 1 warn, 0 fail, 0 skipped` after DDOT+GTFS activation); **row-level quarantine** to `public.data_quality_quarantine`; see [docs/data_quality.md](docs/data_quality.md) |
| Batch contract, quality gate, lineage | Implemented: `docs/batch_contract.md`, custom checks + Great Expectations staging gate, `public.data_quality_runs`, `public.pipeline_runs`. See [docs/great_expectations.md](docs/great_expectations.md) |
| Dagster assets, jobs, schedules | 7 assets, 5 jobs, 5 schedules; weekly retrain + batch refresh **STOPPED** until live data volume justifies them |
| MLflow tracking | Implemented (healthy; Postgres backend, SeaweedFS artifacts) |
| dlt pipelines | Implemented: 2020 archive ingest + live WMATA/TomTom pollers + DDOT/GTFS ingest (`dlt/ingest_ddot.py`) |
| ML training / MLflow experiments | Implemented; `v2` (`without_ddot`, MAE `2.2733`, `@champion`) vs `v3` (`with_ddot`, MAE `2.2955`, `@challenger`) logged on 2020-01-10 test split against `baseline_persistence`/`baseline_route_hour`; see [docs/f11_report.md](docs/f11_report.md) |
| Weekly retraining | Implemented in [docs/retraining.md](docs/retraining.md); incremental gold + MLflow promotion gate |
| Inference service | Implemented: `stream-inference` (event-driven, 30 s fallback) + batch inference; auto-bootstrap `@champion` if registry empty |
| Dashboard backend / frontend | Implemented: MetroPulse DC (5 pages) served by `serving-api`, SSE live updates |
| Great Expectations suites | Implemented: GX 1.25 staging gate, Data Docs, JSON report |
| Health monitor | Implemented: 27 probes, `/api/monitoring/*`, Telegram relay, `POST /api/monitoring/test-alert` |
| Security (RBAC + audit) | Implemented: 3 roles, `401`/`403` tests, audit log endpoint; see [docs/security_audit.md](docs/security_audit.md) |
| Backup / restore / HA drills | Implemented & verified: `tools/backup.sh`, `tools/restore.sh`, failover drill; see [docs/recovery_runbook.md](docs/recovery_runbook.md) |
| Benchmarking | Implemented: `tools/benchmark.py` + `docs/benchmark_results.csv` + [docs/benchmark.md](docs/benchmark.md) |
| Architecture Decision Records | `docs/adr/ADR-01…ADR-05` + `ADR-07` |
| Evidence index | [docs/evidence_matrix.md](docs/evidence_matrix.md) — F-01..F-20 → code → proof |
| Caddy reverse proxy | Config placeholder, no service |

---

## Known Issues

- Spock requires an index-based replica identity (primary key or unique index) for `UPDATE`/`DELETE` replication. Tables created by dbt without a PK are skipped by `spock.repset_add_all_tables` and will diverge. Always define a primary key in dbt models.
- Spock does not support `REPLICA IDENTITY FULL` on its own; do not rely on it for keyless tables.
- dbt table materializations use `CREATE TABLE AS`. Whether the initial rows replicate depends on Spock's DDL handling and must be verified. If they do not, switch the model to `incremental`/`append` so the data load is a replicated `INSERT`. This test is still pending.
- Debezium logical replication slots are node-bound. Under HAProxy Mode A a failover to node 2 can lose the slot or its LSN. The fallback is a pre-created slot on both nodes or a Debezium re-snapshot. This test is still pending.
- Spock replication is asynchronous and conflict resolution is `last_update_wins`; concurrent writes to the same row on both nodes can lose an update. HAProxy Mode A reduces this by pinning batch writers to node 1.
- DDL should be applied on one node at a time. HAProxy Mode A pins RW traffic, but manual `psql` sessions that bypass HAProxy can still race.
- Sequences are not cluster-safe; `snowflake` is installed only if the image provides it. Prefer explicit IDs over `serial`.
- `postgres-infra` is a single node with no replication; it is not covered by Spock.
- `dbt/models/sources.yml` still references `PLACEHOLDER_TABLE`; silver/gold models are not written yet.
- Debezium runs with `publication.autocreate.mode=filtered` and an explicit
  `table.include.list` in `configs/debezium/{wmata,traffic}.properties`. New
  replicated tables must be added there (and the connector restarted) or their
  changes will not reach NATS. The optional `tomtom_move_corridor_stats` table is
  intentionally **not** listed while MOVE is disabled.
- `seaweedfs-init` still tolerates per-bucket `weed shell` errors (`|| true`) for idempotency, but now verifies every bucket through the filer and fails if one is missing.
- The SeaweedFS master UI on `9333` is not published to the host.
- The serving API has session + API-key authentication, but NATS, SeaweedFS, and the databases still have no authentication or TLS. This stack is for local development only; production needs TLS and per-service credentials.
- `monitor`, `inference`, `dashboard-*`, `dlt-*`, and `dbt` run only when invoked explicitly; the `dbt` service is a one-shot task, not a long-running service.
- Trino exposes Gold Parquet snapshots via `lake_parquet` (`s3a://wmata/gold_parquet_latest/`); raw Bronze SeaweedFS JSONL/CSV folders remain uncataloged.
- The Spark image downloads `hadoop-aws`, `analyticsaccelerator-s3`, the AWS SDK bundle and the JDBC driver from Maven Central at build time, so the first `build` needs network access and is large (the AWS SDK bundle alone is ~686 MB).
- Spark executors inherit `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` from `spark-worker`; rotating the SeaweedFS keys means recreating the Spark containers.
- `spark-submit` is a one-shot task (like `dbt`); use `docker compose run --rm` rather than `up`.
- `storage/` must be on a POSIX filesystem. `postgres-infra` runs `initdb`, which fails with `could not change permissions` on NTFS/exFAT/SMB; keep the repo there only if `storage/` is a symlink to a POSIX path.
- Host port bindings can collide with other local stacks. Override `POSTGRES_*_HOST_PORT`, `POSTGRES_*_READ_HOST_PORT`, `HAPROXY_STATS_HOST_PORT` and `MLFLOW_HOST_PORT` in `.env`; in-network ports are unchanged.
- `nats-init` talks to the JetStream API instead of `nats stream add`, which always prompts and fails without a TTY.
- The SeaweedFS bridge runs `nats-py` on a private asyncio loop; `/health` only proves the HTTP server is up, not that NATS is reachable.
- VictoriaLogs 1.53 is a distroless image (no shell, no `wget`), so its healthcheck invokes the binary with `-version`.
- `docker compose up -d` also starts the one-shot `dbt` service with no arguments, which exits non-zero after printing usage. Use `docker compose run --rm dbt ...` for real work.
- HAProxy failover between Spock nodes has been drilled, including automatic
  re-resolution when a node is recreated (see `docs/recovery_runbook.md`). The
  Debezium slot/LSN survival across a failover is still a documented risk, not a
  guarantee — keep a re-snapshot fallback.

---

## Troubleshooting

| Symptom | Cause / fix |
|---------|-------------|
| Login gagal (`401`) atau lupa kredensial | Cek `AUTH_ADMIN_*` / `AUTH_USER_*` di `.env`, lalu `docker compose -f compose.dev.yaml --profile dev up -d --force-recreate serving-api`. Password demo lama tidak berlaku lagi. |
| Login `429 Too many failed login attempts` | Lockout 12 gagal / 5 menit per IP+akun (40 / menit per IP). Tunggu `Retry-After` (300 s) atau restart `serving-api` (counter disimpan di memori). |
| Dashboard **"Tidak dapat memuat data"** padahal login berhasil | API key untuk skrip/SSE belum diisi: `grep ^API_ .env`; atau buka `http://localhost:18000/?api_key=<API_OPERATOR_KEY>`. |
| Dashboard kosong tanpa pesan (0 routes, semua `—`) | Halaman lama dari cache. Hard refresh (`Ctrl+Shift+R`); HTML kini dikirim dengan `Cache-Control: no-cache` dan `app.js?v=N` naik tiap rilis. |
| Preset **2020** kosong | Jalankan `python3 tools/backfill_bronze.py --limit N` untuk menambah hari arsip (5 hari 2020-01-06..10 terisi di cluster aktif). |
| Data Quality menampilkan `skipped`/`fail` untuk `ddot_*` | Jalankan `dlt/ingest_ddot.py`, `geo/build_route_ddot.py`, dan `build_gold.py --mode full` untuk mengisi `ddot_*` & `route_ddot_features`. |
| `dead tuples` Gold terus naik | Upsert berkala; jalankan `./tools/maintenance.sh` (VACUUM + audit). |
| `nats` container restarts or is unhealthy | Use the `-alpine3.22` tag; the scratch image has no shell or `wget` for the healthcheck. |
| SeaweedFS healthcheck fails | `-ip.bind=0.0.0.0` must be set so `127.0.0.1:9333` responds inside the container. |
| `seaweedfs-bridge` returns `503` | NATS is down or the stream does not exist yet; check `nats-init` logs. |
| Debezium cannot write offsets | The dev service runs as `user: "0"` so the `storage/debezium/*` bind mounts are writable. |
| Need to reset CDC state | Stop the stack, remove `storage/debezium/*`, and drop the replication slots/publications on both silver nodes. |
| Spock subscription is `down` or `initializing` | Check `spock.sub_show_status()`; inspect `docker compose logs spock-wire-silver` and the node logs. Verify `PGEDGE_USER`/`PGEDGE_PASSWORD` match on every node. |
| Spock table is missing or diverged | The table likely lacks a primary key/unique index; add one, then re-run the wiring job or call `spock.repset_add_all_tables`. |
| HAProxy marks a backend `DOWN` | Check `http://localhost:8404/`; verify the node healthcheck (`pg_isready`) and that both databases exist. |
| `db-ready` never completes | HAProxy cannot reach the RW backend; inspect `docker compose logs haproxy` and the Spock node health. |
| Need a clean slate | `docker compose --profile dev down -v` removes the named Spock volumes. Deleting `storage/` resets the bind-mounted Debezium/SeaweedFS state. |
| dbt connects to the wrong port | Use `POSTGRES_*_HOST=haproxy` and `POSTGRES_*_PORT=5433`/`5434`. `POSTGRES_*_READ_PORT` is only for read-only consumers. |
| Trino stays unhealthy | Catalogs fail if the `POSTGRES_*` env vars are missing; check `docker compose logs trino` for `${ENV:...}` resolution errors. |
| Spark worker never registers | It waits for the `spark-master` healthcheck on port `8080`; check the master UI at <http://localhost:8082>. |
| Spark job cannot read `s3a://` | `AWS_ACCESS_KEY_ID`/`AWS_SECRET_ACCESS_KEY` must be set on `spark-worker` and `spark-submit`, and `fs.s3a.endpoint` must point at `seaweedfs:8333`. |
| `postgres-infra` restarts with `initdb: could not change permissions` | `storage/` is on NTFS/exFAT/SMB. Point it at a POSIX path (symlink) and recreate the container. |
| Debezium fails with `No table filters found for filtered publication` | `publication.autocreate.mode=filtered` requires a non-empty `table.include.list` in the connector properties. Verify the silver table is listed, then restart Debezium. |
| `nats-init` logs `cannot ask for confirmation without a terminal` | An older `nats stream add` path; this repo creates streams through the JetStream API instead. |
| Spock subscription stays `down` | Check `SHOW output_plugin_libraries` includes `spock_output` and that `pgedge` can execute functions in schema `spock`; inspect the node log at `$PGDATA/log/postgresql-*.log`. |
| Spark fails with `ClassNotFoundException: ...analyticsaccelerator...` | Rebuild **all three** Spark images (`spark-master`, `spark-worker`, `spark-submit`) after a `Containerfile` change; compose tags them separately. |
| `Bind for 0.0.0.0:5433 failed: port is already allocated` | Another stack owns the port. Override `POSTGRES_*_HOST_PORT` / `*_READ_HOST_PORT` / `HAPROXY_STATS_HOST_PORT` / `MLFLOW_HOST_PORT` in `.env`. |
