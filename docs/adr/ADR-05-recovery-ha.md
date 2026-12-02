# ADR-05: Recovery plan, backup, and tolerated vs non-tolerated failures

## Status
Accepted — `tools/backup.sh`, `tools/restore.sh`, `configs/haproxy/haproxy.cfg`,
`configs/spock/*`, `docs/recovery_runbook.md`.

## Context

TBP F-17 (dan klaim HA pada aturan §1.2) menuntut: state yang harus
dipertahankan, backup & restore teruji, serta uji restart/failure nyata.
Klaim "high availability" hanya sah bila ada kegagalan nyata yang pulih.

## Decision

### 1. Topologi & mode kegagalan yang ditoleransi

| Komponen | Topologi | Ditoleransi (auto-recover) | Tidak ditoleransi |
|---|---|---|---|
| Silver DB | 2 node Spock + HAProxy *pinned failover* | **Mati 1 node** → HAProxy pindah ke node 2, replikasi pulih saat node kembali | Dua node mati bersamaan, korupsi data |
| Gold DB | 2 node Spock + HAProxy | idem | idem |
| `postgres-infra` | single node | restart container, restore dari backup | kehilangan volume tanpa backup |
| NATS | single node, file storage | restart container (stream & consumer state persisten) | kehilangan `./storage/nats` |
| SeaweedFS | single node + filer | restart container | kerusakan disk (perlu backup objek) |
| Spark worker | single worker | consumer retry (`nak`) sampai worker kembali | — |
| `consumer` | single process | restart; dedup state membuat replay aman | — |
| `serving-api` | stateless | restart / redeploy | — |

### 2. State yang dipertahankan & cara backup

| State | Lokasi | Backup |
|---|---|---|
| DB infra (`dagster_db`, `mlflow_db`) | `./storage/postgres-infra` | `pg_dump` per DB (`.sql.gz`) |
| DB Silver (`wmata`, `traffic`) | volume `spock-silver-*-data` | `pg_dump --schema=public` |
| DB Gold (`wmata`) | volume `spock-gold-*-data` | `pg_dump --schema=public` |
| Objek Bronze/Gold-Parquet/MLflow | `./storage/seaweedfs` | download objek + `s3_manifest.json` (ETag) |
| Consumer dedup & watermark | volume `consumer-state` | `docker cp consumer_state.json` |
| Kuota TomTom | volume `dlt-state` | `docker cp tomtom_quota_state.json` |
| Stream/consumer metadata | `./storage/nats` | `/jsz` snapshot |
| Konfigurasi | `configs/`, `compose.dev.yaml` | `tar.gz` |

Integritas: setiap backup menghasilkan `SHA256SUMS` + `manifest.json`
(row count, digest, git commit, jumlah objek S3).

### 3. Prosedur recovery (ringkas)

```text
Incident
  ├─ 1 node DB mati      -> HAProxy failover otomatis, verifikasi /v1/ops/overview + spock.sub_show_status()
  ├─ Pipeline backlog    -> consumer nak/retry, cek jetstream_consumer_num_pending
  ├─ DLQ terisi          -> tools/replay_dlq.py --list / --replay
  ├─ Data hilang/rusak   -> tools/restore.sh <backup> --db-gold|--db-silver|--s3|--all
  └─ Host mati           -> compose up -d, restore volume terakhir, replay Bronze bila perlu
```

RTO target demo: **< 2 menit** untuk failover DB, **< 15 menit** untuk restore
penuh dari backup. RPO: **0** untuk data yang sudah ter-commit di PostgreSQL
(replikasi sinkron ke node kedua untuk baris yang sudah direplikasi); **≤ 5
menit** untuk data in-flight di NATS.

### 4. Bukti uji (drill nyata)

| Drill | Aksi | Hasil |
|---|---|---|
| Restore Gold | `TRUNCATE model_predictions` → restore | 4.519 baris + MD5 `1f5c75c8…` kembali identik |
| Failover Silver | `stop spock-silver-1` | HAProxy menandai node DOWN, RW pindah ke node 2, 590.501 baris tetap terbaca (RPO 0) |
| Recovery | `start spock-silver-1` | `spock.sub_show_status() = replicating`, 4/4 node & replikasi pulih dalam ±23 s |
| Restart komponen lain | container restart berulang | state NATS, SeaweedFS, dedup consumer tetap ada |

Detail timeline: `docs/recovery_runbook.md`.

## Consequences

**Positif**
- Klaim HA terbukti dengan kegagalan nyata (bukan hanya konfigurasi).
- Backup/restore dapat diverifikasi ulang kapan saja (`--verify-only`).
- Replay Bronze + upsert idempoten memungkinkan pemulihan data tanpa duplikat.

**Negatif / batasan**
- Bukan HA untuk NATS/SeaweedFS/`postgres-infra` (single node).
- Failover Spock bergantung pada HAProxy (tanpa keepalived VIP, entry point
  tunggal di host ini).
- Backup bersifat logical dump (bukan WAL archiving/PITR); RPO bergantung
  jadwal backup manual.
- Outbox dari Bronze ke Silver tidak otomatis dipulihkan bila volume NATS
  hilang, tetapi dapat direkonstruksi dari objek Bronze (`tools/backfill_bronze.py`).

## Evidence
- `tools/backup.sh`, `tools/restore.sh`
- `docs/recovery_runbook.md` (timeline + checksum before/after)
- `configs/haproxy/haproxy.cfg` (pinned failover `balance first` + `backup`)
- `configs/spock/wire/run.sh` (bidirectional subscription)
- `/v1/ops/overview` → `replication.nodes`, `silver_failover`, `spock`
