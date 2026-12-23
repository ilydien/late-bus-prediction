# Indeks Runbook Operasional

Daftar runbook berdasarkan situasi. Semua perintah memakai `compose.dev.yaml`
profile `dev` dan dijalankan dari root repo.

| Situasi | Runbook | Dokumen pendukung |
|---|---|---|
| Alert `PipelineJobFailed`, `StreamConsumerLagHigh`, `StreamFreshnessStale`, `ServiceDown`, `HostResourceHigh`, `VictoriaMetricsDiskLow`, `SpockReplicationDown`, `HAProxyBackendDown`, `DlqMessagesPresent`, `ServingApiDown` | [alerts.md](alerts.md) | `configs/vmalert/alerts.yml` |
| Lag NATS, consumer crash, DLQ, replay/backfill bronze, reset dedup/watermark | [streaming.md](streaming.md) | `docs/silver-consumer.md`, `docs/adr/ADR-01-broker.md` |
| `stream-inference` mati, prediksi tidak masuk, registry MLflow, retrain/promosi, rollback `@champion` | [ml_inference.md](ml_inference.md) | `docs/retraining.md`, `docs/adr/ADR-04-ml-inference.md` |
| Quality gate gagal, quarantine, GX, VACUUM tabel | [data_quality.md](data_quality.md) | `docs/data_quality.md`, `docs/great_expectations.md` |
| `serving-api` down, login/lockout, rotasi API key, SSE, RBAC | [serving_api.md](serving_api.md) | `docs/serving_api.md`, `docs/security_audit.md` |
| Poller mati, kuota TomTom, ingest dlt gagal per hari, bridge SeaweedFS | [ingest_pollers.md](ingest_pollers.md) | `docs/batch_runbook.md` |
| Ingest/transform batch manual, backfill Gold, batch inference, parquet, lineage, schedule | [../batch_runbook.md](../batch_runbook.md) | `docs/batch_ingestion_transform.md` |
| Backup, restore ber-checksum, failover Spock/HAProxy | [../recovery_runbook.md](../recovery_runbook.md) | `docs/adr/ADR-05-recovery-ha.md` |

## Peta Alert → Runbook

| Alert | Kategori | Mulai dari |
|---|---|---|
| `PipelineJobFailed` | job gagal | [alerts.md](alerts.md) → job terkait (`batch_runbook.md` / `data_quality.md` / `ml_inference.md`) |
| `StreamConsumerLagHigh` | lag | [alerts.md](alerts.md), [streaming.md](streaming.md) |
| `StreamFreshnessStale` | freshness | [streaming.md](streaming.md), [ingest_pollers.md](ingest_pollers.md) |
| `ServiceDown` | service mati | [alerts.md](alerts.md), runbook service terkait |
| `HostResourceHigh` / `VictoriaMetricsDiskLow` | resource | [alerts.md](alerts.md), `docs/resource_budget.md` |
| `SpockReplicationDown` / `HAProxyBackendDown` | DB HA | [alerts.md](alerts.md), [../recovery_runbook.md](../recovery_runbook.md) |
| `DlqMessagesPresent` | DLQ | [alerts.md](alerts.md), [streaming.md](streaming.md) |
| `ServingApiDown` | serving | [alerts.md](alerts.md), [serving_api.md](serving_api.md) |

## Prinsip Umum

1. **Cek dulu, jangan langsung restart** — simpan log dan `run_id` bila ada.
2. **Idempoten**: sebagian besar tindakan (restart consumer, replay DLQ, rerun
   asset, backfill) aman diulang karena dedup + upsert `ON CONFLICT`.
3. **Backup state sebelum reset** (`consumer_state.json`, `dlt_2020_done.json`).
4. **Verifikasi setelah tindakan** — cek metrik/alert kembali normal dan data
   baru masuk.
5. **Catat** insiden & `run_id` di `pipeline_runs` / VictoriaLogs untuk audit.
