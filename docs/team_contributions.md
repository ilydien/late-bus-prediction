# Team Contributions (F-20)

> **Perlu diisi tim:** ganti placeholder di bawah dengan nama anggota sebenarnya
> dan tambahkan bukti commit (`git log --author`) sebelum pengumpulan.

## Format yang diminta TBP

Setiap anggota harus bisa menjelaskan komponen yang dikerjakan. Isi tabel ini
dengan nama asli lalu sesuaikan bobotnya.

| # | Peran | Nama | Komponen utama | Bukti |
|---|---|---|---|---|
| 1 | Data ingestion & batch | _diisi_ | `dlt/` (arsip 2020 + poller live WMATA/TomTom), `spark/jobs/bronze_to_silver.py` | commit + log poller |
| 2 | Streaming & broker | _diisi_ | `configs/nats`, `seaweedfs/bridge/app.py`, `consumer/bronze_consumer.py`, `tools/replay_dlq.py` | drill DLQ, `docs/adr/ADR-01-broker.md` |
| 3 | Batch ML & governance | _diisi_ | `spark/jobs/build_gold.py`, `ml/*`, `quality/*`, `gold/ddl/*`, `dagster/` | `docs/f11_report.md`, `docs/data_quality.md` |
| 4 | Serving, dashboard, monitoring, security | _diisi_ | `serving/api/`, `monitor/`, `configs/vmalert`, `configs/vector`, `docs/adr/*`, `tools/backup.sh`, `tools/benchmark.py` | `/pipeline` demo, `docs/security_audit.md`, `docs/benchmark.md` |

## Cara mengisi bukti commit

```bash
git log --author="<nama>" --oneline --stat | head -n 40
git shortlog -sn --all
```

## Pembagian yang sudah terverifikasi di repo (untuk referensi)

| Area | Artefak yang dihasilkan |
|---|---|
| Infrastruktur & HA | `compose.dev.yaml`, `configs/spock/`, `configs/haproxy/`, `docs/resource_budget.md` |
| Ingestion | `dlt/ingest_wmata_2020.py`, `dlt/poll_wmata_live.py`, `dlt/poll_tomtom_traffic.py` |
| Streaming | `seaweedfs/bridge/app.py`, `consumer/bronze_consumer.py`, `consumer/merge_silver.py` |
| Transformasi | `spark/jobs/*`, `silver/ddl/*`, `gold/ddl/*`, `gold/finalize_gold.py` |
| ML | `ml/train_trip_delay.py`, `ml/promote_model.py`, `ml/stream_inference.py`, `ml/batch_inference.py` |
| Quality & governance | `quality/checks.py`, `quality/gx_gate.py`, `quality/quarantine.py`, `governance/run_log.py` |
| Serving & UI | `serving/api/main.py`, `serving/api/static/*` (MetroPulse DC) |
| Observability | `monitor/health_monitor.py`, `configs/vector/`, `configs/vmalert/`, `shared/logging.py`, `shared/metrics.py` |
| Security | RBAC di `serving/api/main.py`, `docs/security_audit.md` |
| Operasi | `tools/backup.sh`, `tools/restore.sh`, `tools/benchmark.py`, `docs/recovery_runbook.md`, `docs/benchmark.md` |
| Dokumentasi | `docs/adr/*`, `docs/evidence_matrix.md`, `docs/demo_script.md`, `README.md` |
