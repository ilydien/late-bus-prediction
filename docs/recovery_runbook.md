# Recovery, Backup, Restore & HA Failover Runbook (`F-17`)

Dokumen ini mendefinisikan aset/state kritis yang harus dipertahankan, prosedur backup & restore terverifikasi checksum (`tools/backup.sh`, `tools/restore.sh`), serta hasil uji nyata **HA Failover & Recovery** pada cluster PostgreSQL + Spock & HAProxy.

---

## 1. Inventaris State Kritis yang Dipertahankan

| Komponen | Lokasi / Volume | Isi State | Cara Backup |
|---|---|---|---|
| **PostgreSQL Infra** | `./storage/postgres-infra` | Metadata `dagster_db` & `mlflow_db` (model registry `@champion`) | `pg_dump -d dagster_db`, `pg_dump -d mlflow_db` |
| **PostgreSQL Silver** | `spock-silver-1-data`, `spock-silver-2-data` | `wmata.bus_trip_snapshot`, `route_stats`, `traffic.tomtom_*`, `ddot_*` | `pg_dump --schema=public` (`wmata` & `traffic`) |
| **PostgreSQL Gold** | `spock-gold-1-data`, `spock-gold-2-data` | `trip_delay_features`, `model_predictions`, `pipeline_runs`, `data_quality_runs` | `pg_dump --schema=public` (`wmata`) |
| **SeaweedFS S3** | `./storage/seaweedfs` | Bucket `mlflow`, `traffic`, `wmata` (`bronze_2026/`, `gold_parquet/`, `bronze_2020/`) | S3 object download + `s3_manifest.json` (ETag) |
| **Streaming & Poller State** | `consumer-state`, `dlt-state`, `./storage/nats` | `consumer_state.json` (dedup & watermarks), `tomtom_quota_state.json`, `nats_jsz.json` | `docker cp` + `/jsz` metadata |
| **Konfigurasi** | `configs/`, `compose.dev.yaml`, `.env.example` | Setup cluster, Debezium, Vector, vmalert, HAProxy | `tar.gz` arsip konfigurasi |

---

## 2. Perintah Backup & Restore

### Backup (Default: DB + Config + State + Critical S3)
```bash
./tools/backup.sh
# Atau tentukan direktori & sertakan arsip besar bronze_2020:
./tools/backup.sh /tmp/opencode/wmata-backups/manual --full-s3
```
Output menghasilkan folder berisi `db/`, `s3/`, `state/`, `config/`, `SHA256SUMS`, dan `manifest.json`.

### Verifikasi Checksum & Restore
```bash
# Verifikasi integritas checksum tanpa mengubah sistem
./tools/restore.sh /tmp/opencode/wmata-backups/<timestamp> --verify-only

# Restore selektif atau penuh
./tools/restore.sh /tmp/opencode/wmata-backups/<timestamp> --db-gold
./tools/restore.sh /tmp/opencode/wmata-backups/<timestamp> --db-silver
./tools/restore.sh /tmp/opencode/wmata-backups/<timestamp> --s3
./tools/restore.sh /tmp/opencode/wmata-backups/<timestamp> --all
```

---

## 3. Bukti Uji Drill 1 — Backup & Restore Gold (`2026-12-02`)

1. **Take Backup:** `./tools/backup.sh /tmp/opencode/wmata-backups/drill_step3` (`git_commit: 0760bb08ffc91323ab21d73439d09f5097636b66`, `11` file backup tervalidasi `SHA256SUMS`).
2. **State Sebelum Simulasi Gangguan (`BEFORE`):**
   - `gold_model_predictions`: **`4.519`** baris
   - `gold_trip_delay_features`: **`4.519`** baris
   - `gold_predictions_digest` (MD5 agregat terurut): **`1f5c75c805b3197f3b91301b386074ea`**
   - `s3_buckets`: `wmata` (`80` objek / `1.018 GB`), `traffic` (`8` objek), `mlflow` (`7` objek)
3. **Simulasi Kehilangan Data:** `TRUNCATE public.model_predictions;` → terverifikasi `after_truncate = 0` baris.
4. **Restore & Verifikasi (`./tools/restore.sh ... --db-gold`):**
   - `SHA256SUMS` valid (`Checksums verified OK`).
   - `AFTER`: `gold_model_predictions = 4.519` baris, `gold_predictions_digest = 1f5c75c805b3197f3b91301b386074ea` (**cocok 100% before-after**).
   - Verifikasi replikasi ke node 2 (`spock-gold-2`): seluruh baris otomatis tereplikasi oleh Spock (`gold2_preds = 4818` setelah unpause `stream-inference`).

---

## 4. Bukti Uji Drill 2 — Real HA Failover & Recovery (`spock-silver-1` → `spock-silver-2`)

**Skenario:** Mematikan node Primary RW Silver (`spock-silver-1`) di tengah operasional untuk membuktikan failover HAProxy Mode A dan pemulihan replikasi Spock (`2026-12-02`).

| Waktu (UTC) | Tahap | Observasi Aktual |
|---|---|---|
| `04:07:40Z` | **T0 — Fault Injection** | `docker compose -f compose.dev.yaml --profile dev stop spock-silver-1` |
| `04:08:03Z` | **T1 — Failover Aktif (+23s)** | HAProxy Stats (`:8404`) menandai `spock-silver-1` **`DOWN * L4TOUT` (6 Failed Health Checks)** dan memindahkan trafik ke `spock-silver-2` (**`UP`**, 6 active connections). Query SQL dari `consumer` ke `haproxy:5433` langsung ter-route ke **`172.18.0.7` (`spock-silver-2`)** dengan seluruh **`590.501` baris** `bus_trip_snapshot` utuh (RPO = 0). |
| `04:08:03Z` | **T2 — Recovery Node 1** | `docker compose -f compose.dev.yaml --profile dev start spock-silver-1` |
| `04:08:26Z` | **T3 — Replikasi & Pipeline Pulih (+23s)** | `spock.sub_show_status()` pada `spock-silver-1` kembali **`replicating`** (`sub_silver1_silver2_wmata`), `GET /v1/ops/overview` melaporkan `4/4 Spock nodes UP` dan `4/4 Replicating`. Selama transisi 6 detik sebelum failover selesai, `vmalert` sempat mendeteksi `HAProxyBackendDown (pending)` dan `PipelineJobFailed (firing)` pada `silver_consumer` (yang otomatis melakukan retry lewat NATS NACK tanpa kehilangan data). |
