# Resource Budget per Service (`Section 3.2`)

Resource budget dan batas container didefinisikan langsung di `compose.dev.yaml`
(`mem_limit` dan `cpus`) agar konsumsi tiap layanan terukur dan tidak saling
menyerobot pada satu host Docker lokal.

## Batas eksplisit per layanan

| Service | Kategori | RAM limit | CPU limit | Persistence | Catatan pertumbuhan |
|---|---|---:|---:|---|---|
| `spock-silver-1` / `-2` | DB | 1.0 GB | 1.0 | `spock-silver-*-data` | Tumbuh dengan volume snapshot Silver (≈ 10–15 MB / 10k snapshot) |
| `spock-gold-1` / `-2` | DB | 1.0 GB | 1.0 | `spock-gold-*-data` | Tumbuh dengan `trip_delay_features` + `model_predictions` |
| `postgres-infra` | DB | 512 MB | 0.75 | `./storage/postgres-infra` | Dagster history + MLflow metadata (lambat) |
| `haproxy` | Proxy | 256 MB | 0.5 | — | Statis |
| `seaweedfs` | Object store | 1.5 GB | 1.0 | `./storage/seaweedfs` | **Paling cepat tumbuh** (≈ 1 GB / hari arsip 2020 + flow TomTom) |
| `seaweedfs-bridge` | Streaming | 256 MB | 0.5 | — | Statis |
| `nats` | Broker | 512 MB | 0.75 | `./storage/nats` | Stream retention 2–5 GB sebagai batas atas |
| `nats-nui` | Observability UI | 256 MB | 0.25 | `./storage/nui` | Kecil (Badger UI state) |
| `debezium-wmata` / `-traffic` | CDC | 512 MB | 0.5 | `./storage/debezium/*` | Offset + WAL buffer |
| `dagster-user-code` | Orchestration | 1.0 GB | 1.0 | — | Naik saat materialisasi asset |
| `dagster-webserver` / `dagster-daemon` | Orchestration | 512 MB | 0.5 | — | Statis |
| `mlflow` | MLOps | 2.5 GB | 1.0 | artifacts di SeaweedFS | Naik per eksperimen/model |
| `wmata-poller` / `tomtom-poller` | Ingestion | 256 MB | 0.25 | `dlt-state` | Statis |
| `consumer` | Streaming | 1.5 GB | 1.5 | `consumer-state` | Naik selama merge batch besar |
| `spark-master` | Compute | 768 MB | 0.75 | — | Statis |
| `spark-worker` | Compute | 2.5 GB | 2.0 | — | Naik selama job Silver/Gold |
| `stream-inference` | ML | 1.0 GB | 1.0 | — | Naik saat bootstrap/predict |
| `serving-api` | Serving | 512 MB | 0.75 | — | Naik dengan jumlah subscriber SSE |
| `trino` | Query | 1.0 GB | 1.0 | — | Naik saat query federasi besar |
| `victoriametrics` | Observability | 1.0 GB | 1.0 | `./storage/victoriametrics` | Retensi 3 bulan (`VM_RETENTION`) |
| `victorialogs` | Observability | 512 MB | 0.75 | `./storage/victorialogs` | Retensi 3 bulan (`VL_RETENTION`) |
| `vector` | Observability | 384 MB | 0.5 | — | Naik dengan volume log container |
| `monitor` / `vmalert` | Observability | 256 MB | 0.5 | — | Statis |
| `cadvisor` | Observability | 768 MB | 0.75 | — | Statis |
| `nats-exporter` | Exporter | 128 MB | 0.2 | — | Statis |
| `postgres-exporter-*` | Exporter | 128 MB | 0.2 | — | Statis |

## Total budget & headroom

| Grup | Total RAM limit |
|---|---:|
| Database & proxy | 4.8 GB |
| Storage & messaging | 2.3 GB |
| Pipeline & compute | 8.5 GB |
| Observability | 4.2 GB |
| Orchestration & MLOps | 5.0 GB |
| **Total (worst case)** | **≈ 24.8 GB** |

Host uji: 31.1 GB RAM / 28 logical cores. Pemakaian aktual saat idle
(terukur dari `GET /v1/ops/overview` → `resources.total_memory_mb`) ≈
**6.5–9 GB**, sehingga tetap ada headroom ±60% untuk batch Spark dan retrain.

## Estimasi pertumbuhan data

| Aset | Laju | Batas / kebijakan |
|---|---|---|
| Bronze `bronze_2020` | sudah ±1 GB (49 file) | tetap, tidak bertambah |
| Bronze `bronze_2026` | ±15 KB / 60 s per snapshot (≈ 20 MB/hari) | retensi manual di SeaweedFS |
| Silver `bus_trip_snapshot` | ±300–400 baris / 60 s | rolling, dipangkas bila perlu |
| Gold `trip_delay_features` / `model_predictions` | ±1.000 baris / siklus inference | rolling |
| VictoriaMetrics / VictoriaLogs | ±100–300 MB/bulan | retensi 3 bulan |
| MLflow artifacts | ±5–50 MB per model version | retensi 7 snapshot Parquet + registry |

## Catatan trade-off

- `mem_limit` dipasang agar satu container (biasanya `spark-worker` atau
  `mlflow`) tidak menghabiskan RAM host; batas ini **bukan** tuning performa.
- `spark-worker` diberi limit terbesar karena menjalankan JVM driver + executor
  transformations.
- Bila host lebih kecil (profil Compact 16 GB), turunkan `spark-worker` ke
  1.5 GB dan jalankan `CONSUMER_SPARK_MODE=submit` agar JVM tidak menetap.
