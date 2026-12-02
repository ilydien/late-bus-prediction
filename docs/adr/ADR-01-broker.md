# ADR-01: Message broker, delivery semantics, ack, and stream topology

## Status
Accepted — implemented in `compose.dev.yaml`, `seaweedfs/bridge/app.py`,
`consumer/bronze_consumer.py`, `nats-init`.

## Context

TBP F-04/F-05 membutuhkan broker dengan event-time, dedup, lag terlihat, dan
replay. Kandidat yang dipertimbangkan:

| Opsi | Kelebihan | Kekurangan untuk lab lokal |
|---|---|---|
| **NATS JetStream** | Satu binary ±20 MB, file storage, pull consumer, dedup window, subject wildcard, UI ringan | Bukan ekosistem Kafka; tooling analitik lebih sedikit |
| Kafka / Redpanda | Ekosistem luas, partitioning mapan | JVM/Redpanda butuh RAM 1–2 GB ekstra di host 16–31 GB; Zookeeper/KRaft menambah komponen |
| RabbitMQ | Routing fleksibel | Bukan log append-only, replay terbatas |
| Redis Streams | Sangat ringan | Persistensi/dedup terbatas, bukan broker durable penuh |

## Decision

**NATS JetStream** dengan tiga stream domain + satu stream DLQ + satu stream
event turunan:

| Stream | Subject | Retensi | max_bytes |
|---|---|---|---|
| `wmata-bronze` | `wmata.realtime.bronze_data[.>]` | 3 hari | 2 GB |
| `traffic-bronze` | `traffic.realtime.bronze_data[.>]` | 3 hari | 2 GB |
| `wmata-silver` | `wmata.realtime.silver_data[.>]` | 7 hari | 5 GB |
| `traffic-silver` | `traffic.realtime.silver_data[.>]` | 7 hari | 5 GB |
| `wmata-inference` | `wmata.realtime.inference[.>]` | 7 hari | 1 GB |
| `wmata-dlq` | `wmata.dlq.>`, `traffic.dlq.>` | 7 hari | 1 GB |
| `realtime-events` | `realtime.silver.merged`, `realtime.tombstone.>` | 7 hari | 512 MB |

### Ack & delivery semantics
- **Durable pull subscription** (`js.pull_subscribe(subject, durable=...)`) dengan
  durable name `silver-wmata` dan `silver-traffic`, sehingga consumer restart
  melanjutkan dari posisi terakhir (at-least-once).
- **Ack hanya setelah Spark + merge sukses** (`safe_ack` dipanggil setelah
  `run_batch_persistent` dan `merge_all` berhasil).
- **Nak dengan backoff** (`safe_nak(delay=ERROR_BACKOFF)`) untuk kegagalan
  sementara (S3/DB tidak tersedia).
- **Poison pill**: setelah `CONSUMER_MAX_DELIVER=3`, pesan dipindahkan ke
  `wmata-dlq` lalu di-ack agar tidak memblokir antrean.
- **Idempotensi**: dedup key `bucket|key|etag` + `Nats-Msg-Id` (SHA-256 payload
  di bridge, `event_id` deterministik di backfill) memakai `duplicate_window`
  2 menit, dilapisi dedup state 72 jam di consumer (`CONSUMER_DEDUP_TTL_HOURS`).

### Partisi / konkurensi
JetStream di sini **single-partition per subject** (tidak ada partitioning
eksplisit seperti Kafka). Paralelisme didapat dari:
- satu consumer per domain (`wmata`, `traffic`) berjalan bersamaan;
- Spark memproses file-file dalam satu batch secara paralel
  (`spark.sql.shuffle.partitions=8`);
- `CONSUMER_BATCH_SIZE=200` mengatur jumlah event per mikro-batch.

## Consequences

**Positif**
- Tanpa JVM tambahan; RAM broker hanya ~100–200 MB (limit 512 MB).
- Replay/migration murah: `tools/replay_dlq.py`, `tools/backfill_bronze.py`.
- Lag & backlog langsung terbaca dari `/jsz` → ditampilkan di `/pipeline`.

**Negatif / batasan**
- Tidak ada ordering lintas-subject; ordering hanya dalam satu subject.
- Belum ada partitioning → throughput dibatasi satu consumer; cukup untuk
  ±300–600 event/60 detik (beban nyata platform ini).
- `duplicate_window` 2 menit berarti dedup jangka panjang bergantung pada state
  consumer (bukan broker).
- Tanpa auth/TLS (lihat `docs/security_audit.md`).

## Evidence
- `compose.dev.yaml` (`nats`, `nats-init` — stream definition + retensi)
- `consumer/bronze_consumer.py` (ack/nak/DLQ/watermark/dedup)
- `seaweedfs/bridge/app.py` (`Nats-Msg-Id` = SHA-256 payload)
- Drill DLQ: `docs/f05_f08_f12_evidence.md` (malformed + late → `wmata-dlq`)
- Metrik: `jetstream_consumer_num_pending`, `jetstream_stream_total_messages`
