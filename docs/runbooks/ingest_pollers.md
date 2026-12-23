# Runbook: Ingest & Pollers (dlt, WMATA, TomTom)

Operasi jalur ingest: `dlt` (arsip WMATA 2020), `wmata-poller`, `tomtom-poller`,
dan `seaweedfs-bridge`. Terkait alert `StreamFreshnessStale`, `ServiceDown`,
`PipelineJobFailed`, dan `HostResourceHigh`.

Referensi kode: `dlt/ingest_wmata_2020.py`, `dlt/poll_wmata_live.py`,
`dlt/poll_tomtom_traffic.py`, `dlt/ingest_ddot.py`, `compose.dev.yaml`,
`docs/batch_runbook.md`, `docs/batch_contract.md`.

---

## 1. Cek Cepat

```bash
# Status container ingest
docker compose -f compose.dev.yaml --profile dev ps | grep -E "dlt|poller|bridge"

# Heartbeat poller (< 1800 s = sehat)
docker exec wmata-lateness-wmata-poller-1 \
  python3 -c "import os,time; p='/work/wmata_poller_heartbeat'; print(open(p).read() if os.path.exists(p) else 'missing', time.time()-os.path.getmtime(p) if os.path.exists(p) else '')"
docker exec wmata-lateness-tomtom-poller-1 \
  python3 -c "import os,time; p='/work/tomtom_poller_heartbeat'; print(open(p).read() if os.path.exists(p) else 'missing', time.time()-os.path.getmtime(p) if os.path.exists(p) else '')"

# State ingest dlt 2020 & kuota TomTom
docker run --rm -v wmata-lateness_dlt-state:/work alpine \
  sh -c 'cat /work/dlt_2020_done.json 2>/dev/null | head -c 600; echo; cat /work/tomtom_quota_state.json 2>/dev/null'

# Log poller / dlt
docker compose -f compose.dev.yaml --profile dev logs --tail=100 wmata-poller
docker compose -f compose.dev.yaml --profile dev logs --tail=100 tomtom-poller
docker compose -f compose.dev.yaml --profile dev logs --tail=100 dlt

# Objek bronze terbaru
docker compose -f compose.dev.yaml --profile dev exec -T consumer python3 -c "
import boto3, os
from botocore.config import Config
s3=boto3.client('s3',endpoint_url=os.environ.get('SEAWEEDFS_S3_ENDPOINT','http://seaweedfs:8333'),
  aws_access_key_id=os.environ['SEAWEEDFS_ACCESS_KEY'],aws_secret_access_key=os.environ['SEAWEEDFS_SECRET_KEY'],
  region_name='us-east-1',config=Config(s3={'addressing_style':'path'}))
for b,p in [('wmata','bronze_2026/'),('wmata','bronze_2020/'),('traffic','tomtom/')]:
  r=s3.list_objects_v2(Bucket=b,Prefix=p)
  ks=sorted([o['Key'] for o in r.get('Contents',[])],reverse=True)[:3]
  print(b,p,ks)
"
```

---

## 2. Diagnosa

| Gejala | Penyebab umum | Cek |
|---|---|---|
| `wmata-poller` heartbeat basi | `WMATA_API_KEY` kosong/expired, API error, container restart loop | log poller, env `.env` |
| `tomtom-poller` heartbeat basi | kuota harian habis (`TOMTOM_MAX_DAILY_REQUESTS=2450`), key salah, mode tidak cocok | `tomtom_quota_state.json`, `requests_used_today`, log `quota_throttled` |
| TomTom MOVE kosong | `TOMTOM_MOVE_API_KEY` tidak diset atau `TOMTOM_API_MODE` salah | `.env` `TOMTOM_API_MODE` (`auto|realtime|move_trafficstats|both`) |
| Objek bronze tidak bertambah | poller mati / tidak ada jadwal, bucket penuh | heartbeat, disk host (`HostResourceHigh`) |
| Event tidak masuk NATS meski objek ada | `seaweedfs-bridge` mati / webhook tidak jalan | log bridge, `tools/backfill_bronze.py --dry-run` |
| dlt `ERROR <day>` | sumber tar.gz gagal diunduh, disk penuh | log `dlt`, `/work/dlt_2020_done.json` |

---

## 3. Tindakan Pemulihan

### 3.1 Restart poller

```bash
docker compose -f compose.dev.yaml --profile dev restart wmata-poller
docker compose -f compose.dev.yaml --profile dev restart tomtom-poller
```

### 3.2 Kuota TomTom habis

Kuota harian direset otomatis pada pergantian hari (state per tanggal). Untuk
memeriksa:

```bash
docker run --rm -v wmata-lateness_dlt-state:/work alpine \
  cat /work/tomtom_quota_state.json
```

Jangan mengubah state manual kecuali untuk drill; tunggu reset atau naikkan
`TOMTOM_MAX_DAILY_REQUESTS` bila kuota akun mencukupi. Bila mode `both` dan
salah satu key habis, hasil mode lain tetap ditulis (`compose.dev.yaml`).

### 3.3 Ganti mode TomTom

```bash
# .env
TOMTOM_API_MODE=auto        # atau realtime | move_trafficstats | both
TOMTOM_API_KEY=...
TOMTOM_MOVE_API_KEY=...

docker compose -f compose.dev.yaml --profile dev up -d tomtom-poller
```

### 3.4 Rerun ingest dlt (WMATA 2020)

- Hari berstatus `ok` di-skip otomatis; hari `error` dicoba ulang.
- Manual:

```bash
docker compose -f compose.dev.yaml --profile dev run --rm dlt
# atau via Dagster
docker exec -e DAGSTER_HOME=/tmp/dagster_home \
  wmata-lateness-dagster-user-code-1 \
  sh -c 'mkdir -p /tmp/dagster_home && dagster asset materialize \
    -f /opt/dagster/app/definitions.py --select bronze_ingest'
```

Rentang tanggal diatur `DLT_START_DATE`/`DLT_END_DATE` (`compose.dev.yaml`)
atau `START_DATE`/`END_DATE` untuk service `dlt`.

### 3.5 Objek sudah ada tapi event belum terpublish

```bash
# Dry-run lalu publish
docker run --rm --network wmata-lateness_wmata-lateness-dev \
  --env-file .env -v "$PWD/tools:/app/tools:ro" \
  wmata-lateness-consumer python3 /app/tools/backfill_bronze.py --dry-run --limit 10
docker run --rm --network wmata-lateness_wmata-lateness-dev \
  --env-file .env -v "$PWD/tools:/app/tools:ro" \
  wmata-lateness-consumer python3 /app/tools/backfill_bronze.py \
  --since <ISO> --until <ISO> --limit 10
```

Event memakai `event_id` deterministik sehingga aman diulang.

### 3.6 Bridge SeaweedFS bermasalah

```bash
docker compose -f compose.dev.yaml --profile dev restart seaweedfs-bridge
docker compose -f compose.dev.yaml --profile dev logs --tail=100 seaweedfs-bridge
```

Setelah bridge hidup, objek yang terlewat bisa di-replay dengan
`tools/backfill_bronze.py`.

---

## 4. Verifikasi

```bash
# Heartbeat kembali segar
docker compose -f compose.dev.yaml --profile dev ps | grep -E "poller|dlt|bridge"

# Objek baru muncul di bronze (lihat perintah Cek Cepat)

# Event mengalir ke NATS & Silver
curl -s http://127.0.0.1:8222/jsz?streams=true | jq '[.stream_detail[] | {name, messages}]'
docker compose -f compose.dev.yaml --profile dev exec -T spock-silver-1 \
  psql -U postgres -d wmata -At \
  -c "SELECT max(snapshot_ts) FROM public.bus_trip_snapshot;"

# Alert freshness RESOLVED
curl -s http://127.0.0.1:8880/api/v1/alerts | jq '.data.alerts[] | select(.labels.alertname=="StreamFreshnessStale") | .state'
```

---

## 5. Batasan yang Diketahui

- `dlt/ingest_wmata_2020.py` menangkap error per hari dan tetap exit 0
  (`ALL DONE`); status sebenarnya di `/work/dlt_2020_done.json`, bukan di exit code.
- Objek parsial dengan `service_date` valid bisa dianggap selesai oleh
  `_existing_bronze_dates()` dan di-skip pada run berikutnya.
- `wmata-poller` hanya mem-poll `WMATA_API_KEY` yang diset; tanpa key ia menulis
  heartbeat `waiting_for_api_key` (bukan error fatal).
- TomTom poller membatasi request harian untuk melindungi kuota; data bisa
  tertunda bila kuota habis.
- Tidak ada TLS/auth untuk NATS/SeaweedFS di host demo.

---

## 6. Referensi

- `dlt/ingest_wmata_2020.py`, `dlt/poll_wmata_live.py`,
  `dlt/poll_tomtom_traffic.py`, `dlt/ingest_ddot.py`
- `seaweedfs/bridge/app.py`
- `tools/backfill_bronze.py`, `docs/batch_runbook.md`, `docs/batch_contract.md`
- `docs/runbooks/alerts.md` — Alert B & C
