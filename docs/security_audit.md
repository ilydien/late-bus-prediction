# Security, RBAC, & Audit Documentation (`F-16`)

Dokumen ini merangkum kontrol keamanan, pemisahan hak akses (**RBAC**), manajemen secret, pembatasan port/jaringan demo, audit akses sensitif, dan **Threat Checklist** pada platform `late-bus-prediction`.

---

## 1. Access Matrix (RBAC `serving-api`)

Autentikasi menggunakan token per peran melalui header `X-API-Key: <token>`, `Authorization: Bearer <token>`, atau query parameter `?api_key=<token>` (khusus SSE browser `EventSource`).

| Role | Token Env Var | Endpoint yang Diizinkan | Endpoint yang Ditolak (`403`) |
|---|---|---|---|
| **Public (Unauthenticated)** | — | `GET /health`, HTML/CSS/JS statis (`/`, `/pipeline`, `/static/*`) | Seluruh `/v1/*` mengembalikan **`401 Unauthorized`** |
| **`viewer`** | `API_VIEWER_KEY` | `GET /v1/auth/me`, seluruh endpoint read-only transit & ML (`/v1/freshness`, `/v1/routes/*`, `/v1/reliability/daily`, `/v1/predictions/latest`, `/v1/model/performance`, `/v1/traffic/*`, `/v1/buses/live`, `/v1/analytics/root-cause`, `/v1/stream/status`, `/v1/stream/events`) | `/v1/ops/*`, `/v1/admin/*` → **`403 Forbidden`** |
| **`operator`** | `API_OPERATOR_KEY` | Semua izin `viewer` + observabilitas & diagnosa (`/v1/ops/overview`, `/v1/ops/logs`) | `/v1/admin/*` → **`403 Forbidden`** |
| **`admin`** | `API_ADMIN_KEY` | Semua izin `operator` + audit & aksi administratif (`GET /v1/admin/audit`, `GET /v1/admin/config-summary`, `POST /v1/admin/test-alert`) | — |

### Pemisahan Akses Store & Infrastruktur
- **PostgreSQL (`serving-api` & `trino`):** Hanya terhubung ke port read-only HAProxy (`5435` Silver RO, `5436` Gold RO); tidak pernah menulis ke DB (`5433`/`5434` RW hanya dipakai `consumer`, `stream-inference`, `dagster`).
- **SeaweedFS S3 (`configs/seaweedfs/s3.json`):** Identitas dipisah per domain/bucket (`wmata-key-id`, `traffic-key-id`, `mlflow-key-id`).

---

## 2. Data Classification

| Klasifikasi | Dataset / Aset | Kebijakan |
|---|---|---|
| **Public** | Arsip historis WMATA 2020, DDOT GeoJSON, GTFS statis, metrik agregat rute Gold | Boleh dibaca role `viewer` melalui `/v1/routes/*`, `/v1/traffic/*` |
| **Internal** | `trip_delay_features`, `model_predictions`, `pipeline_runs`, `data_quality_runs`, metrik VictoriaMetrics, log operasional (`run_id`, stacktrace) | Akses log & telemetry `/v1/ops/*` dibatasi minimal `operator` |
| **Restricted / Secret** | API Keys (`WMATA_API_KEY`, `TOMTOM_API_KEY`, `TELEGRAM_BOT_API_KEY`, `API_*_KEY`), audit log keamanan (`/v1/admin/audit`), kredensial DB | Wajib berada di `.env` (di-ignore Git); audit akses hanya untuk `admin` |

---

## 3. Configuration & Secret Audit

- **`.gitignore`:** Mengabaikan `.env`, `.env*` (kecuali `.env.example`), `gx_quality/gx/` (berisi connection string DB), dan `storage/`.
- **Temuan & Remediasi Audit:** Pada audit repo ditemukan `TOMTOM_API_KEY` aktif sempat tersimpan di `.env.example`. Nilai tersebut telah dihapus dan diganti placeholder kosong (`TOMTOM_API_KEY=`), sedangkan seluruh kunci aktif hanya disimpan di `.env` lokal.
- **CORS:** `serving-api` membatasi origin melalui `CORS_ALLOW_ORIGINS` (default `http://localhost:18000,http://127.0.0.1:18000`), bukan wildcard `*`.
- **Port Binding:** Seluruh port host di `compose.dev.yaml` di-bind ke `${HOST_IP:-127.0.0.1}` (loopback lokal), sedangkan port internal Debezium (`8080`) dan SeaweedFS master (`9333`) tidak dipublikasikan ke host.

---

## 4. Audit Logging (`security_audit`)

Setiap penolakan (`401`, `403`) dan akses ke endpoint sensitif (`/v1/ops/*`, `/v1/admin/*`, `/v1/auth/me`) dicatat dalam dua tempat:
1. **VictoriaLogs (JSON terstruktur):** `job: "security_audit"`, `domain: "infra"`, `layer: "serving"`, mencatat `actor_role`, `required_role`, `method`, `endpoint`, `status_code`, `outcome`, dan `run_id`.
2. **Endpoint `GET /v1/admin/audit` (Admin only):** Menyimpan ring buffer 250 event akses terbaru untuk inspeksi langsung di panel `/pipeline`.

Query VictoriaLogs untuk melihat pelanggaran akses:
```logsql
service:"serving-api" job:"security_audit"
```

---

## 5. Threat Checklist & Mitigasi Lingkungan Demo

| Ancaman / Risiko | Kondisi Demo Saat Ini | Mitigasi / Batasan |
|---|---|---|
| **Socket Docker di-mount (`dagster-user-code`, `vector`)** | Dibutuhkan untuk launch container Spark/ML di Dagster dan baca log Docker di Vector | Mount bersifat `:ro` pada `vector`; seluruh service di-bind ke `127.0.0.1`; tidak boleh diekspos ke internet publik |
| **Traffic internal Docker tanpa TLS (`nats`, `postgres`, `seaweedfs`)** | Berjalan di bridge network terisolasi `wmata-lateness-dev` | Untuk produksi wajib terminasi TLS (Caddy/Nginx reverse proxy) dan TLS client Postgres/NATS |
| **Static dev credentials di `s3.json` / fallback compose** | Memudahkan bootstrap local dev (`--profile dev`) | Wajib rotasi secret via env/Vault sebelum staging/produksi |
| **Brute-force API Key** | Token acak `>= 24` karakter + perbandingan constant-time (`hmac.compare_digest`) + audit log `401` | Di produksi tambahkan rate limiter di API gateway / Caddy |
