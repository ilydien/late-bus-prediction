# Runbook: Serving API & Dashboard

Operasi `serving-api` (FastAPI + MetroPulse DC): health, restart, SSE, autentikasi
& RBAC, lockout, rotasi API key, dan dampak kegagalan DB. Terkait alert
`ServingApiDown` dan `ServiceDown`.

Referensi kode: `serving/api/main.py`, `serving/api/auth.py`,
`serving/api/static/app.js`, `docs/serving_api.md`, `docs/security_audit.md`.

---

## 1. Cek Cepat

```bash
# Status & health
docker compose -f compose.dev.yaml --profile dev ps | grep serving-api
curl -s http://127.0.0.1:18000/health | jq

# Auth aktif (siapa saya)
curl -s -H "X-API-Key: $API_VIEWER_KEY" http://127.0.0.1:18000/v1/auth/me | jq

# Freshness data yang dibaca API
curl -s -H "X-API-Key: $API_VIEWER_KEY" http://127.0.0.1:18000/v1/freshness | jq

# Telemetri pipeline/SSE (operator)
curl -s -H "X-API-Key: $API_OPERATOR_KEY" http://127.0.0.1:18000/v1/stream/status | jq \
  '{sse_subscribers, freshness, jetstream}'
curl -s -H "X-API-Key: $API_OPERATOR_KEY" http://127.0.0.1:18000/v1/ops/overview | jq '.services_tiered'

# Log
docker compose -f compose.dev.yaml --profile dev logs --tail=100 serving-api
```

Endpoint publik hanya `/health` dan shell HTML/static. Semua `/v1/*` butuh
kredensial (session cookie atau API key).

---

## 2. Diagnosa

| Gejala | Penyebab umum | Cek |
|---|---|---|
| `/health` gagal / container restart | DB target tidak bisa dijangkau, env auth tidak lengkap (fail-closed) | log start: `AUTH_SECRET_KEY`/password < batas minimal |
| Dashboard 401 semua | cookie kedaluwarsa (12 jam/1 jam), `AUTH_SECRET_KEY` berubah, API key kosong | `GET /v1/auth/me`, cek `.env` |
| Login 429 + `Retry-After` | lockout 12 gagal/5 m per IP+akun atau 40/5 m per IP | audit `login_rate_limited` |
| SSE tidak update | `serving-api` tidak konek NATS, proxy memutus koneksi | log `SSE NATS bridge`, `sse_subscribers`, `curl -N /v1/stream/events` |
| Data kosong/stale | DB failover/lambat, pipeline berhenti | `/v1/freshness`, `/v1/ops/overview`, status DB |
| 403 pada endpoint | role kurang (`viewer` → `/v1/ops/*`, `/v1/admin/*`) | `GET /v1/auth/me` → `permissions` |

---

## 3. Tindakan Pemulihan

### 3.1 Restart service

```bash
docker compose -f compose.dev.yaml --profile dev restart serving-api
```

`serving-api` stateless: koneksi DB & NATS dibuka ulang, SSE client reconnect
otomatis. Catatan: revocation `jti` dan counter lockout disimpan in-memory →
semua sesi login perlu login ulang setelah restart.

### 3.2 Reset lockout login

Lockout otomatis kedaluwarsa setelah 5 menit. Untuk segera:

```bash
docker compose -f compose.dev.yaml --profile dev restart serving-api
```

### 3.3 Rotasi API key / ubah akun

Akun & key berasal dari `.env` (bukan database):

```bash
# 1. Edit .env: API_VIEWER_KEY / API_OPERATOR_KEY / API_ADMIN_KEY
#    atau AUTH_ADMIN_PASSWORD / AUTH_USER_PASSWORD (min 12 karakter)
# 2. Terapkan
docker compose -f compose.dev.yaml --profile dev up -d serving-api
# 3. Verifikasi
curl -s -H "X-API-Key: $API_ADMIN_KEY" http://127.0.0.1:18000/v1/admin/config-summary | jq
```

Peran: `viewer` < `operator` < `admin`. Akun sesi hanya `admin` (akun admin) atau
`viewer` (akun analyst); `operator` hanya lewat API key.

### 3.4 Audit akses & keamanan

```bash
curl -s -H "X-API-Key: $API_ADMIN_KEY" \
  "http://127.0.0.1:18000/v1/admin/audit?limit=50" | jq

# Daftar akun (tanpa hash)
curl -s -H "X-API-Key: $API_ADMIN_KEY" \
  http://127.0.0.1:18000/v1/admin/users | jq
```

Log audit juga tersedia di VictoriaLogs dengan `job:security_audit`.

### 3.5 Cek SSE manual

```bash
# Streaming (tekan Ctrl-C untuk berhenti)
curl -N -H "X-API-Key: $API_VIEWER_KEY" \
  "http://127.0.0.1:18000/v1/stream/events?oneshot=true"
```

Bila tidak ada event, cek apakah NATS publish (mis. `realtime.silver.merged` /
`wmata.realtime.inference`) berjalan dan bridge SSE di log API aktif.

### 3.6 Dampak kegagalan DB

- Bila `spock-silver-1`/`spock-gold-1` mati, HAProxy pindah ke node `backup`;
  API tetap jalan (query bisa melambat sesaat). Ikuti
  `docs/recovery_runbook.md` bila failover tidak otomatis.
- Bila `postgres-infra` mati, login sesi tidak terpengaruh (akun dari `.env`),
  tetapi endpoint yang membutuhkan `mlflow_db`/`dagster_db` bisa error.

---

## 4. Verifikasi

```bash
# Endpoint utama 200
for p in /health /v1/freshness /v1/predictions/latest /v1/routes/list; do
  printf "%s -> " "$p"
  curl -s -o /dev/null -w "%{http_code}\n" \
    -H "X-API-Key: $API_VIEWER_KEY" "http://127.0.0.1:18000$p"
done

# RBAC: viewer ditolak di /v1/ops/overview (403), operator diizinkan (200)
curl -s -o /dev/null -w "viewer=%{http_code}\n" \
  -H "X-API-Key: $API_VIEWER_KEY" http://127.0.0.1:18000/v1/ops/overview
curl -s -o /dev/null -w "operator=%{http_code}\n" \
  -H "X-API-Key: $API_OPERATOR_KEY" http://127.0.0.1:18000/v1/ops/overview

# Alert ServingApiDown kembali RESOLVED
curl -s http://127.0.0.1:8880/api/v1/alerts | jq '.data.alerts[] | select(.labels.alertname=="ServingApiDown") | .state'
```

Tes otomatis terkait: `tests/test_serving_api.py` (30 test), termasuk header
keamanan/CSP, RBAC, lockout, dan revocation `jti`.

---

## 5. Batasan yang Diketahui

- Tanpa TLS di host demo (semua port loopback); produksi perlu reverse proxy
  TLS + `AUTH_COOKIE_SECURE=true`.
- Revocation `jti` & counter lockout in-memory (reset saat restart).
- Akun/key hanya via `.env` + restart; tidak ada endpoint manajemen user.
- `X-Forwarded-For` diabaikan kecuali `AUTH_TRUST_PROXY=true`.
- `serving-api` read-only terhadap Gold; tidak ada endpoint menulis model/data.

---

## 6. Referensi

- `serving/api/main.py`, `serving/api/auth.py`, `serving/api/static/app.js`
- `docs/serving_api.md`, `docs/serving_queries.md`, `docs/security_audit.md`
- `docs/runbooks/alerts.md` — Alert C & E
- `tests/test_serving_api.py`
