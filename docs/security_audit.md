# Security, RBAC, & Audit Documentation (`F-16`)

Dokumen ini merangkum kontrol keamanan, pemisahan hak akses (**RBAC**), manajemen
secret, pembatasan port/jaringan demo, audit akses sensitif, dan **Threat
Checklist** pada platform `late-bus-prediction`.

---

## 1. Model Autentikasi

`serving-api` menerima **dua jenis kredensial** dan memetakan keduanya ke satu
tangga peran yang sama di `main.require_role()`:

```text
viewer  <  operator  <  admin
```

### 1.1 Session login (email + password)

Dipakai oleh dashboard MetroPulse DC.

| Kontrol | Implementasi |
|---|---|
| Hashing | PBKDF2-HMAC-SHA256, 200.000 iterasi, salt acak 16 byte per akun |
| Verifikasi | `hmac.compare_digest` (constant-time); identifier tak dikenal tetap menjalankan hash dummy agar timing tidak membocorkan email |
| Token | JWT HS256 (`sub`, `username`, `email`, `role`, `iat`, `exp`) |
| Cookie | `metropulse_session`, **HttpOnly**, **SameSite=lax**, `Secure` bila `AUTH_COOKIE_SECURE=true`, `Max-Age` 12 jam (1 jam tanpa "remember") |
| Logout | `POST /v1/auth/logout` menghapus cookie (`Max-Age=0`) |
| Brute force | **12 gagal / 5 menit per (IP + identifier)** dan **40 gagal / 5 menit per IP** → `429` + `Retry-After: 300` |
| IP asal | `X-Forwarded-For` hanya dipercaya bila `AUTH_TRUST_PROXY=true`; default memakai alamat socket |
| Fail-closed | `AUTH_SECRET_KEY` wajib ≥ 32 karakter, password admin/analyst wajib ≥ 12 karakter; tanpa itu proses **menolak start** |
| Kebocoran | `to_public_dict()` tidak pernah memuat `password_hash`; `/v1/admin/users` hanya mengembalikan identitas, role, `rbac_role`, `can_ops`, dan daftar permission |

Akun sesi hanya memetakan ke **`admin`** (akun admin) atau **`viewer`** (akun
analyst). Tier **`operator`** diberikan lewat API key saja.

### 1.2 API key (otomasi, SSE, skrip)

Header `X-API-Key: <token>`, `Authorization: Bearer <token>`, atau
`?api_key=<token>` (khusus `EventSource` SSE). Token dibandingkan constant-time
dan tidak pernah ditulis ke log.

---

## 2. Access Matrix

| Aktor | Kredensial | Endpoint yang Diizinkan | Ditolak (`403`) |
|---|---|---|---|
| **Public** | — | `GET /health`, shell HTML (`/`, `/login`, `/pipeline`, `/static/*`) | seluruh `/v1/*` → **`401`** |
| **`viewer`** | session analyst **atau** `API_VIEWER_KEY` | `/v1/auth/me`, read-only transit/traffic/ML/coverage/SSE, `POST /v1/predictions/validate` | `/v1/ops/*`, `/v1/admin/*` |
| **`operator`** | `API_OPERATOR_KEY` (API key saja) | semua `viewer` + `/v1/ops/overview`, `/v1/ops/logs`, `pipeline_runs` di `/v1/stream/status` | `/v1/admin/*` |
| **`admin`** | session admin **atau** `API_ADMIN_KEY` | semua `operator` + `/v1/admin/{users,audit,config-summary,dlq,export/predictions}`, `POST /v1/admin/test-alert` | — |

Pemisahan akses store & infrastruktur:

- **PostgreSQL (`serving-api` & `trino`)**: hanya port read-only HAProxy (`5435`
  Silver RO, `5436` Gold RO); port RW (`5433`/`5434`) hanya untuk `consumer`,
  `stream-inference`, dan `dagster`.
- **SeaweedFS S3** (`configs/seaweedfs/s3.json`): identitas terpisah per
  domain/bucket (`wmata`, `traffic`, `mlflow`).

---

## 3. Data Classification

| Klasifikasi | Dataset / Aset | Kebijakan |
|---|---|---|
| **Public** | Arsip WMATA 2020, DDOT GeoJSON, GTFS statis, agregat rute Gold | boleh dibaca `viewer` |
| **Internal** | `trip_delay_features`, `model_predictions`, `pipeline_runs`, `data_quality_runs`, metrik VictoriaMetrics, log operasional | log/telemetry `/v1/ops/*` minimal `operator` |
| **Restricted / Secret** | API key sumber (`WMATA_API_KEY`, `TOMTOM_API_KEY`, `TOMTOM_MOVE_API_KEY`, `TELEGRAM_BOT_API_KEY`), `AUTH_*` (secret sesi + password), `API_*_KEY`, kredensial DB, audit keamanan | hanya di `.env` (gitignored); audit & akun hanya untuk `admin` |

---

## 4. Configuration & Secret Audit

- **`.gitignore`**: mengabaikan `.env`, `.env*` (kecuali `.env.example`),
  `gx_quality/gx/` (berisi connection string), dan `storage/`.
- **Temuan 1 — API key TomTom aktif di `.env.example`**: dihapus dan diganti
  placeholder kosong; seluruh kunci aktif hanya di `.env` lokal.
- **Temuan 2 — kredensial demo ter-commit** (`Admin@Metro2026!`,
  `Analyst@Metro2026!`, secret sesi statis) muncul di `compose.dev.yaml`,
  `serving/api/auth.py`, dan kartu "Demo Credentials" pada halaman login.
  **Remediasi:**
  1. password & secret dirotasi (nilai acak di `.env`, gitignored);
  2. `compose.dev.yaml` memakai `${AUTH_*:?set ... in .env}` sehingga stack gagal
     start bila nilainya kosong;
  3. `auth.py` tidak lagi memiliki fallback password/secret dan menolak start
     tanpa env yang valid;
  4. kartu kredensial dihapus dari halaman login; password hanya disebut berada
     di `.env`;
  5. test `test_unauthenticated_blocked_on_api_but_health_and_login_open`
     memastikan halaman login **tidak** memuat password lama.
- **CORS**: `CORS_ALLOW_ORIGINS` default
  `http://localhost:18000,http://127.0.0.1:18000` (bukan `*`).
- **Port binding**: seluruh port host di-bind ke `${HOST_IP:-127.0.0.1}`;
  Debezium (`8080`) dan SeaweedFS master (`9333`) tidak dipublikasikan.
- **Proxy**: `AUTH_TRUST_PROXY=false` secara default agar klien tidak bisa
  memalsukan `X-Forwarded-For` untuk menghindari lockout atau mengotori audit.

---

## 5. Audit Logging (`security_audit`)

Event autentikasi dan otorisasi dicatat di dua tempat:

1. **VictoriaLogs (JSON terstruktur)** — `job: "security_audit"`,
   `domain: "infra"`, `layer: "serving"`; memuat `actor_role`, `required_role`,
   `method`, `endpoint`, `client_ip`, `status_code`, `outcome`, `reason`.
   Event auth: `login_success`, `login_failed`, `login_rate_limited`, `logout`,
   `auth_denied`, `access_denied`, `admin_export`.
2. **`GET /v1/admin/audit` (admin only)** — ring buffer 250 event terbaru,
   ditampilkan di panel **Security & Auth Audit Log** pada `/pipeline`.

Query VictoriaLogs:

```logsql
service:"serving-api" job:"security_audit"
```

---

## 6. Threat Checklist & Mitigasi Lingkungan Demo

| Ancaman / Risiko | Kondisi Demo | Mitigasi / Batasan |
|---|---|---|
| **Kredensial default** | Tidak ada lagi password yang ter-commit | Rotasi + fail-closed env + halaman login tanpa password; verifikasi password lama → `401` |
| **Brute force login** | Endpoint login terbuka di loopback | Lockout 12/5 menit per IP+identifier dan 40/5 menit per IP; audit `login_rate_limited`; cookie HttpOnly |
| **Spoofing `X-Forwarded-For`** | API di belakang tanpa proxy | `AUTH_TRUST_PROXY=false`; lockout memakai IP socket |
| **Pencurian cookie / XSS** | Dashboard satu origin + CDN peta/grafik | Cookie HttpOnly + SameSite=lax; token tidak dipakai `localStorage`; header `X-Content-Type-Options: nosniff`, `X-Frame-Options: DENY`, `Referrer-Policy`, `Permissions-Policy`, `Cross-Origin-Opener-Policy`, dan `Content-Security-Policy` (`frame-ancestors 'none'`) diterapkan lewat middleware |
| **CSRF** | Aksi tulis berupa `POST`/`DELETE` | SameSite=lax memblokir cookie pada cross-site POST; CORS dibatasi ke origin lokal |
| **Enumerasi akun** | Login membedakan pesan hanya secara umum | Pesan `Invalid credentials` seragam + hash dummy untuk menyamakan waktu respons |
| **Kebocoran hash** | `/v1/admin/users` | Hanya `to_public_dict()`; test memastikan tidak ada `password_hash` |
| **Socket Docker di-mount** (`dagster-user-code`, `vector`) | Dibutuhkan untuk launch Spark/ML dan baca log | Mount `:ro` pada `vector`, port loopback, tidak boleh diekspos ke internet |
| **Traffic internal tanpa TLS** (`nats`, `postgres`, `seaweedfs`) | Bridge network terisolasi | Produksi wajib TLS (reverse proxy + TLS Postgres/NATS) |
| **Static dev credentials di `s3.json`** | Memudahkan bootstrap lokal | Rotasi via env/Vault sebelum staging/produksi |
| **Logout mencabut token JWT** | JWT `jti` + in-memory revocation list | `/v1/auth/logout` menghapus cookie **dan** mencabut `jti` di server (`serving/api/auth.py`), sehingga replay cookie/Bearer lama langsung ditolak `401` sampai restart API |

---

## 7. Verifikasi yang Bisa Diulang

```bash
# 1) Tanpa kredensial -> 401
curl -s -o /dev/null -w '%{http_code}\n' http://127.0.0.1:18000/v1/freshness

# 2) Viewer -> ops/admin 403
curl -s -o /dev/null -w '%{http_code}\n' \
  -H "X-API-Key: $(grep ^API_VIEWER_KEY .env | cut -d= -f2)" \
  http://127.0.0.1:18000/v1/ops/overview

# 3) Password lama harus gagal, kredensial baru berhasil
curl -s -o /dev/null -w '%{http_code}\n' -X POST http://127.0.0.1:18000/v1/auth/login \
  -H 'Content-Type: application/json' \
  -d '{"identifier":"admin@metropulse.dc","password":"Admin@Metro2026!"}'   # 401

# 4) Lockout: 12 percobaan salah lalu 429 (gunakan IP unik / restart sesudahnya)
for i in $(seq 12); do
  curl -s -o /dev/null -X POST http://127.0.0.1:18000/v1/auth/login \
    -H 'Content-Type: application/json' \
    -d '{"identifier":"admin@metropulse.dc","password":"wrong"}'
done
curl -s -D - -o /dev/null -X POST http://127.0.0.1:18000/v1/auth/login \
  -H 'Content-Type: application/json' \
  -d "{\"identifier\":\"admin@metropulse.dc\",\"password\":\"$(grep ^AUTH_ADMIN_PASSWORD .env | cut -d= -f2)\"}" \
  | grep -Ei 'HTTP/|retry-after'   # 429 + Retry-After: 300
```

Test otomatis terkait: `tests/test_serving_api.py::ServingApiTest`
(`test_login_lockout_after_repeated_failures`,
`test_auth_module_fails_closed_without_secrets`,
`test_non_admin_rbac_allows_transit_blocks_ops_and_admin`),
`SecurityRbacTest` untuk matriks API key, serta
`test_security_response_headers_and_csp` &
`test_jwt_jti_revocation_blocks_token_and_cookie_replay_after_logout`.

---

## 8. Batasan yang Dinyatakan Terbuka

- Tidak ada TLS pada host demo (semua port loopback). Produksi perlu reverse
  proxy TLS dan `AUTH_COOKIE_SECURE=true`.
- Revocation list `jti` & counter lockout disimpan di memori proses (tidak
  dibagikan antar-worker / reset saat `serving-api` direstart); `Cache-Control: no-store`
  diterapkan di rute `/v1/*`.
- Belum ada MFA, rotasi password terjadwal, atau manajemen user dinamis (akun
  berasal dari env).
- `Content-Security-Policy` masih mempertahankan `'unsafe-inline'` pada
  `script-src`/`style-src` agar handler DOM & peta Leaflet pada UI statis tetap
  kompatibel; sanitasi `escapeHtml()` tetap menjadi pertahanan utama markup
  dinamis.
