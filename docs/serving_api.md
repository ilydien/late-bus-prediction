# Serving API

FastAPI over the WMATA gold marts, the authenticated MetroPulse DC console, and
the operational/admin endpoints used by `/pipeline`.

## Base URL

```text
http://127.0.0.1:18000
```

OpenAPI:

```text
http://127.0.0.1:18000/docs
http://127.0.0.1:18000/openapi.json
```

## Authentication & RBAC (`F-16`)

Every `/v1/*` route goes through one dependency, `main.require_role()`, which
accepts **two credential types** and resolves both to the same role ladder:

```text
viewer  <  operator  <  admin
```

### 1. Dashboard session (email + password)

| Step | Call | Notes |
|---|---|---|
| Sign in | `POST /v1/auth/login` | body `{"identifier": "<email-or-username>", "password": "...", "remember": true}` |
| Inspect | `GET /v1/auth/me` | returns `role`, `permissions`, and the account (never the hash) |
| Sign out | `POST /v1/auth/logout` | deletes the `metropulse_session` cookie |

- The session is an **HS256-signed JWT in an HttpOnly, SameSite=lax cookie**
  (`Secure` when `AUTH_COOKIE_SECURE=true`). TTL is 12 h with `remember`, else 1 h.
- Accounts come from `.env`: `AUTH_ADMIN_EMAIL` / `AUTH_ADMIN_PASSWORD` and
  `AUTH_USER_EMAIL` / `AUTH_USER_PASSWORD`. The analyst account maps to `viewer`;
  the admin account maps to `admin`.
- `serving-api` **refuses to start** without `AUTH_SECRET_KEY` (≥ 32 chars) and
  both passwords (≥ 12 chars). There is no built-in demo credential.
- Brute force: **12 failures / 5 min per (IP + identifier)** and **40 failures /
  5 min per IP** → `429` with `Retry-After: 300`. `X-Forwarded-For` is honoured
  only when `AUTH_TRUST_PROXY=true` (behind a trusted reverse proxy).

### 2. API keys (automation, SSE, scripts)

Header `X-API-Key: <key>`, `Authorization: Bearer <key>`, or `?api_key=<key>`
(query parameter is required by browser `EventSource`).

| Role | Env Var | Scope |
|---|---|---|
| `viewer` | `API_VIEWER_KEY` | read-only transit, traffic, ML, coverage, SSE |
| `operator` | `API_OPERATOR_KEY` | all `viewer` + `/v1/ops/*` |
| `admin` | `API_ADMIN_KEY` | all `operator` + `/v1/admin/*` |

Session accounts issue only `admin` or `viewer`. The middle **`operator`** tier is
granted through API keys only; this keeps the interactive console to two roles
while automation can still read ops telemetry without admin powers.

## Endpoints

| Method | Path | Min Role | Parameters | Description |
|---|---|---|---|---|
| GET | `/` `/dashboard` `/login` `/live-map` `/root-cause` `/ml-forecast` `/pipeline` | Public | — | SPA shell; data calls below are authenticated |
| GET | `/health` | Public | — | DB healthcheck |
| POST | `/v1/auth/login` | Public | JSON `identifier`, `password`, `remember?` | Email/username + password sign-in; sets session cookie |
| POST | `/v1/auth/logout` | Public | — | Clears the session cookie |
| GET | `/v1/auth/me` | `viewer` (or anonymous) | — | Active role, permissions and account |
| GET | `/v1/freshness` | `viewer` | — | latest snapshot/service/prediction time |
| GET | `/v1/routes/list` | `viewer` | — | distinct WMATA routes for the selector |
| GET | `/v1/routes/delay` | `viewer` | `start_date`, `end_date`, `route_id?` | delay per route/day |
| GET | `/v1/reliability/daily` | `viewer` | `start_date`, `end_date`, `route_id?` | on-time/late reliability |
| GET | `/v1/routes/hourly` | `viewer` | `start_date`, `end_date`, `route_id?` | hourly delay |
| GET | `/v1/predictions/latest` | `viewer` | `route_id?`, `limit` | latest successful predictions |
| GET | `/v1/model/performance` | `viewer` | `start_date?`, `end_date?` | model metrics per day |
| GET | `/v1/traffic/corridors` | `viewer` | `limit` | latest TomTom corridor flow & speed ratios |
| GET | `/v1/traffic/move-stats` | `viewer` | `limit` | TomTom MOVE historical corridor stats (**optional feed**) |
| GET | `/v1/traffic/incidents` | `viewer` | `limit` | active TomTom traffic incidents |
| GET | `/v1/buses/live` | `viewer` | `route_id?`, `limit` | live WMATA bus GPS + ML delay forecasts |
| GET | `/v1/analytics/root-cause` | `viewer` | `start_date`, `end_date`, `route_id?` | delay attribution, snowball, hotspots |
| GET | `/v1/coverage` | `viewer` | — | service-date range that actually has data |
| GET | `/v1/stream/status` | `viewer` | — | freshness, medallion counts, `pipeline_runs` (operator+) |
| GET | `/v1/stream/events` | `viewer` | `oneshot?` | Server-Sent Events stream bridged from NATS |
| POST | `/v1/predictions/validate` | `viewer` | JSON payload | validate an inference payload (200 vs 422) |
| GET | `/v1/ops/overview` | `operator` | — | Tiered health probes, vmalert, Spock/HAProxy, stream telemetry, DQ |
| GET | `/v1/ops/logs` | `operator` | `service?`, `level?`, `run_id?`, `log_format?`, `q?`, `limit?` | VictoriaLogs query proxy |
| GET | `/v1/admin/users` | `admin` | — | configured accounts + RBAC scopes (no hashes) |
| GET | `/v1/admin/audit` | `admin` | `limit?` | recent access/auth audit events |
| GET | `/v1/admin/config-summary` | `admin` | — | non-secret security posture summary |
| GET | `/v1/admin/dlq` | `admin` | — | JetStream DLQ and realtime stream counters |
| GET | `/v1/admin/export/predictions` | `admin` | `route_id?`, `limit?` | latest predictions + reconciled ground truth as CSV |
| POST | `/v1/admin/test-alert` | `admin` | JSON body | trigger a Telegram test alert via `health-monitor` |

## Status codes

| Code | Meaning |
|---|---|
| 200 | success |
| 400 | `start_date > end_date`, or missing login fields |
| 401 | missing/invalid credentials, expired session or invalid API key |
| 403 | authenticated role lacks the required permission |
| 422 | invalid date format / invalid limit / inference payload errors |
| 429 | login lockout (see `Retry-After`) |
| 503 | database unavailable |

## Dashboard sign-in

Open `http://localhost:18000/login`:

1. Enter `AUTH_ADMIN_EMAIL` or `AUTH_USER_EMAIL` from `.env` and its password.
2. The admin account can open all five pages, including `/pipeline`
   (Tier 1/2/3 probes, logs, DLQ, RBAC directory, CSV export).
3. The analyst account is a `viewer`: `/pipeline` shows the "Admin Privileges
   Required" gate, and ops/admin API calls return `403`.
4. **Sign out** (top-right) clears the cookie.

The login page lists the demo accounts **without passwords**; passwords live only
in `.env`:

```bash
grep ^AUTH_ .env        # AUTH_ADMIN_EMAIL / AUTH_ADMIN_PASSWORD / AUTH_USER_EMAIL / AUTH_USER_PASSWORD
```

API-key bootstrap is still available for demos and scripts (key is consumed by
the page, not printed in the address bar after load):

```text
http://localhost:18000/?api_key=<API_OPERATOR_KEY>
```

The dashboard HTML is served with `Cache-Control: no-cache`; `app.js`/`styles.css`
are versioned (`?v=N`), so a hard refresh is only needed across upgrades.

## Example: session login

```bash
curl -s -c /tmp/mp.cookies -X POST http://127.0.0.1:18000/v1/auth/login \
  -H 'Content-Type: application/json' \
  -d "{\"identifier\":\"$(grep ^AUTH_ADMIN_EMAIL .env | cut -d= -f2)\",\"password\":\"$(grep ^AUTH_ADMIN_PASSWORD .env | cut -d= -f2)\"}"

curl -s -b /tmp/mp.cookies http://127.0.0.1:18000/v1/admin/users | head -c 300
```

## Example: query

```bash
curl -s -H "X-API-Key: $(grep ^API_VIEWER_KEY .env | cut -d= -f2)" \
  'http://127.0.0.1:18000/v1/routes/delay?start_date=2020-02-01&end_date=2020-02-08&route_id=F8'
```

```json
{
  "data": [
    {
      "route_id": "F8",
      "service_date": "2020-02-08",
      "trips": 123,
      "avg_deviation": 2.4,
      "on_time_pct": 0.81
    }
  ],
  "freshness": {
    "max_snapshot_ts": "2020-02-08 23:59:00+00:00",
    "max_service_date": "2020-02-08",
    "max_predicted_at": "2026-11-18 04:14:00+00:00",
    "generated_at": "2026-11-18 04:30:00+00:00"
  }
}
```

## Invalid date

```bash
curl -i 'http://127.0.0.1:18000/v1/routes/delay?start_date=bad&end_date=2020-02-08'
# HTTP/1.1 422 Unprocessable Entity

curl -i 'http://127.0.0.1:18000/v1/routes/delay?start_date=2020-02-09&end_date=2020-02-08'
# HTTP/1.1 400 Bad Request
```

## TomTom MOVE is optional

`/v1/traffic/move-stats` reads `silver.traffic.tomtom_move_corridor_stats`, which
is only populated when `TOMTOM_MOVE_API_KEY` is configured. Without the key the
endpoint returns `count: 0` and the dashboard labels the corridor feed
**"TomTom Live"** instead of `Live + MOVE`. The prediction model does **not**
consume MOVE data; it is a historical-baseline enhancement, not a dependency.

## Database

The API reads through the gold read-only HAProxy frontend:

```text
haproxy:5436
database: wmata
```

## Compose

```bash
docker compose -f compose.dev.yaml --profile dev up -d serving-api
docker compose -f compose.dev.yaml --profile dev logs -f serving-api
```
