# Serving API

Read-only FastAPI over the WMATA gold marts.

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

All `/v1/*` endpoints require an API key via `X-API-Key: <key>`, `Authorization: Bearer <key>`, or `?api_key=<key>` (for `EventSource` SSE).

| Role | Env Var | Allowed Endpoints |
|---|---|---|
| `viewer` | `API_VIEWER_KEY` | `/v1/auth/me`, `/v1/freshness`, `/v1/routes/*`, `/v1/reliability/daily`, `/v1/predictions/latest`, `/v1/model/performance`, `/v1/traffic/*`, `/v1/buses/live`, `/v1/analytics/root-cause`, `/v1/stream/*` |
| `operator` | `API_OPERATOR_KEY` | All `viewer` endpoints + `/v1/ops/overview`, `/v1/ops/logs` |
| `admin` | `API_ADMIN_KEY` | All `operator` endpoints + `/v1/admin/audit`, `/v1/admin/config-summary`, `POST /v1/admin/test-alert` |

## Endpoints

| Method | Path | Min Role | Parameters | Description |
|---|---|---|---|---|
| GET | `/` or `/dashboard` | Public | — | Real-time interactive web dashboard (`F-13`) |
| GET | `/health` | Public | — | DB healthcheck |
| GET | `/v1/auth/me` | `viewer` | — | Inspect active role & permissions |
| GET | `/v1/freshness` | `viewer` | — | latest snapshot/service/prediction time |
| GET | `/v1/routes/list` | `viewer` | — | distinct WMATA routes for filter selector |
| GET | `/v1/routes/delay` | `viewer` | `start_date`, `end_date`, `route_id?` | delay per route/day |
| GET | `/v1/reliability/daily` | `viewer` | `start_date`, `end_date`, `route_id?` | on-time/late reliability |
| GET | `/v1/routes/hourly` | `viewer` | `start_date`, `end_date`, `route_id?` | hourly delay |
| GET | `/v1/predictions/latest` | `viewer` | `route_id?`, `limit` | latest successful predictions |
| GET | `/v1/model/performance` | `viewer` | `start_date?`, `end_date?` | model metrics per day |
| GET | `/v1/traffic/corridors` | `viewer` | `limit` | latest TomTom corridor flow & speed ratios |
| GET | `/v1/traffic/incidents` | `viewer` | `limit` | active TomTom traffic incidents |
| GET | `/v1/buses/live` | `viewer` | `route_id?`, `limit` | live WMATA bus GPS enriched with ML delay forecasts |
| GET | `/v1/stream/status` | `viewer` | — | freshness, medallion counts, `pipeline_runs` lineage |
| GET | `/v1/stream/events` | `viewer` | `oneshot?` | real-time Server-Sent Events (SSE) stream bridged from NATS |
| GET | `/v1/ops/overview` | `operator` | — | Tiered health probes, vmalert, Spock/HAProxy, stream telemetry, DQ |
| GET | `/v1/ops/logs` | `operator` | `service?`, `level?`, `run_id?`, `log_format?`, `q?`, `limit?` | VictoriaLogs query proxy |
| GET | `/v1/admin/audit` | `admin` | `limit?` | Recent security audit log events |
| GET | `/v1/admin/config-summary` | `admin` | — | Non-secret security posture summary |
| POST | `/v1/admin/test-alert` | `admin` | JSON body | Trigger Telegram test alert via `health-monitor` |

## Status codes

| Code | Meaning |
|---|---|
| 200 | success |
| 400 | `start_date > end_date` |
| 401 | missing or invalid API key |
| 403 | authenticated role lacks required permission |
| 422 | invalid date format / invalid limit |
| 503 | database unavailable |

## Dashboard sign-in

The MetroPulse DC UI asks for an API key on first load (`Access Role` → **Sign In**).
Keys live in `.env`:

```bash
grep ^API_ .env      # API_VIEWER_KEY / API_OPERATOR_KEY / API_ADMIN_KEY
```

Optional one-shot bootstrap (useful for demos; the key is stored in
`localStorage` and removed from the address bar):

```text
http://localhost:18000/?api_key=<API_OPERATOR_KEY>
```

The dashboard HTML is served with `Cache-Control: no-cache` and `app.js` is
versioned (`?v=N`), so a hard refresh is only needed after an upgrade that
changes both files.

## Example

```bash
curl 'http://127.0.0.1:18000/v1/routes/delay?start_date=2020-02-01&end_date=2020-02-08&route_id=F8'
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
```

```bash
curl -i 'http://127.0.0.1:18000/v1/routes/delay?start_date=2020-02-09&end_date=2020-02-08'
# HTTP/1.1 400 Bad Request
```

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
