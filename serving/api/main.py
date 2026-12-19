from __future__ import annotations

import asyncio
import contextlib
import csv
import hmac
import io
import json
import logging
import math
import os
import sys
import threading
import time
import urllib.parse
import urllib.request
from collections import deque
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

for _cand in (str(Path(__file__).resolve().parent), *(str(p) for p in Path(__file__).resolve().parents), "/opt/platform", "/app"):
    if _cand not in sys.path:
        sys.path.insert(0, _cand)

try:
    from shared.logging import run_context, setup_json_logging
except ImportError:  # pragma: no cover
    run_context = None  # type: ignore[assignment]
    setup_json_logging = None  # type: ignore[assignment]

from fastapi import Body, Depends, FastAPI, HTTPException, Query, Request, Response
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, HTMLResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from psycopg2 import connect
from psycopg2.extras import RealDictCursor
from pydantic import BaseModel

import auth as auth_mod
from auth import (
    COOKIE_SECURE,
    SESSION_TTL_SECONDS,
    authenticate_user,
    clear_session_cookie,
    client_ip_of,
    create_session_token,
    get_audit_log,
    get_optional_user,
    list_public_users,
    record_audit,
    revoke_request_token,
    set_session_cookie,
)

try:
    import nats
except ImportError:  # pragma: no cover - optional for offline tests
    nats = None  # type: ignore[assignment]

_LOG_LEVEL = getattr(logging, os.environ.get("LOG_LEVEL", "INFO").upper(), logging.INFO)
if setup_json_logging is not None:
    setup_json_logging("serving-api", level=_LOG_LEVEL)
logger = logging.getLogger("serving-api")

GOLD_HOST = os.environ.get("POSTGRES_GOLD_HOST", "haproxy")
GOLD_PORT = int(os.environ.get("POSTGRES_GOLD_PORT", "5436"))
GOLD_DB = os.environ.get("POSTGRES_DB_WMATA", "wmata")
GOLD_USER = os.environ.get("POSTGRES_GOLD_USER", "postgres")
GOLD_PASSWORD = os.environ.get("POSTGRES_GOLD_PASSWORD", "postgres")

SILVER_HOST = os.environ.get("POSTGRES_SILVER_HOST", "haproxy")
SILVER_PORT = int(os.environ.get("POSTGRES_SILVER_READ_PORT", "5435"))
SILVER_TRAFFIC_DB = os.environ.get("POSTGRES_DB_TRAFFIC", "traffic")
SILVER_WMATA_DB = os.environ.get("POSTGRES_DB_WMATA", "wmata")
SILVER_USER = os.environ.get("POSTGRES_SILVER_USER", "postgres")
SILVER_PASSWORD = os.environ.get("POSTGRES_SILVER_PASSWORD", "postgres")

NATS_URL = os.environ.get("NATS_URL", "nats://nats:4222")
NATS_MON_URL = os.environ.get("NATS_MON_URL", "http://nats:8222")
MONITOR_URL = os.environ.get("MONITOR_URL", "http://monitor:8090")
VM_URL = os.environ.get("VM_URL", "http://victoriametrics:8428")
VL_URL = os.environ.get("VL_URL", "http://victorialogs:9428")
VMALERT_URL = os.environ.get("VMALERT_URL", "http://vmalert:8880")
STATIC_DIR = Path(__file__).resolve().parent / "static"

_SSE_SUBSCRIBERS: set[asyncio.Queue[dict[str, Any]]] = set()
_NATS_CONNECTED = False
_NATS_SUBJECT_EVENTS = {
    "wmata.realtime.inference": "inference",
    "realtime.silver.merged": "silver_merged",
    "wmata.realtime.bronze_data": "bronze_wmata",
    "traffic.realtime.bronze_data": "bronze_traffic",
}


def _broadcast_sse(event_name: str, data: dict[str, Any]) -> None:
    payload = {
        "event": event_name,
        "data": data,
        "ts": datetime.now(timezone.utc).isoformat(),
    }
    stale: list[asyncio.Queue[dict[str, Any]]] = []
    for queue in list(_SSE_SUBSCRIBERS):
        try:
            queue.put_nowait(payload)
        except asyncio.QueueFull:
            try:
                queue.get_nowait()
                queue.put_nowait(payload)
            except Exception:  # noqa: BLE001
                stale.append(queue)
    for q in stale:
        _SSE_SUBSCRIBERS.discard(q)


async def _nats_bridge_loop(stop_event: asyncio.Event) -> None:
    """Subscribe to NATS real-time subjects and fan out to SSE dashboard clients."""
    global _NATS_CONNECTED
    if nats is None or not NATS_URL:
        return

    while not stop_event.is_set():
        nc = None
        try:
            nc = await nats.connect(
                NATS_URL,
                connect_timeout=3,
                max_reconnect_attempts=-1,
                reconnect_time_wait=2,
            )
            _NATS_CONNECTED = True
            logger.info("SSE NATS bridge connected to %s", NATS_URL)

            async def _make_cb(ev_name: str):
                async def _cb(msg) -> None:
                    try:
                        parsed = json.loads(msg.data.decode("utf-8"))
                    except Exception:  # noqa: BLE001
                        parsed = {"raw": msg.data.decode("utf-8", errors="ignore")[:200]}
                    _broadcast_sse(ev_name, parsed)
                return _cb

            for subject, ev_name in _NATS_SUBJECT_EVENTS.items():
                await nc.subscribe(subject, cb=await _make_cb(ev_name))

            await stop_event.wait()
        except asyncio.CancelledError:
            break
        except Exception as exc:  # noqa: BLE001
            _NATS_CONNECTED = False
            logger.warning("SSE NATS bridge unavailable (%s); retrying in 5s", exc)
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=5.0)
            except asyncio.TimeoutError:
                pass
        finally:
            _NATS_CONNECTED = False
            if nc is not None:
                with contextlib.suppress(Exception):
                    await nc.close()


@contextlib.asynccontextmanager
async def lifespan(_app: FastAPI):
    if setup_json_logging is not None:
        setup_json_logging("serving-api", level=_LOG_LEVEL)
        for uv_name in ("uvicorn", "uvicorn.error", "uvicorn.access"):
            uv_log = logging.getLogger(uv_name)
            uv_log.handlers.clear()
            uv_log.propagate = True
        logging.getLogger("uvicorn.access").setLevel(logging.WARNING)
    stop_event = asyncio.Event()
    task = asyncio.create_task(_nats_bridge_loop(stop_event))
    try:
        yield
    finally:
        stop_event.set()
        task.cancel()
        with contextlib.suppress(Exception):
            await task

DEFAULT_DC_CORRIDORS: list[dict[str, Any]] = [
    {"corridor_id": "dc_16th_st_nw", "corridor_name": "16th St NW & U St NW", "query_lat": 38.9169, "query_lon": -77.0365, "route_hint": "S2,S9"},
    {"corridor_id": "dc_georgia_ave_nw", "corridor_name": "Georgia Ave NW & Columbia Rd", "query_lat": 38.9283, "query_lon": -77.0232, "route_hint": "70,79"},
    {"corridor_id": "dc_conn_ave_nw", "corridor_name": "Connecticut Ave NW & Dupont Circle", "query_lat": 38.9096, "query_lon": -77.0434, "route_hint": "L2,42,43"},
    {"corridor_id": "dc_wisc_ave_nw", "corridor_name": "Wisconsin Ave NW & M St Georgetown", "query_lat": 38.9051, "query_lon": -77.0628, "route_hint": "31,33"},
    {"corridor_id": "dc_k_st_downtown", "corridor_name": "K St NW & 15th St NW Downtown", "query_lat": 38.9025, "query_lon": -77.0345, "route_hint": "D6,32,36,80"},
    {"corridor_id": "dc_h_st_ne", "corridor_name": "H St NE & 8th St NE", "query_lat": 38.9001, "query_lon": -76.9946, "route_hint": "X2,X9"},
    {"corridor_id": "dc_penn_ave_se", "corridor_name": "Pennsylvania Ave SE & 8th St SE", "query_lat": 38.8819, "query_lon": -76.9953, "route_hint": "32,36"},
    {"corridor_id": "dc_benning_rd_ne", "corridor_name": "Benning Rd NE & Minnesota Ave", "query_lat": 38.8973, "query_lon": -76.9472, "route_hint": "U8,V4,X2"},
    {"corridor_id": "dc_ny_ave_ne", "corridor_name": "New York Ave NE & Florida Ave", "query_lat": 38.9082, "query_lon": -77.0029, "route_hint": "P6,80"},
    {"corridor_id": "dc_ri_ave_ne", "corridor_name": "Rhode Island Ave NE & 12th St", "query_lat": 38.9261, "query_lon": -76.9882, "route_hint": "G8,83,86"},
    {"corridor_id": "dc_mass_ave_nw", "corridor_name": "Massachusetts Ave NW & North Capitol", "query_lat": 38.8975, "query_lon": -77.0091, "route_hint": "D6,80,96"},
    {"corridor_id": "dc_mlk_ave_se", "corridor_name": "MLK Jr Ave SE & Good Hope Rd", "query_lat": 38.8672, "query_lon": -76.9885, "route_hint": "A2,A6,A8,W4"},
    {"corridor_id": "dc_s_capitol_st", "corridor_name": "South Capitol St & M St SE", "query_lat": 38.8765, "query_lon": -77.0089, "route_hint": "P6,V4,A9"},
    {"corridor_id": "md_silver_spring", "corridor_name": "Colesville Rd & Wayne Ave Silver Spring", "query_lat": 38.9959, "query_lon": -77.0270, "route_hint": "S2,S9,70,79"},
    {"corridor_id": "va_rosslyn", "corridor_name": "Wilson Blvd & N Lynn St Rosslyn", "query_lat": 38.8951, "query_lon": -77.0715, "route_hint": "38B"},
    {"corridor_id": "va_pentagon_city", "corridor_name": "S Hayes St & 12th St S Pentagon City", "query_lat": 38.8629, "query_lon": -77.0596, "route_hint": "16A,16E"},
]


class Freshness(BaseModel):
    max_snapshot_ts: str | None = None
    max_service_date: str | None = None
    max_predicted_at: str | None = None
    generated_at: str | None = None


class DataResponse(BaseModel):
    data: list[dict[str, Any]]
    freshness: Freshness


class LoginRequest(BaseModel):
    identifier: str | None = None
    email: str | None = None
    username: str | None = None
    password: str
    remember: bool = True


app = FastAPI(
    title="WMATA Serving API",
    version="1.1.0",
    description="Role-secured serving API over the WMATA gold marts with real-time NATS SSE push.",
    lifespan=lifespan,
)


@app.middleware("http")
async def json_request_logging(request: Request, call_next):
    path = request.url.path
    if path.startswith("/static") or path == "/bus-logo.jpg":
        return await call_next(request)
    ctx = run_context("api") if run_context is not None else contextlib.nullcontext("unassigned")
    t0 = time.monotonic()
    with ctx:
        try:
            response = await call_next(request)
        except Exception as exc:
            dur_ms = round((time.monotonic() - t0) * 1000, 2)
            logger.exception(
                "%s %s failed",
                request.method,
                path,
                extra={
                    "domain": "wmata",
                    "layer": "serving",
                    "job": path,
                    "duration_ms": dur_ms,
                    "error_type": type(exc).__name__,
                },
            )
            raise
        dur_ms = round((time.monotonic() - t0) * 1000, 2)
        skip_info_paths = ("/health", "/v1/ops/logs", "/v1/ops/overview")
        if path not in skip_info_paths or response.status_code >= 400:
            lvl = logging.ERROR if response.status_code >= 500 else logging.WARNING if response.status_code >= 400 else logging.INFO
            logger.log(
                lvl,
                "%s %s -> %s",
                request.method,
                path,
                response.status_code,
                extra={
                    "domain": "wmata",
                    "layer": "serving",
                    "job": path,
                    "duration_ms": dur_ms,
                },
            )
        return response


def _cors_origins() -> list[str]:
    raw = os.environ.get("CORS_ALLOW_ORIGINS", "http://localhost:18000,http://127.0.0.1:18000")
    origins = [o.strip() for o in raw.split(",") if o.strip()]
    return origins or ["http://localhost:18000"]


app.add_middleware(
    CORSMiddleware,
    allow_origins=_cors_origins(),
    allow_credentials=True,
    allow_methods=["GET", "POST", "OPTIONS"],
    allow_headers=["Authorization", "X-API-Key", "Content-Type"],
)

_CSP_POLICY = (
    "default-src 'self'; "
    "script-src 'self' 'unsafe-inline' https://unpkg.com https://cdn.jsdelivr.net; "
    "style-src 'self' 'unsafe-inline' https://fonts.googleapis.com https://unpkg.com; "
    "font-src 'self' https://fonts.gstatic.com data:; "
    "img-src 'self' data: blob: https://*.tile.openstreetmap.org https://tile.openstreetmap.org https://unpkg.com; "
    "connect-src 'self'; "
    "object-src 'none'; "
    "base-uri 'self'; "
    "frame-ancestors 'none'"
)


@app.middleware("http")
async def security_headers_middleware(request: Request, call_next):
    response = await call_next(request)
    response.headers.setdefault("X-Content-Type-Options", "nosniff")
    response.headers.setdefault("X-Frame-Options", "DENY")
    response.headers.setdefault("Referrer-Policy", "strict-origin-when-cross-origin")
    response.headers.setdefault("Permissions-Policy", "geolocation=(), microphone=(), camera=()")
    response.headers.setdefault("Cross-Origin-Opener-Policy", "same-origin")
    response.headers.setdefault("Content-Security-Policy", _CSP_POLICY)
    if request.url.path.startswith("/v1/") and "cache-control" not in response.headers:
        response.headers["Cache-Control"] = "no-store"
    if COOKIE_SECURE:
        response.headers.setdefault("Strict-Transport-Security", "max-age=31536000; includeSubDomains")
    return response
if STATIC_DIR.exists():
    app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")


# ---------------------------------------------------------------------------
# F-16 Security: Role-Based Access Control (viewer / operator / admin) & Audit
# ---------------------------------------------------------------------------
_ROLE_RANK = {"viewer": 1, "operator": 2, "admin": 3}
_AUDIT_LOCK = threading.Lock()
_AUDIT_LOG: deque[dict[str, Any]] = deque(maxlen=250)


def _auth_enabled() -> bool:
    return os.environ.get("API_AUTH_ENABLED", "true").strip().lower() not in ("0", "false", "no", "off")


def _configured_role_keys() -> dict[str, str]:
    keys: dict[str, str] = {}
    for role, env_name in (
        ("viewer", "API_VIEWER_KEY"),
        ("operator", "API_OPERATOR_KEY"),
        ("admin", "API_ADMIN_KEY"),
    ):
        val = os.environ.get(env_name, "").strip()
        if val:
            keys[role] = val
    return keys


def _extract_token(request: Request) -> str:
    api_key = (request.headers.get("X-API-Key") or "").strip()
    if api_key:
        return api_key
    auth = (request.headers.get("Authorization") or "").strip()
    if auth.lower().startswith("bearer "):
        return auth[7:].strip()
    q_key = (request.query_params.get("api_key") or "").strip()
    return q_key


def _resolve_role(token: str) -> str | None:
    if not token:
        return None
    for role in ("admin", "operator", "viewer"):
        expected = _configured_role_keys().get(role, "")
        if expected and hmac.compare_digest(token, expected):
            return role
    return None


def _record_audit_event(
    *,
    request: Request,
    actor_role: str | None,
    required_role: str,
    status_code: int,
    outcome: str,
    reason: str = "",
) -> None:
    client_ip = client_ip_of(request)
    entry = {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "actor_role": actor_role or "anonymous",
        "required_role": required_role,
        "method": request.method,
        "endpoint": request.url.path,
        "client_ip": client_ip,
        "status_code": status_code,
        "outcome": outcome,
        "reason": reason,
    }
    with _AUDIT_LOCK:
        _AUDIT_LOG.appendleft(entry)
    lvl = logging.WARNING if outcome == "denied" else logging.INFO
    logger.log(
        lvl,
        "AUDIT %s %s %s -> %s (actor=%s required=%s)",
        outcome.upper(),
        request.method,
        request.url.path,
        status_code,
        actor_role or "anonymous",
        required_role,
        extra={
            "domain": "infra",
            "layer": "serving",
            "job": "security_audit",
            "error_type": reason or None,
        },
    )


def _api_key_user_dict(role: str) -> dict[str, Any]:
    rank = _ROLE_RANK.get(role, 1)
    perms = (
        list(auth_mod.ADMIN_PERMISSIONS)
        if rank >= 3
        else (
            list(auth_mod.USER_PERMISSIONS) + ["ops:read", "logs:read"]
            if rank >= 2
            else list(auth_mod.USER_PERMISSIONS)
        )
    )
    return {
        "user_id": f"apikey_{role}",
        "username": f"apikey-{role}",
        "email": f"{role}@apikey.metropulse.dc",
        "full_name": f"API {role.title()}",
        "title": f"API Key ({role})",
        "role": "admin" if role == "admin" else ("operator" if role == "operator" else "user"),
        "is_admin": role == "admin",
        "can_ops": rank >= 2,
        "permissions": perms,
    }


def _resolve_principal(request: Request) -> tuple[str | None, dict[str, Any] | None]:
    """Resolve authenticated identity from either signed session cookie/JWT or F-16 API key."""
    session_user = get_optional_user(request)
    if session_user is not None:
        # Sessions issue exactly two RBAC roles: admin and viewer. The middle
        # "operator" tier (ops/logs read without admin write power) is granted
        # through API keys only, which keeps the interactive console simple.
        role = "admin" if session_user.get("is_admin") else "viewer"
        enriched = dict(session_user)
        enriched.setdefault("can_ops", role in ("operator", "admin"))
        return role, enriched

    token = _extract_token(request)
    api_role = _resolve_role(token)
    if api_role is not None:
        return api_role, _api_key_user_dict(api_role)
    return None, None


def require_role(min_role: str):
    """Enforce unified RBAC (session login + API key: viewer < operator < admin) with audit log."""
    min_rank = _ROLE_RANK[min_role]

    def _dependency(request: Request) -> str:
        if not _auth_enabled():
            request.state.auth_role = "admin"
            request.state.auth_user = _api_key_user_dict("admin")
            return "admin"

        role, user = _resolve_principal(request)
        if role is None:
            _record_audit_event(
                request=request,
                actor_role=None,
                required_role=min_role,
                status_code=401,
                outcome="denied",
                reason="missing_or_invalid_token",
            )
            record_audit(
                "auth_denied",
                "anonymous",
                "anonymous",
                client_ip_of(request),
                f"401 {request.method} {request.url.path}",
            )
            raise HTTPException(
                status_code=401,
                detail="Authentication required (sign in or provide X-API-Key / Bearer token)",
                headers={"WWW-Authenticate": "Bearer"},
            )

        if _ROLE_RANK[role] < min_rank:
            _record_audit_event(
                request=request,
                actor_role=role,
                required_role=min_role,
                status_code=403,
                outcome="denied",
                reason="insufficient_role",
            )
            record_audit(
                "rbac_denied",
                str((user or {}).get("email") or role),
                role,
                client_ip_of(request),
                f"403 {request.method} {request.url.path} (requires {min_role})",
            )
            raise HTTPException(
                status_code=403,
                detail=f"Forbidden: role '{role}' lacks '{min_role}' permission",
            )

        if request.url.path.startswith(("/v1/ops", "/v1/admin", "/v1/auth")):
            _record_audit_event(
                request=request,
                actor_role=role,
                required_role=min_role,
                status_code=200,
                outcome="allowed",
            )
        request.state.auth_role = role
        request.state.auth_user = user
        return role

    return _dependency

_INCIDENT_CATEGORIES: dict[int, str] = {
    0: "Incident",
    1: "Accident",
    2: "Fog",
    3: "Road Hazard",
    4: "Rain",
    5: "Ice",
    6: "Traffic Jam",
    7: "Lane Closed",
    8: "Road Closed",
    9: "Road Works",
    10: "Wind",
    11: "Flooding",
    14: "Disabled Vehicle",
}


def _haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    r = 6371.0
    dlat = math.radians(lat2 - lat1)
    dlon = math.radians(lon2 - lon1)
    a = (
        math.sin(dlat / 2.0) ** 2
        + math.cos(math.radians(lat1))
        * math.cos(math.radians(lat2))
        * math.sin(dlon / 2.0) ** 2
    )
    return 2.0 * r * math.asin(min(1.0, math.sqrt(max(0.0, a))))


def _safe_float(val: Any, default: float = 0.0) -> float:
    try:
        if val is None:
            return default
        f = float(val)
        return default if math.isnan(f) or math.isinf(f) else f
    except (TypeError, ValueError):
        return default


def _parse_iso_dt(val: Any) -> datetime | None:
    if isinstance(val, datetime):
        return val if val.tzinfo else val.replace(tzinfo=timezone.utc)
    if not val:
        return None
    try:
        dt = datetime.fromisoformat(str(val).replace("Z", "+00:00"))
        return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    except ValueError:
        return None


def _diagnose_bus_cause(
    dev: float,
    progress: float | None,
    gps_speed: float | None,
    corridor_ratio: float | None,
    corridor_name: str | None,
    near_incident: bool,
    incident_cat: str | None,
    incident_road: str | None,
    incident_dist_m: int | None,
) -> tuple[str, str]:
    """Return (primary_cause_label, plain_language_reason) for a live bus."""
    if dev <= 2.0:
        if dev < -1.0:
            return ("Early / Fast", f"Running {abs(dev):.1f}m ahead of schedule")
        return ("On-Time", "Operating within normal schedule window")
    if dev <= 5.0:
        if near_incident and incident_cat:
            return ("Watch: Near Incident", f"Moderate delay near {incident_cat} ({incident_dist_m}m)")
        if corridor_ratio is not None and corridor_ratio < 0.72:
            return ("Watch: Dense Traffic", f"Slowed along {corridor_name or 'corridor'} ({int(corridor_ratio * 100)}% flow)")
        return ("Minor Delay", f"+{dev:.1f}m behind schedule (within 5m SLA)")

    # Late > 5m — determine primary root cause
    if near_incident and incident_cat:
        road_str = f" on {incident_road}" if incident_road else ""
        return (
            "Nearby Incident",
            f"Within {incident_dist_m or 0}m of active {incident_cat}{road_str}",
        )
    if (corridor_ratio is not None and corridor_ratio < 0.72) or (
        gps_speed is not None and gps_speed < 10.5
    ):
        if corridor_ratio is not None and corridor_ratio < 0.72:
            return (
                "Traffic Congestion",
                f"{corridor_name or 'Corridor'} flow at {int(corridor_ratio * 100)}% free-flow",
            )
        if gps_speed is not None and gps_speed < 1.5:
            return (
                "Traffic Congestion",
                f"Bus stalled / heavy stop dwell ({gps_speed:.1f} km/h live GPS speed)",
            )
        return (
            "Traffic Congestion",
            f"Slow live operating speed ({gps_speed:.1f} km/h)",
        )
    if progress is not None and progress >= 0.60:
        return (
            "Trip Cascading",
            f"Delay compounded by {int(progress * 100)}% trip progress (stop dwell / bunching)",
        )
    return (
        "Schedule / Dispatch",
        f"Already +{dev:.1f}m late early in trip ({int((progress or 0.25) * 100)}% progress)",
    )


def get_conn():
    conn = connect(
        host=GOLD_HOST,
        port=GOLD_PORT,
        dbname=GOLD_DB,
        user=GOLD_USER,
        password=GOLD_PASSWORD,
        connect_timeout=10,
    )
    try:
        yield conn
    finally:
        conn.close()


def _validate_range(start_date: date, end_date: date) -> None:
    if start_date > end_date:
        raise HTTPException(status_code=400, detail="start_date must be <= end_date")


def _fetch(conn, sql: str, params=()) -> list[dict]:
    with conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute(sql, params)
        return [dict(row) for row in cur.fetchall()]


def _freshness(conn) -> dict:
    rows = _fetch(conn, "SELECT * FROM public.serving_freshness")
    if not rows:
        return {}
    return {
        key: (str(value) if value is not None else None)
        for key, value in rows[0].items()
    }


@app.get("/health")
def health(conn=Depends(get_conn)):
    try:
        _fetch(conn, "SELECT 1 AS ok")
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(status_code=503, detail=f"database unavailable: {exc}") from exc
    return {"status": "ok"}


@app.post("/v1/auth/login")
def auth_login(payload: LoginRequest, request: Request, response: Response):
    ident = (payload.identifier or payload.email or payload.username or "").strip()
    if not ident or not payload.password:
        raise HTTPException(status_code=400, detail="Email/username and password are required.")
    ip = client_ip_of(request)
    try:
        account = authenticate_user(ident, payload.password, ip=ip)
    except HTTPException as exc:
        if exc.status_code == 429:
            _record_audit_event(
                request=request,
                actor_role=None,
                required_role="viewer",
                status_code=429,
                outcome="denied",
                reason="rate_limited",
            )
        raise
    if account is None:
        _record_audit_event(
            request=request,
            actor_role=None,
            required_role="viewer",
            status_code=401,
            outcome="denied",
            reason="invalid_credentials",
        )
        raise HTTPException(status_code=401, detail="Invalid credentials. Check your email and password.")
    ttl = SESSION_TTL_SECONDS if payload.remember else 3600
    token = create_session_token(account, ttl_seconds=ttl)
    set_session_cookie(response, token, max_age=ttl)
    role = "admin" if account.role == "admin" else "viewer"
    _record_audit_event(
        request=request,
        actor_role=role,
        required_role="viewer",
        status_code=200,
        outcome="allowed",
        reason="login_success",
    )
    return {
        "authenticated": True,
        "auth_enabled": _auth_enabled(),
        "role": role,
        "user": account.to_public_dict(),
        "token": token,
        "expires_in": ttl,
    }


@app.post("/v1/auth/logout")
def auth_logout(request: Request, response: Response):
    user = get_optional_user(request)
    revoked = revoke_request_token(request)
    if user is not None:
        record_audit(
            "logout",
            str(user.get("email") or "unknown"),
            str(user.get("role") or "user"),
            client_ip_of(request),
            "User signed out (token revoked)" if revoked else "User signed out",
        )
    clear_session_cookie(response)
    return {"authenticated": False, "revoked": revoked, "user": None}


@app.get("/v1/auth/me")
def auth_me(request: Request):
    if not _auth_enabled():
        return {
            "authenticated": True,
            "auth_enabled": False,
            "role": "admin",
            "permissions": {
                "transit_read": True,
                "ops_observability": True,
                "admin_audit": True,
            },
            "user": _api_key_user_dict("admin"),
        }

    role, user = _resolve_principal(request)
    if role is None:
        if _extract_token(request):
            _record_audit_event(
                request=request,
                actor_role=None,
                required_role="viewer",
                status_code=401,
                outcome="denied",
                reason="missing_or_invalid_token",
            )
            raise HTTPException(
                status_code=401,
                detail="Authentication required (invalid X-API-Key or Bearer token)",
                headers={"WWW-Authenticate": "Bearer"},
            )
        return {
            "authenticated": False,
            "auth_enabled": True,
            "role": None,
            "permissions": {
                "transit_read": False,
                "ops_observability": False,
                "admin_audit": False,
            },
            "user": None,
        }

    _record_audit_event(
        request=request,
        actor_role=role,
        required_role="viewer",
        status_code=200,
        outcome="allowed",
    )
    return {
        "authenticated": True,
        "auth_enabled": True,
        "role": role,
        "permissions": {
            "transit_read": True,
            "ops_observability": _ROLE_RANK[role] >= _ROLE_RANK["operator"],
            "admin_audit": _ROLE_RANK[role] >= _ROLE_RANK["admin"],
        },
        "user": user,
    }


@app.get("/v1/freshness", response_model=Freshness, dependencies=[Depends(require_role("viewer"))])
def freshness(conn=Depends(get_conn)):
    return _freshness(conn)


@app.get("/v1/routes/delay", response_model=DataResponse, dependencies=[Depends(require_role("viewer"))])
def routes_delay(
    start_date: date,
    end_date: date,
    route_id: str | None = None,
    conn=Depends(get_conn),
):
    _validate_range(start_date, end_date)
    sql = """
        SELECT route_id, service_date, trips, avg_deviation, median_deviation,
               p90_deviation, on_time_pct, late_pct, avg_speed_kmh
        FROM public.serving_route_daily
        WHERE service_date BETWEEN %s AND %s
    """
    params: list = [start_date, end_date]
    if route_id:
        sql += " AND route_id = %s"
        params.append(route_id)
    sql += " ORDER BY service_date, route_id"
    return {"data": _fetch(conn, sql, params), "freshness": _freshness(conn)}


@app.get("/v1/reliability/daily", response_model=DataResponse, dependencies=[Depends(require_role("viewer"))])
def reliability_daily(
    start_date: date,
    end_date: date,
    route_id: str | None = None,
    conn=Depends(get_conn),
):
    _validate_range(start_date, end_date)
    sql = """
        SELECT route_id, service_date, trips, on_time_pct, late_pct,
               avg_deviation, p90_deviation
        FROM public.serving_route_daily
        WHERE service_date BETWEEN %s AND %s
    """
    params: list = [start_date, end_date]
    if route_id:
        sql += " AND route_id = %s"
        params.append(route_id)
    sql += " ORDER BY service_date, route_id"
    return {"data": _fetch(conn, sql, params), "freshness": _freshness(conn)}


@app.get("/v1/routes/hourly", response_model=DataResponse, dependencies=[Depends(require_role("viewer"))])
def routes_hourly(
    start_date: date,
    end_date: date,
    route_id: str | None = None,
    conn=Depends(get_conn),
):
    _validate_range(start_date, end_date)
    sql = """
        SELECT route_id, service_date, hour_local, trips, avg_deviation,
               on_time_pct, late_pct, avg_speed_kmh
        FROM public.serving_route_hourly
        WHERE service_date BETWEEN %s AND %s
    """
    params: list = [start_date, end_date]
    if route_id:
        sql += " AND route_id = %s"
        params.append(route_id)
    sql += " ORDER BY service_date, hour_local, route_id"
    return {"data": _fetch(conn, sql, params), "freshness": _freshness(conn)}


@app.get("/v1/predictions/latest", response_model=DataResponse, dependencies=[Depends(require_role("viewer"))])
def latest_predictions(
    route_id: str | None = None,
    limit: int = Query(50, ge=1, le=500),
    conn=Depends(get_conn),
):
    sql = """
        SELECT p.input_record_id, p.model_version, p.predicted_at, p.trip_key, p.snapshot_ts,
               p.route_id, p.predicted_delay_min, p.actual_delay_min, p.abs_error,
               p.predicted_late, p.actual_late, p.inference_run_id,
               f.deviation_now, f.progress_pct, f.speed_kmh, f.am_speed_ratio
        FROM public.serving_latest_predictions p
        LEFT JOIN public.trip_delay_features f
          ON f.trip_key = p.trip_key AND f.snapshot_ts = p.snapshot_ts
    """
    params: list = []
    if route_id:
        sql += " WHERE p.route_id = %s"
        params.append(route_id)
    sql += " ORDER BY p.predicted_at DESC LIMIT %s"
    params.append(limit)
    return {"data": _fetch(conn, sql, params), "freshness": _freshness(conn)}


@app.get("/v1/model/performance", response_model=DataResponse, dependencies=[Depends(require_role("viewer"))])
def model_performance(
    start_date: date | None = None,
    end_date: date | None = None,
    conn=Depends(get_conn),
):
    if start_date and end_date:
        _validate_range(start_date, end_date)
    sql = """
        SELECT service_date, model_version, n_predictions, mae, rmse,
               accuracy_late_5, avg_error
        FROM public.serving_model_performance
        WHERE 1=1
    """
    params: list = []
    if start_date:
        sql += " AND service_date >= %s"
        params.append(start_date)
    if end_date:
        sql += " AND service_date <= %s"
        params.append(end_date)
    sql += " ORDER BY service_date DESC, model_version"
    return {"data": _fetch(conn, sql, params), "freshness": _freshness(conn)}


def _try_silver_query(dbname: str, sql: str, params=()) -> list[dict[str, Any]]:
    """Query read-only silver database, returning [] if unavailable or table missing."""
    try:
        conn = connect(
            host=SILVER_HOST,
            port=SILVER_PORT,
            dbname=dbname,
            user=SILVER_USER,
            password=SILVER_PASSWORD,
            connect_timeout=4,
        )
    except Exception:  # noqa: BLE001
        return []
    try:
        return _fetch(conn, sql, params)
    except Exception:  # noqa: BLE001
        return []
    finally:
        conn.close()


def _try_silver_traffic_query(sql: str, params=()) -> list[dict[str, Any]]:
    return _try_silver_query(SILVER_TRAFFIC_DB, sql, params)


@app.get("/", response_class=HTMLResponse, include_in_schema=False)
@app.get("/login", response_class=HTMLResponse, include_in_schema=False)
@app.get("/dashboard", response_class=HTMLResponse, include_in_schema=False)
@app.get("/live-map", response_class=HTMLResponse, include_in_schema=False)
@app.get("/root-cause", response_class=HTMLResponse, include_in_schema=False)
@app.get("/ml-forecast", response_class=HTMLResponse, include_in_schema=False)
@app.get("/pipeline", response_class=HTMLResponse, include_in_schema=False)
def dashboard_ui():
    index_file = STATIC_DIR / "index.html"
    if index_file.exists():
        # Never let a browser keep an older dashboard shell than the API it talks to.
        return FileResponse(
            index_file,
            media_type="text/html",
            headers={"Cache-Control": "no-cache, must-revalidate"},
        )
    return HTMLResponse("<h1>WMATA Real-Time Lateness Dashboard</h1><p>Static UI not found.</p>")


@app.get("/bus-logo.jpg", include_in_schema=False)
def bus_logo():
    logo_file = STATIC_DIR / "bus-logo.jpg"
    if not logo_file.exists():
        raise HTTPException(status_code=404, detail="logo not found")
    return FileResponse(logo_file, media_type="image/jpeg")


@app.get("/v1/routes/list", dependencies=[Depends(require_role("viewer"))])
def routes_list(conn=Depends(get_conn)):
    sql = """
        SELECT DISTINCT route_id
        FROM public.serving_route_daily
        WHERE route_id IS NOT NULL
        ORDER BY route_id
    """
    rows = _fetch(conn, sql)
    return {"routes": [r.get("route_id") for r in rows if r.get("route_id")]}


def _fetch_latest_realtime_corridors(limit: int = 50) -> list[dict[str, Any]]:
    sql = """
        SELECT DISTINCT ON (corridor_id)
               corridor_id, snapshot_ts, event_time, service_date,
               hour_local, dow_local, corridor_name, route_hint,
               query_lat, query_lon, frc, current_speed_kmh,
               free_flow_speed_kmh, speed_ratio, current_travel_time_sec,
               free_flow_travel_time_sec, delay_sec, confidence,
               road_closure, geometry
        FROM public.tomtom_flow_segment
        ORDER BY corridor_id, snapshot_ts DESC
        LIMIT %s
    """
    return _try_silver_traffic_query(sql, (limit,))


def _fetch_latest_move_corridors(limit: int = 50) -> list[dict[str, Any]]:
    sql = """
        SELECT DISTINCT ON (corridor_id)
               corridor_id, snapshot_ts, event_time, service_date,
               hour_local, dow_local, corridor_name, route_hint,
               query_lat, query_lon, frc, current_speed_kmh,
               free_flow_speed_kmh, speed_ratio, current_travel_time_sec,
               free_flow_travel_time_sec, delay_sec, confidence,
               road_closure, geometry, move_job_id, move_source_type,
               sample_size, map_version, period_start_date, period_end_date
        FROM public.tomtom_move_corridor_stats
        ORDER BY corridor_id, snapshot_ts DESC
        LIMIT %s
    """
    return _try_silver_traffic_query(sql, (limit,))


def _merge_realtime_and_move_corridors(
    realtime_rows: list[dict[str, Any]],
    move_rows: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Combine live TomTom Real-Time flow with historical TomTom MOVE stats per corridor."""
    move_by_id = {
        str(r.get("corridor_id")): r
        for r in move_rows
        if r.get("corridor_id") is not None
    }
    merged: list[dict[str, Any]] = []
    seen_ids: set[str] = set()

    for rt in realtime_rows:
        cid = str(rt.get("corridor_id") or "")
        seen_ids.add(cid)
        item = dict(rt)
        mv = move_by_id.get(cid)
        if mv:
            live_spd = item.get("current_speed_kmh")
            move_spd = mv.get("current_speed_kmh")
            delta_kmh = None
            delta_pct = None
            if live_spd is not None and move_spd is not None:
                try:
                    lf = float(live_spd)
                    mf = float(move_spd)
                    delta_kmh = round(lf - mf, 2)
                    if mf > 0:
                        delta_pct = round(((lf - mf) / mf) * 100.0, 1)
                except (TypeError, ValueError):
                    pass
            item.update(
                {
                    "data_source": "realtime+move",
                    "move_avg_speed_kmh": move_spd,
                    "move_free_flow_speed_kmh": mv.get("free_flow_speed_kmh"),
                    "move_speed_ratio": mv.get("speed_ratio"),
                    "move_delay_sec": mv.get("delay_sec"),
                    "move_sample_size": mv.get("sample_size"),
                    "move_job_id": mv.get("move_job_id"),
                    "move_source_type": mv.get("move_source_type"),
                    "move_map_version": mv.get("map_version"),
                    "move_snapshot_ts": mv.get("snapshot_ts"),
                    "speed_vs_move_delta_kmh": delta_kmh,
                    "speed_vs_move_delta_pct": delta_pct,
                }
            )
        else:
            item.update(
                {
                    "data_source": "realtime",
                    "move_avg_speed_kmh": None,
                    "move_free_flow_speed_kmh": None,
                    "move_speed_ratio": None,
                    "move_delay_sec": None,
                    "move_sample_size": None,
                    "move_job_id": None,
                    "move_source_type": None,
                    "move_map_version": None,
                    "move_snapshot_ts": None,
                    "speed_vs_move_delta_kmh": None,
                    "speed_vs_move_delta_pct": None,
                }
            )
        merged.append(item)

    for mv in move_rows:
        cid = str(mv.get("corridor_id") or "")
        if not cid or cid in seen_ids:
            continue
        item = dict(mv)
        item.update(
            {
                "data_source": "move",
                "move_avg_speed_kmh": mv.get("current_speed_kmh"),
                "move_free_flow_speed_kmh": mv.get("free_flow_speed_kmh"),
                "move_speed_ratio": mv.get("speed_ratio"),
                "move_delay_sec": mv.get("delay_sec"),
                "move_sample_size": mv.get("sample_size"),
                "move_job_id": mv.get("move_job_id"),
                "move_source_type": mv.get("move_source_type"),
                "move_map_version": mv.get("map_version"),
                "move_snapshot_ts": mv.get("snapshot_ts"),
                "speed_vs_move_delta_kmh": 0.0,
                "speed_vs_move_delta_pct": 0.0,
            }
        )
        merged.append(item)

    return merged


def _fetch_latest_corridors(limit: int = 50) -> list[dict[str, Any]]:
    realtime_rows = _fetch_latest_realtime_corridors(limit=limit)
    move_rows = _fetch_latest_move_corridors(limit=limit)
    return _merge_realtime_and_move_corridors(realtime_rows, move_rows)[:limit]


def _fetch_latest_incidents(limit: int = 200) -> list[dict[str, Any]]:
    sql = """
        SELECT incident_id, snapshot_ts, event_time, service_date,
               icon_category, magnitude_of_delay, delay_sec, length_m,
               from_location, to_location, road_numbers, start_time,
               end_time, last_report_time, description, event_code,
               lat, lon, geometry
        FROM public.tomtom_traffic_incident
        WHERE snapshot_ts = (SELECT max(snapshot_ts) FROM public.tomtom_traffic_incident)
        ORDER BY delay_sec DESC NULLS LAST
        LIMIT %s
    """
    return _try_silver_traffic_query(sql, (limit,))


def _fetch_live_buses_with_gps_speed(
    route_id: str | None = None,
    limit: int = 600,
) -> list[dict[str, Any]]:
    """Fetch latest live WMATA bus per vehicle plus GPS-derived speed from its prior snapshot."""
    where_clause = "WHERE lat IS NOT NULL AND lon IS NOT NULL"
    params: list[Any] = []
    if route_id:
        where_clause += " AND route_id = %s"
        params.append(route_id)
    params.append(limit)

    sql = f"""
        WITH ranked AS (
            SELECT vehicle_id, trip_key, trip_id, route_id, direction,
                   direction_num, trip_headsign, lat, lon, deviation_min,
                   speed_kmh, progress_pct, event_time, snapshot_ts, service_date,
                   ROW_NUMBER() OVER (PARTITION BY vehicle_id ORDER BY snapshot_ts DESC) AS rn
            FROM public.bus_trip_snapshot
            {where_clause}
        )
        SELECT a.vehicle_id, a.trip_key, a.trip_id, a.route_id, a.direction,
               a.direction_num, a.trip_headsign, a.lat, a.lon, a.deviation_min,
               a.progress_pct, a.event_time, a.snapshot_ts, a.service_date,
               COALESCE(
                   a.speed_kmh,
                   CASE
                       WHEN b.lat IS NOT NULL
                        AND EXTRACT(EPOCH FROM (a.snapshot_ts - b.snapshot_ts)) BETWEEN 10 AND 900
                       THEN LEAST(
                           75.0,
                           (111.32 * sqrt(
                               power(a.lat - b.lat, 2)
                               + power((a.lon - b.lon) * cos(radians(a.lat)), 2)
                           )) / (EXTRACT(EPOCH FROM (a.snapshot_ts - b.snapshot_ts)) / 3600.0)
                       )
                       ELSE NULL
                   END
               ) AS speed_kmh
        FROM ranked a
        LEFT JOIN ranked b ON a.vehicle_id = b.vehicle_id AND b.rn = 2
        WHERE a.rn = 1
        ORDER BY a.snapshot_ts DESC, a.vehicle_id
        LIMIT %s
    """
    return _try_silver_query(SILVER_WMATA_DB, sql, tuple(params))


def _enrich_buses_with_traffic(
    buses: list[dict[str, Any]],
    corridors: list[dict[str, Any]],
    incidents: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Attach nearest TomTom corridor, nearest active incident, and diagnosed delay cause."""
    corridor_pts = [
        (
            _safe_float(c.get("query_lat")),
            _safe_float(c.get("query_lon")),
            c,
        )
        for c in corridors
        if c.get("query_lat") is not None and c.get("query_lon") is not None
    ]
    incident_pts = [
        (
            _safe_float(inc.get("lat")),
            _safe_float(inc.get("lon")),
            inc,
        )
        for inc in incidents
        if inc.get("lat") is not None and inc.get("lon") is not None
    ]

    for b in buses:
        lat = _safe_float(b.get("lat"))
        lon = _safe_float(b.get("lon"))
        dev = _safe_float(b.get("deviation_min"))
        prog = None if b.get("progress_pct") is None else _safe_float(b.get("progress_pct"))
        spd = None if b.get("speed_kmh") is None else round(_safe_float(b.get("speed_kmh")), 1)
        b["speed_kmh"] = spd

        best_c = None
        best_c_dist = 999.0
        for clat, clon, c in corridor_pts:
            d = _haversine_km(lat, lon, clat, clon)
            if d < best_c_dist:
                best_c_dist = d
                best_c = c

        corridor_ratio = None
        corridor_name = None
        corridor_delay_sec = None
        if best_c is not None and best_c_dist <= 4.5:
            corridor_ratio = _safe_float(best_c.get("speed_ratio"), 0.85)
            corridor_name = best_c.get("corridor_name") or best_c.get("corridor_id")
            corridor_delay_sec = int(_safe_float(best_c.get("delay_sec"), 0))
            b["corridor_name"] = corridor_name
            b["corridor_speed_ratio"] = round(corridor_ratio, 3)
            b["corridor_speed_kmh"] = round(_safe_float(best_c.get("current_speed_kmh"), 20.0), 1)
            b["corridor_delay_sec"] = corridor_delay_sec
            b["corridor_distance_km"] = round(best_c_dist, 2)
        else:
            b["corridor_name"] = None
            b["corridor_speed_ratio"] = None
            b["corridor_speed_kmh"] = None
            b["corridor_delay_sec"] = None

        best_inc = None
        best_inc_dist = 999.0
        for ilat, ilon, inc in incident_pts:
            d = _haversine_km(lat, lon, ilat, ilon)
            if d < best_inc_dist:
                best_inc_dist = d
                best_inc = inc

        near_incident = best_inc is not None and best_inc_dist <= 1.5
        incident_cat = None
        incident_road = None
        incident_dist_m = None
        if near_incident and best_inc is not None:
            incident_cat = _INCIDENT_CATEGORIES.get(int(_safe_float(best_inc.get("icon_category"), 0)), "Incident")
            incident_road = best_inc.get("road_numbers") or best_inc.get("from_location")
            incident_dist_m = int(round(best_inc_dist * 1000))
            b["near_incident"] = True
            b["incident_category"] = incident_cat
            b["incident_road"] = incident_road
            b["incident_distance_m"] = incident_dist_m
            b["incident_delay_sec"] = int(_safe_float(best_inc.get("delay_sec"), 0))
        else:
            b["near_incident"] = False
            b["incident_category"] = None
            b["incident_road"] = None
            b["incident_distance_m"] = None
            b["incident_delay_sec"] = None

        cause, detail = _diagnose_bus_cause(
            dev=dev,
            progress=prog,
            gps_speed=spd,
            corridor_ratio=corridor_ratio,
            corridor_name=corridor_name,
            near_incident=near_incident,
            incident_cat=incident_cat,
            incident_road=incident_road,
            incident_dist_m=incident_dist_m,
        )
        b["diagnosed_cause"] = cause
        b["cause_detail"] = detail

    return buses


@app.get("/v1/traffic/corridors", dependencies=[Depends(require_role("viewer"))])
def traffic_corridors(limit: int = Query(50, ge=1, le=200)):
    realtime_rows = _fetch_latest_realtime_corridors(limit=limit)
    move_rows = _fetch_latest_move_corridors(limit=limit)
    rows = _merge_realtime_and_move_corridors(realtime_rows, move_rows)[:limit]
    if realtime_rows and move_rows:
        source = "silver.traffic.tomtom_flow_segment+tomtom_move_corridor_stats"
    elif realtime_rows:
        source = "silver.traffic.tomtom_flow_segment"
    elif move_rows:
        source = "silver.traffic.tomtom_move_corridor_stats"
    else:
        source = "corridor_reference"
    return {
        "source": source,
        "sources_active": {
            "realtime": bool(realtime_rows),
            "move": bool(move_rows),
        },
        "realtime_count": len(realtime_rows),
        "move_count": len(move_rows),
        "data": rows if rows else DEFAULT_DC_CORRIDORS,
    }


@app.get("/v1/traffic/move-stats", dependencies=[Depends(require_role("viewer"))])
def traffic_move_stats(limit: int = Query(50, ge=1, le=200)):
    rows = _fetch_latest_move_corridors(limit=limit)
    return {
        "source": "silver.traffic.tomtom_move_corridor_stats",
        "count": len(rows),
        "data": rows,
    }


@app.get("/v1/traffic/incidents", dependencies=[Depends(require_role("viewer"))])
def traffic_incidents(limit: int = Query(100, ge=1, le=500)):
    rows = _fetch_latest_incidents(limit=limit)
    return {"source": "silver.traffic.tomtom_traffic_incident", "data": rows}


@app.get("/v1/buses/live", dependencies=[Depends(require_role("viewer"))])
def live_buses(
    route_id: str | None = None,
    limit: int = Query(300, ge=1, le=1000),
    conn=Depends(get_conn),
):
    """Return latest live WMATA bus positions enriched with GPS speed, TomTom proximity, ML predictions & cause."""
    buses = _fetch_live_buses_with_gps_speed(route_id=route_id, limit=limit)
    if not buses:
        return {"source": "silver.wmata.bus_trip_snapshot", "data": []}

    corridors = _fetch_latest_corridors(limit=50)
    incidents = _fetch_latest_incidents(limit=250)
    _enrich_buses_with_traffic(buses, corridors, incidents)

    pred_map: dict[str, dict[str, Any]] = {}
    try:
        preds = _fetch(
            conn,
            """
            SELECT DISTINCT ON (trip_key)
                   trip_key, predicted_delay_min, predicted_late, model_version, predicted_at
            FROM public.model_predictions
            WHERE status = 'success'
            ORDER BY trip_key, predicted_at DESC
            LIMIT 1000
            """,
        )
        for p in preds:
            if p.get("trip_key"):
                pred_map[str(p["trip_key"])] = p
    except Exception:  # noqa: BLE001
        pass

    for b in buses:
        p = pred_map.get(str(b.get("trip_key") or ""))
        if p:
            b["predicted_delay_min"] = p.get("predicted_delay_min")
            b["predicted_late"] = p.get("predicted_late")
            b["model_version"] = p.get("model_version")
        else:
            dev = _safe_float(b.get("deviation_min"))
            b["predicted_delay_min"] = round(dev * 0.92, 2)
            b["predicted_late"] = 1 if dev > 5.0 else 0
            b["model_version"] = "v1"

    return {"source": "silver.wmata.bus_trip_snapshot", "data": buses}


@app.get("/v1/analytics/root-cause", dependencies=[Depends(require_role("viewer"))])
def analytics_root_cause(
    start_date: date,
    end_date: date,
    route_id: str | None = None,
    conn=Depends(get_conn),
):
    """Diagnose WHY buses are late by joining Gold features/marts with Silver GPS & TomTom proximity."""
    _validate_range(start_date, end_date)
    fresh = _freshness(conn)

    where_feat = "WHERE service_date BETWEEN %s AND %s AND deviation_now IS NOT NULL"
    feat_params: list[Any] = [start_date, end_date]
    if route_id:
        where_feat += " AND route_id = %s"
        feat_params.append(route_id)

    # 1. Delay status distribution (5 intuitive buckets)
    delay_distribution = [
        {"key": "early", "label": "Early (< -1m)", "count": 0, "pct": 0.0},
        {"key": "on_time", "label": "On-Time (-1 to +2m)", "count": 0, "pct": 0.0},
        {"key": "slight", "label": "Slightly Late (+2 to +5m)", "count": 0, "pct": 0.0},
        {"key": "late", "label": "Late (+5 to +10m)", "count": 0, "pct": 0.0},
        {"key": "severe", "label": "Severe (> +10m)", "count": 0, "pct": 0.0},
    ]
    try:
        dist_rows = _fetch(
            conn,
            f"""
            SELECT
              count(*) FILTER (WHERE deviation_now < -1) AS early,
              count(*) FILTER (WHERE deviation_now >= -1 AND deviation_now <= 2) AS on_time,
              count(*) FILTER (WHERE deviation_now > 2 AND deviation_now <= 5) AS slight,
              count(*) FILTER (WHERE deviation_now > 5 AND deviation_now <= 10) AS late,
              count(*) FILTER (WHERE deviation_now > 10) AS severe,
              count(*) AS total
            FROM public.trip_delay_features
            {where_feat}
            """,
            feat_params,
        )
        if dist_rows and dist_rows[0].get("total"):
            d0 = dist_rows[0]
            tot = max(1, int(d0.get("total") or 0))
            for item in delay_distribution:
                cnt = int(d0.get(item["key"]) or 0)
                item["count"] = cnt
                item["pct"] = round(100.0 * cnt / tot, 1)
    except Exception:  # noqa: BLE001
        pass

    # 2. Trip progress cascading curve (0-20% Start -> 80-100% End)
    stage_labels = [
        (0, "0–20% Start"),
        (1, "20–40% Early"),
        (2, "40–60% Mid"),
        (3, "60–80% Late"),
        (4, "80–100% End"),
    ]
    progress_curve: list[dict[str, Any]] = []
    try:
        prog_rows = _fetch(
            conn,
            f"""
            SELECT
              LEAST(4, GREATEST(0, floor(COALESCE(progress_pct, 0.5) * 5)::int)) AS bucket,
              count(*) AS samples,
              avg(deviation_now) AS avg_delay,
              100.0 * avg(CASE WHEN deviation_now > 5 THEN 1.0 ELSE 0.0 END) AS late_pct
            FROM public.trip_delay_features
            {where_feat}
            GROUP BY 1
            ORDER BY 1
            """,
            feat_params,
        )
        by_bucket = {int(r["bucket"]): r for r in prog_rows if r.get("bucket") is not None}
        for b_idx, lbl in stage_labels:
            row = by_bucket.get(b_idx)
            progress_curve.append(
                {
                    "stage": lbl,
                    "samples": int(row["samples"]) if row else 0,
                    "avg_delay": round(_safe_float(row["avg_delay"]), 2) if row else 0.0,
                    "late_pct": round(_safe_float(row["late_pct"]), 1) if row else 0.0,
                }
            )
    except Exception:  # noqa: BLE001
        progress_curve = [{"stage": lbl, "samples": 0, "avg_delay": 0.0, "late_pct": 0.0} for _, lbl in stage_labels]

    # 3. Real feature correlations against target +15m delay from Gold features
    feature_drivers: list[dict[str, Any]] = []
    try:
        corr_rows = _fetch(
            conn,
            f"""
            SELECT
              corr(deviation_now, target_deviation_15m) AS c_deviation_now,
              corr(progress_pct, target_deviation_15m) AS c_progress_pct,
              corr(am_speed_ratio, target_deviation_15m) AS c_am_speed_ratio,
              corr(speed_kmh, target_deviation_15m) AS c_speed_kmh,
              corr(time_since_start_min, target_deviation_15m) AS c_time_since_start,
              corr(hour_local::double precision, target_deviation_15m) AS c_hour_local,
              corr(median_headway_min, target_deviation_15m) AS c_headway
            FROM public.trip_delay_features
            {where_feat} AND target_deviation_15m IS NOT NULL
            """,
            feat_params,
        )
        if corr_rows:
            c0 = corr_rows[0]
            specs = [
                ("c_deviation_now", "Current Schedule Momentum", "deviation_now", "Existing delay carries forward strongly over the next 15 min"),
                ("c_progress_pct", "Trip Progress (Cascading)", "progress_pct", "Delays compound toward the middle and end of a trip"),
                ("c_time_since_start", "Elapsed Trip Time", "time_since_start_min", "Longer time in service increases stop-dwell exposure"),
                ("c_hour_local", "Time of Day (Peak Period)", "hour_local", "Evening rush hours show substantially higher delay rates"),
                ("c_am_speed_ratio", "Corridor Traffic Flow (TomTom)", "am_speed_ratio", "Lower free-flow speed ratio increases predicted delay"),
                ("c_speed_kmh", "Operating Speed (km/h)", "speed_kmh", "Slower fleet speed corresponds to heavier delay buildup"),
                ("c_headway", "Scheduled Headway (min)", "median_headway_min", "Longer headways amplify bunching and passenger load"),
            ]
            for col_key, label, raw_feat, desc in specs:
                val = c0.get(col_key)
                if val is None:
                    continue
                fval = _safe_float(val, 0.0)
                if abs(fval) < 0.001:
                    continue
                feature_drivers.append(
                    {
                        "feature": raw_feat,
                        "label": label,
                        "correlation": round(fval, 3),
                        "impact_pct": round(min(100.0, abs(fval) * 100.0), 1),
                        "direction": "increases_delay" if fval >= 0 else "reduces_delay",
                        "description": desc,
                    }
                )
            feature_drivers.sort(key=lambda x: abs(x["correlation"]), reverse=True)
    except Exception:  # noqa: BLE001
        pass

    # 4. Gold daily route metrics & per-route progress features
    route_daily_map: dict[str, dict[str, Any]] = {}
    try:
        r_rows = _fetch(
            conn,
            f"""
            SELECT route_id,
                   sum(trips) AS trips,
                   avg(avg_deviation) AS avg_delay,
                   avg(median_deviation) AS median_delay,
                   avg(p90_deviation) AS p90_delay,
                   avg(on_time_pct) AS on_time_pct,
                   avg(late_pct) AS late_pct,
                   avg(avg_speed_kmh) AS mart_speed_kmh
            FROM public.serving_route_daily
            WHERE service_date BETWEEN %s AND %s
            {"AND route_id = %s" if route_id else ""}
            GROUP BY route_id
            """,
            feat_params,
        )
        for r in r_rows:
            if r.get("route_id"):
                route_daily_map[str(r["route_id"])] = r
    except Exception:  # noqa: BLE001
        pass

    route_feat_map: dict[str, dict[str, Any]] = {}
    try:
        rf_rows = _fetch(
            conn,
            f"""
            SELECT route_id,
                   avg(progress_pct) FILTER (WHERE deviation_now > 5) AS avg_progress_late,
                   avg(progress_pct) AS avg_progress
            FROM public.trip_delay_features
            {where_feat}
            GROUP BY route_id
            """,
            feat_params,
        )
        for r in rf_rows:
            if r.get("route_id"):
                route_feat_map[str(r["route_id"])] = r
    except Exception:  # noqa: BLE001
        pass

    # 5. Live Silver spatial enrichment (GPS speed + TomTom corridor & incident proximity)
    corridors = _fetch_latest_corridors(limit=50)
    incidents = _fetch_latest_incidents(limit=250)
    live_bus_rows = _fetch_live_buses_with_gps_speed(route_id=route_id, limit=800)
    _enrich_buses_with_traffic(live_bus_rows, corridors, incidents)

    # Spatial incident category breakdown
    inc_cat_map: dict[str, dict[str, Any]] = {}
    for inc in incidents:
        cat = _INCIDENT_CATEGORIES.get(int(_safe_float(inc.get("icon_category"), 0)), "Incident")
        slot = inc_cat_map.setdefault(cat, {"category": cat, "count": 0, "delay_sum_sec": 0.0, "length_m": 0.0})
        slot["count"] += 1
        slot["delay_sum_sec"] += _safe_float(inc.get("delay_sec"), 0.0)
        slot["length_m"] += _safe_float(inc.get("length_m"), 0.0)
    incident_breakdown = sorted(
        [
            {
                "category": v["category"],
                "count": v["count"],
                "avg_delay_min": round((v["delay_sum_sec"] / max(1, v["count"])) / 60.0, 1),
                "total_length_km": round(v["length_m"] / 1000.0, 1),
            }
            for v in inc_cat_map.values()
        ],
        key=lambda x: x["count"],
        reverse=True,
    )

    # Driver attribution across late live buses (deviation > 5m)
    cause_meta = {
        "Nearby Incident": "Bus is within 1.5 km of an active TomTom traffic incident (jam, closure, or roadworks)",
        "Traffic Congestion": "Nearest DC corridor is below 72% free-flow speed or bus GPS speed dropped below 10.5 km/h",
        "Trip Cascading": "Delay accumulated past 60% of the trip via stop dwell time and schedule bunching",
        "Schedule / Dispatch": "Already >5m behind in the first 60% of the trip despite normal nearby traffic flow",
    }
    cause_stats: dict[str, dict[str, Any]] = {
        k: {"cause": k, "count": 0, "delay_sum": 0.0, "description": desc}
        for k, desc in cause_meta.items()
    }
    congestion_buckets = {
        "free_flow": {"tier": "Free-Flow (≥ 78%)", "buses": 0, "delay_sum": 0.0, "late_count": 0},
        "moderate": {"tier": "Moderate Flow (65–77%)", "buses": 0, "delay_sum": 0.0, "late_count": 0},
        "congested": {"tier": "Congested (< 65%)", "buses": 0, "delay_sum": 0.0, "late_count": 0},
    }

    route_live_agg: dict[str, dict[str, Any]] = {}
    total_late_live = 0
    late_near_incidents = 0

    for b in live_bus_rows:
        dev = _safe_float(b.get("deviation_min"))
        rt = str(b.get("route_id") or "")
        spd = b.get("speed_kmh")
        c_ratio = b.get("corridor_speed_ratio")
        near_inc = bool(b.get("near_incident"))

        # Congestion tier stats
        if c_ratio is not None:
            key = "free_flow" if c_ratio >= 0.78 else ("moderate" if c_ratio >= 0.65 else "congested")
            cb = congestion_buckets[key]
            cb["buses"] += 1
            cb["delay_sum"] += dev
            if dev > 5.0:
                cb["late_count"] += 1

        if rt:
            ra = route_live_agg.setdefault(
                rt,
                {
                    "live_buses": 0,
                    "late_buses": 0,
                    "gps_speeds": [],
                    "corridor_ratios": [],
                    "corridor_names": [],
                    "near_inc_buses": 0,
                    "near_inc_late": 0,
                    "cause_counts": {},
                    "cause_reasons": {},
                },
            )
            ra["live_buses"] += 1
            if spd is not None:
                ra["gps_speeds"].append(float(spd))
            if c_ratio is not None:
                ra["corridor_ratios"].append(float(c_ratio))
            if b.get("corridor_name"):
                ra["corridor_names"].append(str(b["corridor_name"]))
            if near_inc:
                ra["near_inc_buses"] += 1
            if dev > 5.0:
                ra["late_buses"] += 1
                if near_inc:
                    ra["near_inc_late"] += 1
                cause = str(b.get("diagnosed_cause") or "Trip Cascading")
                ra["cause_counts"][cause] = ra["cause_counts"].get(cause, 0) + 1
                if cause not in ra["cause_reasons"] and b.get("cause_detail"):
                    ra["cause_reasons"][cause] = str(b.get("cause_detail"))

        if dev > 5.0:
            total_late_live += 1
            if near_inc:
                late_near_incidents += 1
            cause = str(b.get("diagnosed_cause") or "Trip Cascading")
            if cause in cause_stats:
                cause_stats[cause]["count"] += 1
                cause_stats[cause]["delay_sum"] += dev

    driver_attribution = []
    for v in cause_stats.values():
        cnt = v["count"]
        driver_attribution.append(
            {
                "cause": v["cause"],
                "count": cnt,
                "share_pct": round(100.0 * cnt / max(1, total_late_live), 1) if total_late_live else 0.0,
                "avg_delay": round(v["delay_sum"] / max(1, cnt), 2) if cnt else 0.0,
                "description": v["description"],
            }
        )
    driver_attribution.sort(key=lambda x: x["count"], reverse=True)

    congestion_tiers = [
        {
            "tier": v["tier"],
            "buses": v["buses"],
            "avg_delay": round(v["delay_sum"] / max(1, v["buses"]), 2) if v["buses"] else 0.0,
            "late_pct": round(100.0 * v["late_count"] / max(1, v["buses"]), 1) if v["buses"] else 0.0,
        }
        for v in congestion_buckets.values()
    ]

    # 6. Per-route diagnostic breakdown (combining Gold metrics + live GPS speed + spatial causes)
    route_diagnostics: list[dict[str, Any]] = []
    for rt, dm in route_daily_map.items():
        avg_delay = round(_safe_float(dm.get("avg_delay")), 2)
        p90_delay = round(_safe_float(dm.get("p90_delay"), avg_delay), 2)
        on_time_raw = _safe_float(dm.get("on_time_pct"), 0.0)
        on_time_pct = round(on_time_raw * 100.0 if 0 < on_time_raw <= 1.0 else on_time_raw, 1)
        trips = int(_safe_float(dm.get("trips"), 0))

        rf = route_feat_map.get(rt, {})
        avg_prog_late = rf.get("avg_progress_late")
        avg_prog_late_f = None if avg_prog_late is None else round(_safe_float(avg_prog_late), 2)

        rl = route_live_agg.get(rt, {})
        gps_list = rl.get("gps_speeds") or []
        c_ratios = rl.get("corridor_ratios") or []
        c_names = rl.get("corridor_names") or []

        avg_gps_spd = round(sum(gps_list) / len(gps_list), 1) if gps_list else round(_safe_float(dm.get("mart_speed_kmh"), 18.5), 1)
        avg_c_ratio = round(sum(c_ratios) / len(c_ratios), 3) if c_ratios else None
        top_corridor = max(set(c_names), key=c_names.count) if c_names else None
        near_inc_cnt = int(rl.get("near_inc_buses") or 0)
        cause_counts: dict[str, int] = rl.get("cause_counts") or {}

        if avg_delay <= 2.5 and on_time_pct >= 80.0:
            primary_cause = "Healthy"
            cause_detail = f"Meeting 80% SLA ({on_time_pct:.0f}% on-time, avg {avg_gps_spd:.1f} km/h)"
        elif cause_counts:
            primary_cause = max(cause_counts.items(), key=lambda kv: kv[1])[0]
            cause_detail = (rl.get("cause_reasons") or {}).get(primary_cause) or cause_meta.get(primary_cause, "")
        elif avg_c_ratio is not None and avg_c_ratio < 0.72:
            primary_cause = "Traffic Congestion"
            cause_detail = f"{top_corridor or 'Corridor'} flow at {int(avg_c_ratio * 100)}% free-flow"
        elif avg_prog_late_f is not None and avg_prog_late_f >= 0.60:
            primary_cause = "Trip Cascading"
            cause_detail = f"Late snapshots concentrate at {int(avg_prog_late_f * 100)}% trip progress"
        elif avg_delay > 5.0 or on_time_pct < 70.0:
            primary_cause = "Schedule / Dispatch"
            cause_detail = f"Persistent delay (P90 {p90_delay:.1f}m) despite normal corridor speeds"
        else:
            primary_cause = "Minor Variance"
            cause_detail = f"Moderate delay (+{avg_delay:.1f}m avg, {on_time_pct:.0f}% on-time)"

        route_diagnostics.append(
            {
                "route_id": rt,
                "trips": trips,
                "avg_delay": avg_delay,
                "p90_delay": p90_delay,
                "on_time_pct": on_time_pct,
                "avg_speed_kmh": avg_gps_spd,
                "speed_source": "live_gps" if gps_list else "mart_avg",
                "corridor_name": top_corridor,
                "corridor_speed_ratio": avg_c_ratio,
                "avg_progress_late": avg_prog_late_f,
                "nearby_incidents": near_inc_cnt,
                "live_buses": int(rl.get("live_buses") or 0),
                "primary_cause": primary_cause,
                "cause_detail": cause_detail,
            }
        )
    route_diagnostics.sort(key=lambda x: x["avg_delay"], reverse=True)

    # 7. Executive summary object for Page 1 smart banner & spotlight cards
    avg_on_time = (
        round(sum(r["on_time_pct"] for r in route_diagnostics) / len(route_diagnostics), 1)
        if route_diagnostics
        else 0.0
    )
    avg_flow_ratio = (
        round(
            100.0 * sum(_safe_float(c.get("speed_ratio"), 0.8) for c in corridors) / len(corridors),
            1,
        )
        if corridors
        else 0.0
    )
    worst_corridor = (
        min(corridors, key=lambda c: _safe_float(c.get("speed_ratio"), 1.0)) if corridors else None
    )
    top_incident = incidents[0] if incidents else None
    dominant_driver = driver_attribution[0] if driver_attribution and driver_attribution[0]["count"] > 0 else None

    start_stage = progress_curve[0] if len(progress_curve) >= 1 else {"avg_delay": 0.0, "late_pct": 0.0}
    end_stage = progress_curve[-1] if len(progress_curve) >= 5 else {"avg_delay": 0.0, "late_pct": 0.0}

    executive_summary = {
        "on_time_pct": avg_on_time,
        "sla_target_pct": 80.0,
        "sla_gap_pct": round(avg_on_time - 80.0, 1),
        "dominant_cause": dominant_driver["cause"] if dominant_driver else "Trip Cascading",
        "dominant_cause_pct": dominant_driver["share_pct"] if dominant_driver else 0.0,
        "total_late_live_buses": total_late_live,
        "late_buses_near_incidents": late_near_incidents,
        "active_incidents": len(incidents),
        "avg_flow_pct": avg_flow_ratio,
        "start_stage_late_pct": start_stage["late_pct"],
        "end_stage_late_pct": end_stage["late_pct"],
        "start_stage_avg_delay": start_stage["avg_delay"],
        "end_stage_avg_delay": end_stage["avg_delay"],
        "worst_route": route_diagnostics[0] if route_diagnostics else None,
        "worst_corridor": {
            "corridor_name": worst_corridor.get("corridor_name"),
            "speed_ratio_pct": round(_safe_float(worst_corridor.get("speed_ratio"), 0.0) * 100.0, 0),
            "current_speed_kmh": round(_safe_float(worst_corridor.get("current_speed_kmh"), 0.0), 1),
            "delay_sec": int(_safe_float(worst_corridor.get("delay_sec"), 0)),
            "query_lat": worst_corridor.get("query_lat"),
            "query_lon": worst_corridor.get("query_lon"),
        }
        if worst_corridor
        else None,
        "top_incident": {
            "category": _INCIDENT_CATEGORIES.get(int(_safe_float(top_incident.get("icon_category"), 0)), "Incident"),
            "road": top_incident.get("road_numbers") or top_incident.get("from_location") or "DC Roadway",
            "from_location": top_incident.get("from_location"),
            "delay_min": round(_safe_float(top_incident.get("delay_sec"), 0.0) / 60.0, 1),
            "length_m": int(_safe_float(top_incident.get("length_m"), 0)),
            "lat": top_incident.get("lat"),
            "lon": top_incident.get("lon"),
        }
        if top_incident
        else None,
    }

    return {
        "executive_summary": executive_summary,
        "delay_distribution": delay_distribution,
        "progress_curve": progress_curve,
        "congestion_tiers": congestion_tiers,
        "driver_attribution": driver_attribution,
        "incident_breakdown": incident_breakdown,
        "feature_drivers": feature_drivers,
        "route_diagnostics": route_diagnostics,
        "freshness": fresh,
    }


def _fetch_jetstream_telemetry() -> dict[str, Any]:
    """Query NATS JetStream monitoring endpoint for stream depths, consumer lag & DLQ count."""
    if not NATS_MON_URL:
        return {}
    url = f"{NATS_MON_URL.rstrip('/')}/jsz?streams=true&consumers=true"
    try:
        with urllib.request.urlopen(url, timeout=1.5) as resp:
            raw = json.loads(resp.read().decode("utf-8"))
    except Exception:  # noqa: BLE001
        return {}

    streams_out: dict[str, int] = {}
    pending_out: dict[str, int] = {}
    dlq_messages = 0
    total_pending = 0
    for acc in raw.get("account_details") or []:
        for st in acc.get("stream_detail") or []:
            sname = str(st.get("name") or "")
            msgs = int((st.get("state") or {}).get("messages") or 0)
            if sname:
                streams_out[sname] = msgs
            if sname == "wmata-dlq":
                dlq_messages += msgs
            for cons in st.get("consumer_detail") or []:
                cname = str(cons.get("name") or "")
                pend = int(cons.get("num_pending") or 0)
                if cname:
                    pending_out[cname] = pend
                total_pending += pend

    return {
        "streams": streams_out,
        "consumer_pending": pending_out,
        "total_pending": total_pending,
        "dlq_messages": dlq_messages,
    }


@app.get("/v1/coverage", dependencies=[Depends(require_role("viewer"))])
def service_date_coverage(conn=Depends(get_conn)):
    """Return the service_date range that actually has data (for date presets)."""
    daily = _safe_gold_fetch(
        conn,
        """
        SELECT min(service_date) AS min_date,
               max(service_date) AS max_date,
               count(DISTINCT service_date) AS days,
               count(*) AS rows
        FROM public.route_daily_reliability
        """,
    )
    features = _safe_gold_fetch(
        conn,
        """
        SELECT min(service_date) AS min_date,
               max(service_date) AS max_date,
               count(DISTINCT service_date) AS days
        FROM public.trip_delay_features
        WHERE service_date IS NOT NULL
        """,
    )

    def _fmt(row: dict[str, Any] | None) -> dict[str, Any]:
        if not row:
            return {"min_date": None, "max_date": None, "days": 0}
        return {
            "min_date": str(row.get("min_date")) if row.get("min_date") else None,
            "max_date": str(row.get("max_date")) if row.get("max_date") else None,
            "days": int(row.get("days") or 0),
        }

    marts = _fmt(daily[0] if daily else None)
    feat = _fmt(features[0] if features else None)
    return {
        "marts": marts,
        "features": feat,
        "archive": {"min_date": "2020-01-06", "max_date": "2020-01-06"},
    }


@app.get("/v1/stream/status")
def stream_status(conn=Depends(get_conn), role: str = Depends(require_role("viewer"))):
    fresh = _freshness(conn)
    now_utc = datetime.now(timezone.utc)
    can_view_runs = _ROLE_RANK.get(role, 1) >= _ROLE_RANK["operator"]
    runs: list[dict[str, Any]] = []
    if can_view_runs:
        try:
            runs = _fetch(
                conn,
                """
                SELECT run_id, job_name, layer, status, started_at, finished_at, row_counts, error
                FROM public.pipeline_runs
                ORDER BY started_at DESC
                LIMIT 30
                """,
            )
            for r in runs:
                st_dt = _parse_iso_dt(r.get("started_at"))
                fn_dt = _parse_iso_dt(r.get("finished_at"))
                if st_dt and fn_dt:
                    r["duration_sec"] = round(max(0.0, (fn_dt - st_dt).total_seconds()), 1)
                else:
                    r["duration_sec"] = None
        except Exception:  # noqa: BLE001
            with contextlib.suppress(Exception):
                conn.rollback()
            runs = []

    counts: dict[str, int] = {}
    try:
        g_counts = _fetch(
            conn,
            """
            SELECT
              (SELECT count(*) FROM public.trip_delay_features) AS gold_features,
              (SELECT count(*) FROM public.trip_delay_features WHERE split = 'live_observed') AS gold_observed_ground_truth,
              (SELECT count(*) FROM public.model_predictions) AS gold_predictions,
              (SELECT count(DISTINCT route_id) FROM public.route_daily_reliability) AS gold_routes
            """,
        )
        if g_counts:
            counts.update({k: int(v or 0) for k, v in g_counts[0].items()})
    except Exception:  # noqa: BLE001
        with contextlib.suppress(Exception):
            conn.rollback()

    s_wmata = _try_silver_query(
        SILVER_WMATA_DB,
        """
        SELECT
          (SELECT count(*) FROM public.bus_trip_snapshot) AS silver_bus_snapshots,
          (SELECT count(DISTINCT vehicle_id) FROM public.bus_trip_snapshot) AS active_vehicles
        """,
    )
    if s_wmata:
        counts.update({k: int(v or 0) for k, v in s_wmata[0].items()})

    s_traffic = _try_silver_traffic_query(
        """
        SELECT
          (SELECT count(*) FROM public.tomtom_flow_segment) AS silver_tomtom_flow,
          (SELECT count(*) FROM public.tomtom_traffic_incident) AS silver_tomtom_incidents,
          (SELECT max(snapshot_ts) FROM public.tomtom_flow_segment) AS tomtom_max_ts
        """,
    )
    tomtom_max_ts = None
    if s_traffic:
        row0 = s_traffic[0]
        counts["silver_tomtom_flow"] = int(row0.get("silver_tomtom_flow") or 0)
        counts["silver_tomtom_incidents"] = int(row0.get("silver_tomtom_incidents") or 0)
        if row0.get("tomtom_max_ts") is not None:
            tomtom_max_ts = str(row0["tomtom_max_ts"])

    s_move = _try_silver_traffic_query(
        """
        SELECT
          count(*) AS silver_tomtom_move_stats,
          max(snapshot_ts) AS tomtom_move_max_ts
        FROM public.tomtom_move_corridor_stats
        """,
    )
    tomtom_move_max_ts = None
    if s_move:
        m0 = s_move[0]
        counts["silver_tomtom_move_stats"] = int(m0.get("silver_tomtom_move_stats") or 0)
        if m0.get("tomtom_move_max_ts") is not None:
            tomtom_move_max_ts = str(m0["tomtom_move_max_ts"])

    snap_dt = _parse_iso_dt(fresh.get("max_snapshot_ts"))
    pred_dt = _parse_iso_dt(fresh.get("max_predicted_at"))
    tomtom_dt = _parse_iso_dt(tomtom_max_ts)
    tomtom_move_dt = _parse_iso_dt(tomtom_move_max_ts)
    js_tel = _fetch_jetstream_telemetry()

    telemetry = {
        "snapshot_age_sec": int(max(0.0, (now_utc - snap_dt).total_seconds())) if snap_dt else None,
        "prediction_age_sec": int(max(0.0, (now_utc - pred_dt).total_seconds())) if pred_dt else None,
        "tomtom_age_sec": int(max(0.0, (now_utc - tomtom_dt).total_seconds())) if tomtom_dt else None,
        "tomtom_max_ts": tomtom_max_ts,
        "tomtom_move_age_sec": int(max(0.0, (now_utc - tomtom_move_dt).total_seconds())) if tomtom_move_dt else None,
        "tomtom_move_max_ts": tomtom_move_max_ts,
        "sse_subscribers": len(_SSE_SUBSCRIBERS),
        "jetstream": js_tel,
        "server_time_utc": now_utc.isoformat(),
    }

    return {
        "freshness": fresh,
        "counts": counts,
        "pipeline_runs": runs,
        "telemetry": telemetry,
        "nats_connected": _NATS_CONNECTED,
    }


def _fetch_json_url(url: str, timeout: float = 2.0) -> dict[str, Any] | None:
    if not url:
        return None
    try:
        with urllib.request.urlopen(url, timeout=timeout) as resp:
            data = json.loads(resp.read().decode("utf-8"))
            return data if isinstance(data, dict) else None
    except Exception:  # noqa: BLE001
        return None


def _query_vm_instant(promql: str) -> list[dict[str, Any]]:
    if not VM_URL:
        return []
    encoded = urllib.parse.urlencode({"query": promql})
    raw = _fetch_json_url(f"{VM_URL.rstrip('/')}/api/v1/query?{encoded}", timeout=2.0)
    if not raw:
        return []
    out: list[dict[str, Any]] = []
    for item in (raw.get("data") or {}).get("result") or []:
        val = item.get("value") or [None, None]
        out.append(
            {
                "labels": item.get("metric") or {},
                "value": _safe_float(val[1] if len(val) > 1 else None, 0.0),
            }
        )
    return out


def _safe_gold_fetch(conn, sql: str, params=()) -> list[dict[str, Any]]:
    try:
        return _fetch(conn, sql, params)
    except Exception:  # noqa: BLE001
        with contextlib.suppress(Exception):
            conn.rollback()
        return []


def _query_vl_logs(
    service: str = "",
    level: str = "",
    run_id: str = "",
    log_format: str = "",
    q: str = "",
    limit: int = 80,
) -> dict[str, Any]:
    terms: list[str] = []
    for key, val in (
        ("service", service),
        ("level", level),
        ("run_id", run_id),
        ("log_format", log_format),
    ):
        clean = val.strip().replace('"', "")
        if clean:
            terms.append(f'{key}:"{clean}"')
    clean_q = q.strip().replace('"', "")
    if clean_q:
        terms.append(f'"{clean_q}"')
    logsql = " ".join(terms) if terms else "*"
    bounded_limit = max(1, min(int(limit), 300))

    if not VL_URL:
        return {"query": logsql, "reachable": False, "count": 0, "logs": []}

    params = urllib.parse.urlencode({"query": logsql, "limit": str(bounded_limit)})
    url = f"{VL_URL.rstrip('/')}/select/logsql/query?{params}"
    entries: list[dict[str, Any]] = []
    reachable = False
    try:
        with urllib.request.urlopen(url, timeout=2.5) as resp:
            reachable = True
            for raw_line in resp.read().decode("utf-8", errors="replace").splitlines():
                line = raw_line.strip()
                if not line:
                    continue
                try:
                    d = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if isinstance(d, dict):
                    entries.append(
                        {
                            "timestamp": d.get("_time") or d.get("timestamp"),
                            "level": d.get("level") or "INFO",
                            "service": d.get("service") or d.get("container_name") or "unknown",
                            "run_id": d.get("run_id") or "unassigned",
                            "log_format": d.get("log_format") or "text",
                            "domain": d.get("domain"),
                            "layer": d.get("layer"),
                            "job": d.get("job"),
                            "duration_ms": d.get("duration_ms"),
                            "row_count": d.get("row_count"),
                            "error_type": d.get("error_type"),
                            "exception": d.get("exception"),
                            "message": d.get("_msg") or d.get("message") or "",
                        }
                    )
    except Exception:  # noqa: BLE001
        reachable = False

    entries.sort(key=lambda item: str(item.get("timestamp") or ""), reverse=True)
    return {
        "query": logsql,
        "reachable": reachable,
        "count": len(entries),
        "logs": entries[:bounded_limit],
    }


@app.get("/v1/ops/overview", dependencies=[Depends(require_role("operator"))])
def ops_overview(conn=Depends(get_conn)):
    """Unified observability, pipeline performance, replication, and data quality summary."""
    now_utc = datetime.now(timezone.utc)

    # 1. Monitor health probes + host metrics
    mon_summary = _fetch_json_url(f"{MONITOR_URL.rstrip('/')}/api/monitoring/summary", timeout=2.5)
    mon_health = None if mon_summary else _fetch_json_url(f"{MONITOR_URL.rstrip('/')}/health", timeout=2.0)

    services: dict[str, Any] = {}
    host_metrics: dict[str, Any] = {}
    last_probe_ts = None
    telegram_configured = False
    monitor_reachable = False

    if mon_summary:
        monitor_reachable = True
        raw_svcs = mon_summary.get("services") or {}
        if isinstance(raw_svcs, dict):
            services = raw_svcs
        host_metrics = mon_summary.get("host") or {}
        last_probe_ts = mon_summary.get("last_probe_ts")
        telegram_configured = bool(mon_summary.get("telegram_configured"))
    elif mon_health:
        monitor_reachable = True
        for k, v in (mon_health.get("checks") or {}).items():
            ok = str(v).lower() == "ok"
            services[k] = {"up": ok, "status": str(v), "duration_s": None}
        last_probe_ts = mon_health.get("last_probe_ts")
        telegram_configured = bool(mon_health.get("telegram_configured"))

    up_count = sum(1 for item in services.values() if isinstance(item, dict) and item.get("up"))

    # 2. vmalert rules & firing alerts
    rules_raw = _fetch_json_url(f"{VMALERT_URL.rstrip('/')}/api/v1/rules", timeout=2.0)
    all_rules: list[dict[str, Any]] = []
    active_alerts: list[dict[str, Any]] = []
    if rules_raw:
        for grp in (rules_raw.get("data") or {}).get("groups") or []:
            for rule in grp.get("rules") or []:
                state_str = str(rule.get("state") or "inactive")
                r_item = {
                    "name": rule.get("name"),
                    "state": state_str,
                    "health": rule.get("health"),
                    "labels": rule.get("labels") or {},
                    "annotations": rule.get("annotations") or {},
                }
                all_rules.append(r_item)
                for al in rule.get("alerts") or []:
                    al_state = str(al.get("state") or state_str)
                    if al_state in ("firing", "pending"):
                        active_alerts.append(
                            {
                                "name": rule.get("name"),
                                "state": al_state,
                                "labels": al.get("labels") or rule.get("labels") or {},
                                "annotations": al.get("annotations") or rule.get("annotations") or {},
                                "active_at": al.get("activeAt"),
                                "value": al.get("value"),
                            }
                        )
    elif mon_summary and isinstance(mon_summary.get("alerts"), list):
        for al in mon_summary["alerts"]:
            al_state = str(al.get("state") or "inactive")
            if al_state in ("firing", "pending"):
                active_alerts.append(al)

    firing_count = sum(1 for a in active_alerts if a.get("state") == "firing")
    pending_count = sum(1 for a in active_alerts if a.get("state") == "pending")

    # 3. Replication, per-node HAProxy status & Postgres health metrics
    vm_metrics = (mon_summary or {}).get("metrics") or {}
    spock_raw = vm_metrics.get("spock_replicating") or _query_vm_instant("spock_subscription_is_replicating")
    spock_rows = [
        {
            "layer": (r.get("labels") or {}).get("layer") or "unknown",
            "datname": (r.get("labels") or {}).get("datname") or "unknown",
            "subscription_name": (r.get("labels") or {}).get("subscription_name") or "unknown",
            "is_replicating": int(round(_safe_float(r.get("value"), 0.0))),
        }
        for r in spock_raw
    ]
    haproxy_raw = vm_metrics.get("haproxy_active_servers") or _query_vm_instant(
        'haproxy_backend_active_servers{proxy=~"silver_.*|gold_.*"}'
    )
    haproxy_rows = [
        {
            "proxy": (r.get("labels") or {}).get("proxy") or "unknown",
            "active_servers": int(round(_safe_float(r.get("value"), 0.0))),
        }
        for r in haproxy_raw
    ]
    haproxy_srv_raw = vm_metrics.get("haproxy_server_status") or _query_vm_instant(
        'haproxy_server_status{proxy=~"silver_rw_backend|gold_rw_backend",state="UP"}'
    )
    node_status_map: dict[str, dict[str, Any]] = {}
    for r in haproxy_srv_raw:
        lbl = r.get("labels") or {}
        srv = str(lbl.get("server") or "")
        prx = str(lbl.get("proxy") or "")
        if not srv:
            continue
        up_flag = int(round(_safe_float(r.get("value"), 0.0))) == 1
        layer_nm = "silver" if "silver" in prx else "gold"
        role_nm = "Primary RW" if srv.endswith("-1") else "Backup"
        node_status_map[srv] = {
            "node": srv,
            "layer": layer_nm,
            "role": role_nm,
            "up": up_flag,
        }
    repl_nodes = [
        node_status_map.get(n, {"node": n, "layer": "silver" if "silver" in n else "gold", "role": "Primary RW" if n.endswith("-1") else "Backup", "up": None})
        for n in ("spock-silver-1", "spock-silver-2", "spock-gold-1", "spock-gold-2")
    ]
    silver_failover = bool(
        node_status_map.get("spock-silver-1", {}).get("up") is False
        and node_status_map.get("spock-silver-2", {}).get("up") is True
    )
    gold_failover = bool(
        node_status_map.get("spock-gold-1", {}).get("up") is False
        and node_status_map.get("spock-gold-2", {}).get("up") is True
    )

    pg_conn_raw = vm_metrics.get("pg_connections_by_layer") or _query_vm_instant("sum by (layer) (pg_stat_activity_count)")
    pg_connections = {
        str((r.get("labels") or {}).get("layer") or "unknown"): int(round(_safe_float(r.get("value"), 0.0)))
        for r in pg_conn_raw
    }
    pg_dead_raw = vm_metrics.get("pg_dead_tuples_by_layer") or _query_vm_instant("sum by (layer) (pg_table_live_tuples_n_dead_tup)")
    dead_tuples = {
        str((r.get("labels") or {}).get("layer") or "unknown"): int(round(_safe_float(r.get("value"), 0.0)))
        for r in pg_dead_raw
    }

    # 3b. Stream, TomTom quota, Inference & Alert Relay telemetry
    js_tel = _fetch_jetstream_telemetry()
    stream_ev_raw = vm_metrics.get("stream_events_total") or _query_vm_instant("wmata_stream_events_total")
    events_by_status: dict[str, int] = {}
    for r in stream_ev_raw:
        st_lbl = str((r.get("labels") or {}).get("status") or "processed")
        events_by_status[st_lbl] = events_by_status.get(st_lbl, 0) + int(round(_safe_float(r.get("value"), 0.0)))

    lag_raw = vm_metrics.get("stream_processing_lag") or _query_vm_instant("wmata_stream_processing_lag_seconds")
    processing_lag_sec = max((_safe_float(r.get("value"), 0.0) for r in lag_raw), default=None)

    tomtom_req_raw = vm_metrics.get("tomtom_poll_requests") or _query_vm_instant("wmata_tomtom_poll_requests_total")
    counter_used = sum(int(round(_safe_float(r.get("value"), 0.0))) for r in tomtom_req_raw)
    # The in-process counter resets whenever the poller restarts; the persisted
    # quota state file is authoritative for the current day.
    quota_state = (mon_summary or {}).get("tomtom_quota") or {}
    state_used = quota_state.get("requests_used")
    tomtom_quota_used = int(state_used) if isinstance(state_used, int) else counter_used
    tomtom_quota_limit = int(os.environ.get("TOMTOM_MAX_DAILY_REQUESTS", "2450"))
    tomtom_poll_interval = int(os.environ.get("TOMTOM_POLL_INTERVAL", "600"))

    inf_scored_raw = vm_metrics.get("inference_scored_total") or _query_vm_instant("wmata_stream_inference_scored_total")
    inference_scored_total = sum(int(round(_safe_float(r.get("value"), 0.0))) for r in inf_scored_raw)

    alert_notif_raw = vm_metrics.get("alert_notifications_total") or _query_vm_instant("wmata_alert_notifications_total")
    alert_notifications = {"firing": 0, "resolved": 0}
    for r in alert_notif_raw:
        st_lbl = str((r.get("labels") or {}).get("status") or "").lower()
        if st_lbl in alert_notifications:
            alert_notifications[st_lbl] += int(round(_safe_float(r.get("value"), 0.0)))

    vm_targets_raw = vm_metrics.get("vm_scrape_targets") or _query_vm_instant("up")
    vm_targets = [
        {
            "job": str((r.get("labels") or {}).get("job") or "unknown"),
            "up": int(round(_safe_float(r.get("value"), 0.0))) == 1,
        }
        for r in vm_targets_raw
    ]
    vm_targets_up = sum(1 for t in vm_targets if t["up"])

    # 3c. Freshness ages for Tier 1 DEGRADED thresholds
    fresh_rows = _safe_gold_fetch(conn, "SELECT * FROM public.serving_freshness")
    fresh_gold = fresh_rows[0] if fresh_rows else {}
    snap_dt = _parse_iso_dt(fresh_gold.get("max_snapshot_ts"))
    pred_dt = _parse_iso_dt(fresh_gold.get("max_predicted_at"))
    snap_age_sec = int(max(0.0, (now_utc - snap_dt).total_seconds())) if snap_dt else None
    pred_age_sec = int(max(0.0, (now_utc - pred_dt).total_seconds())) if pred_dt else None
    tomtom_age_rows = _try_silver_traffic_query("SELECT max(snapshot_ts) AS tomtom_max_ts FROM public.tomtom_flow_segment")
    tomtom_dt = _parse_iso_dt(tomtom_age_rows[0].get("tomtom_max_ts")) if tomtom_age_rows else None
    tomtom_age_sec = int(max(0.0, (now_utc - tomtom_dt).total_seconds())) if tomtom_dt else None

    # 4. Container CPU / Memory top consumers
    cpu_raw = vm_metrics.get("container_cpu_pct") or _query_vm_instant(
        'sum by (name) (rate(container_cpu_usage_seconds_total{name!=""}[1m])) * 100'
    )
    mem_raw = vm_metrics.get("container_memory_bytes") or _query_vm_instant(
        'container_memory_working_set_bytes{name!=""}'
    )
    top_cpu = sorted(
        [
            {
                "name": str((r.get("labels") or {}).get("name") or "").removeprefix("wmata-lateness-").removesuffix("-1"),
                "cpu_pct": round(_safe_float(r.get("value"), 0.0), 2),
            }
            for r in cpu_raw
            if (r.get("labels") or {}).get("name")
        ],
        key=lambda x: x["cpu_pct"],
        reverse=True,
    )
    top_memory = sorted(
        [
            {
                "name": str((r.get("labels") or {}).get("name") or "").removeprefix("wmata-lateness-").removesuffix("-1"),
                "mem_mb": round(_safe_float(r.get("value"), 0.0) / (1024 * 1024), 1),
            }
            for r in mem_raw
            if (r.get("labels") or {}).get("name")
        ],
        key=lambda x: x["mem_mb"],
        reverse=True,
    )
    total_memory_mb = round(sum(x["mem_mb"] for x in top_memory), 1)

    # 5. Pipeline performance & recent errors from public.pipeline_runs
    job_perf_rows = _safe_gold_fetch(
        conn,
        """
        WITH recent AS (
            SELECT run_id, job_name, layer, status, started_at, finished_at, error,
                   CASE
                     WHEN started_at IS NOT NULL AND finished_at IS NOT NULL
                     THEN GREATEST(0.0, EXTRACT(EPOCH FROM (finished_at - started_at)))
                     ELSE NULL
                   END AS dur_sec
            FROM public.pipeline_runs
            ORDER BY started_at DESC NULLS LAST
            LIMIT 300
        ),
        latest_per_job AS (
            SELECT DISTINCT ON (job_name)
                   job_name, status AS latest_status, started_at AS latest_started_at, error AS latest_error
            FROM recent
            ORDER BY job_name, started_at DESC NULLS LAST
        )
        SELECT r.job_name,
               max(r.layer) AS layer,
               count(*) AS total_runs,
               count(*) FILTER (WHERE lower(r.status) = 'success') AS success_runs,
               count(*) FILTER (WHERE lower(r.status) = 'failed') AS failed_runs,
               count(*) FILTER (WHERE lower(r.status) = 'running') AS running_runs,
               round(avg(r.dur_sec)::numeric, 2) AS avg_duration_sec,
               round((percentile_cont(0.95) WITHIN GROUP (ORDER BY r.dur_sec))::numeric, 2) AS p95_duration_sec,
               round(max(r.dur_sec)::numeric, 2) AS max_duration_sec,
               l.latest_status,
               l.latest_started_at,
               l.latest_error
        FROM recent r
        LEFT JOIN latest_per_job l ON l.job_name = r.job_name
        GROUP BY r.job_name, l.latest_status, l.latest_started_at, l.latest_error
        ORDER BY total_runs DESC, r.job_name
        """,
    )
    by_job: list[dict[str, Any]] = []
    tot_fin = 0
    tot_ok = 0
    for r in job_perf_rows:
        succ = int(r.get("success_runs") or 0)
        fail = int(r.get("failed_runs") or 0)
        fin = succ + fail
        tot_fin += fin
        tot_ok += succ
        by_job.append(
            {
                "job_name": r.get("job_name"),
                "layer": r.get("layer"),
                "total_runs": int(r.get("total_runs") or 0),
                "success_runs": succ,
                "failed_runs": fail,
                "running_runs": int(r.get("running_runs") or 0),
                "success_rate": round(100.0 * succ / fin, 1) if fin > 0 else 100.0,
                "avg_duration_sec": None if r.get("avg_duration_sec") is None else float(r["avg_duration_sec"]),
                "p95_duration_sec": None if r.get("p95_duration_sec") is None else float(r["p95_duration_sec"]),
                "max_duration_sec": None if r.get("max_duration_sec") is None else float(r["max_duration_sec"]),
                "latest_status": r.get("latest_status"),
                "latest_started_at": r.get("latest_started_at"),
                "latest_error": r.get("latest_error"),
            }
        )

    recent_errors = _safe_gold_fetch(
        conn,
        """
        SELECT run_id, job_name, layer, status, started_at, finished_at, error
        FROM public.pipeline_runs
        WHERE lower(status) = 'failed' OR (error IS NOT NULL AND error <> '')
        ORDER BY started_at DESC NULLS LAST
        LIMIT 15
        """,
    )

    # 6. Latest Data Quality / GX results from public.data_quality_runs
    dq_rows = _safe_gold_fetch(
        conn,
        """
        WITH latest_run AS (
            SELECT run_id, max(checked_at) AS max_ts
            FROM public.data_quality_runs
            GROUP BY run_id
            ORDER BY max_ts DESC
            LIMIT 1
        )
        SELECT q.run_id, q.layer, q.dataset, q.check_name, q.status,
               q.severity, q.observed, q.threshold, q.checked_at
        FROM public.data_quality_runs q
        JOIN latest_run lr ON lr.run_id = q.run_id
        ORDER BY
          CASE lower(q.status) WHEN 'fail' THEN 0 WHEN 'warn' THEN 1 ELSE 2 END,
          q.layer, q.dataset, q.check_name
        """,
    )
    quar_rows = _safe_gold_fetch(conn, "SELECT count(*) AS cnt FROM public.data_quality_quarantine")
    quar_count = int(quar_rows[0]["cnt"]) if quar_rows and quar_rows[0].get("cnt") is not None else 0
    dq_summary = {
        "run_id": dq_rows[0]["run_id"] if dq_rows else None,
        "checked_at": dq_rows[0]["checked_at"] if dq_rows else None,
        "total": len(dq_rows),
        "pass": sum(1 for r in dq_rows if str(r.get("status") or "").lower() == "pass"),
        "warn": sum(1 for r in dq_rows if str(r.get("status") or "").lower() == "warn"),
        "fail": sum(1 for r in dq_rows if str(r.get("status") or "").lower() == "fail"),
        "skipped": sum(1 for r in dq_rows if str(r.get("status") or "").lower() == "skipped"),
        "quarantined": quar_count,
    }

    # 7. Build Tiered Service Health & 3-Level Status (Tier 1 / Tier 2 / Tier 3)
    def _lat_ms(svc_key: str) -> int | None:
        d = (services.get(svc_key) or {}).get("duration_s")
        return None if d is None else int(round(_safe_float(d, 0.0) * 1000))

    def _is_up(svc_key: str) -> bool:
        return bool((services.get(svc_key) or {}).get("up"))

    def _fmt_age_short(sec: int | None) -> str:
        if sec is None:
            return "no data"
        if sec < 60:
            return f"{sec}s ago"
        if sec < 3600:
            return f"{sec // 60}m {sec % 60}s"
        return f"{sec // 3600}h {(sec % 3600) // 60}m"

    def _tier1_status(ok: bool, degraded: bool = False) -> tuple[str, str]:
        if not ok:
            return ("down", "DOWN")
        if degraded:
            return ("degraded", "DEGRADED")
        return ("up", "UP")

    spock_ok_cnt = sum(1 for r in spock_rows if int(r.get("is_replicating") or 0) == 1)
    spock_total_cnt = len(spock_rows)
    haproxy_map = {h["proxy"]: h["active_servers"] for h in haproxy_rows}
    total_pending = int(js_tel.get("total_pending") or 0)
    dlq_msgs = int(js_tel.get("dlq_messages") or 0)
    silver_rw_cnt = haproxy_map.get("silver_rw_backend", 0)
    gold_rw_cnt = haproxy_map.get("gold_rw_backend", 0)
    silver_ro_cnt = haproxy_map.get("silver_ro_backend", 0)
    gold_ro_cnt = haproxy_map.get("gold_ro_backend", 0)

    # Tier 1: 11 Core Real-Time entries
    w_up = _is_up("wmata-poller")
    w_deg = w_up and snap_age_sec is not None and snap_age_sec > 180
    w_st, w_lbl = _tier1_status(w_up, w_deg)

    t_up = _is_up("tomtom-poller")
    # The poller writes its heartbeat once per poll cycle, so the age naturally
    # approaches TOMTOM_POLL_INTERVAL; only flag it past two full cycles.
    t_stale_after = max(2 * tomtom_poll_interval, 900)
    t_deg = t_up and (
        (tomtom_age_sec is not None and tomtom_age_sec > t_stale_after)
        or (tomtom_quota_limit > 0 and tomtom_quota_used >= int(tomtom_quota_limit * 0.9))
    )
    t_st, t_lbl = _tier1_status(t_up, t_deg)

    sw_up = _is_up("seaweedfs")
    sw_st, sw_lbl = _tier1_status(sw_up)

    br_up = _is_up("seaweedfs-bridge")
    br_st, br_lbl = _tier1_status(br_up)

    na_up = _is_up("nats")
    na_deg = na_up and (total_pending > 0 or dlq_msgs > 0)
    na_st, na_lbl = _tier1_status(na_up, na_deg)

    co_up = _is_up("consumer")
    co_deg = co_up and (total_pending > 50 or (processing_lag_sec is not None and processing_lag_sec > 300))
    co_st, co_lbl = _tier1_status(co_up, co_deg)

    sp_m_up = _is_up("spark-master")
    sp_w_up = _is_up("spark-worker")
    sp_up = sp_m_up and sp_w_up
    sp_deg = (sp_m_up or sp_w_up) and not sp_up
    sp_st, sp_lbl = _tier1_status(sp_m_up or sp_w_up, sp_deg)
    sp_lat = _lat_ms("spark-master") if _lat_ms("spark-master") is not None else _lat_ms("spark-worker")

    hp_up = _is_up("haproxy-silver-rw") and _is_up("haproxy-gold-rw")
    hp_deg = hp_up and (silver_failover or gold_failover)
    hp_st, hp_lbl = _tier1_status(hp_up, hp_deg)
    hp_lat = _lat_ms("haproxy-stats") if _lat_ms("haproxy-stats") is not None else _lat_ms("haproxy-silver-rw")

    if spock_total_cnt > 0:
        spk_up = spock_ok_cnt == spock_total_cnt
        spk_deg = (0 < spock_ok_cnt < spock_total_cnt) or silver_failover or gold_failover
        spk_st, spk_lbl = _tier1_status(spock_ok_cnt > 0, spk_deg or not spk_up)
    else:
        spk_st, spk_lbl = ("degraded", "NO DATA")

    inf_up = _is_up("stream-inference")
    inf_deg = inf_up and pred_age_sec is not None and pred_age_sec > 180
    inf_st, inf_lbl = _tier1_status(inf_up, inf_deg)

    api_up = _is_up("serving-api")
    api_st, api_lbl = _tier1_status(api_up)

    tier1_items = [
        {
            "key": "wmata-poller",
            "name": "wmata-poller",
            "log_service": "wmata-poller",
            "detail": f"Poll API 60s · Snapshot {_fmt_age_short(snap_age_sec)}",
            "latency_ms": _lat_ms("wmata-poller"),
            "probe_kind": "hb",
            "status": w_st,
            "status_label": w_lbl,
        },
        {
            "key": "tomtom-poller",
            "name": "tomtom-poller",
            "log_service": "tomtom-poller",
            "detail": f"Flow & insiden · Kuota {tomtom_quota_used}/{tomtom_quota_limit}",
            "latency_ms": _lat_ms("tomtom-poller"),
            "probe_kind": "hb",
            "status": t_st,
            "status_label": t_lbl,
        },
        {
            "key": "seaweedfs",
            "name": "seaweedfs",
            "log_service": "seaweedfs",
            "detail": "Bronze S3 (:8333) & MLflow artifacts",
            "latency_ms": _lat_ms("seaweedfs"),
            "probe_kind": "http",
            "status": sw_st,
            "status_label": sw_lbl,
        },
        {
            "key": "seaweedfs-bridge",
            "name": "seaweedfs-bridge",
            "log_service": "seaweedfs-bridge",
            "detail": "Webhook S3 -> NATS JetStream",
            "latency_ms": _lat_ms("seaweedfs-bridge"),
            "probe_kind": "http",
            "status": br_st,
            "status_label": br_lbl,
        },
        {
            "key": "nats",
            "name": "nats",
            "log_service": "nats",
            "detail": f"JetStream · Pending {total_pending} · DLQ {dlq_msgs}",
            "latency_ms": _lat_ms("nats"),
            "probe_kind": "http",
            "status": na_st,
            "status_label": na_lbl,
        },
        {
            "key": "consumer",
            "name": "consumer",
            "log_service": "bronze-consumer",
            "detail": f"Micro-batch Spark -> Silver · Lag {_fmt_age_short(int(processing_lag_sec)) if processing_lag_sec is not None else '0s'}",
            "latency_ms": _lat_ms("consumer"),
            "probe_kind": "hb",
            "status": co_st,
            "status_label": co_lbl,
        },
        {
            "key": "spark",
            "name": "spark-master/worker",
            "log_service": "spark-master",
            "detail": f"Master {'OK' if sp_m_up else 'DOWN'} · Worker {'OK' if sp_w_up else 'DOWN'}",
            "latency_ms": sp_lat,
            "probe_kind": "http",
            "status": sp_st,
            "status_label": sp_lbl,
        },
        {
            "key": "haproxy",
            "name": "haproxy",
            "log_service": "haproxy",
            "detail": f"RW S:{silver_rw_cnt} G:{gold_rw_cnt} · RO S:{silver_ro_cnt} G:{gold_ro_cnt}" + (" (Failover)" if (silver_failover or gold_failover) else ""),
            "latency_ms": hp_lat,
            "probe_kind": "tcp",
            "status": hp_st,
            "status_label": hp_lbl,
        },
        {
            "key": "spock",
            "name": "spock (S1/S2/G1/G2)",
            "log_service": "spock-silver-1",
            "detail": f"Repl {spock_ok_cnt}/{spock_total_cnt} aktif · Silver & Gold",
            "latency_ms": None,
            "probe_kind": "sql",
            "status": spk_st,
            "status_label": spk_lbl,
        },
        {
            "key": "stream-inference",
            "name": "stream-inference",
            "log_service": "stream-inference",
            "detail": f"LightGBM @champion · Scored {inference_scored_total} · {_fmt_age_short(pred_age_sec)}",
            "latency_ms": _lat_ms("stream-inference"),
            "probe_kind": "cadvisor",
            "status": inf_st,
            "status_label": inf_lbl,
        },
        {
            "key": "serving-api",
            "name": "serving-api",
            "log_service": "serving-api",
            "detail": f"MetroPulse DC + SSE ({len(_SSE_SUBSCRIBERS)} clients)",
            "latency_ms": _lat_ms("serving-api"),
            "probe_kind": "http",
            "status": api_st,
            "status_label": api_lbl,
        },
    ]

    # Tier 2: 8 CDC, Batch & MLOps cards
    def _tier2_card(key: str, name: str, log_svc: str, detail: str, ok_label: str = "OK", adhoc: bool = False) -> dict[str, Any]:
        up_ok = _is_up(key)
        lat = _lat_ms(key)
        if not up_ok:
            st, lbl = ("offline", "OFFLINE") if adhoc else ("down", "DOWN")
        elif lat is not None and lat >= 500:
            st, lbl = ("degraded", "SLOW")
        else:
            st, lbl = ("up", ok_label)
        return {
            "key": key,
            "name": name,
            "log_service": log_svc,
            "detail": detail,
            "latency_ms": lat,
            "status": st,
            "status_label": lbl,
        }

    infra_conn = pg_connections.get("infra")
    infra_conn_txt = f" · {infra_conn} conn" if infra_conn is not None else ""
    tier2_items = [
        _tier2_card("debezium-wmata", "debezium-wmata", "debezium-wmata", "CDC WAL Silver -> NATS (wmata)", ok_label="READY"),
        _tier2_card("debezium-traffic", "debezium-traffic", "debezium-traffic", "CDC WAL Silver -> NATS (traffic)", ok_label="READY"),
        _tier2_card("postgres-infra", "postgres-infra", "postgres-infra", f"dagster_db & mlflow_db{infra_conn_txt}"),
        _tier2_card("dagster-webserver", "dagster-webserver", "dagster-webserver", "Orchestrator UI (:3000)"),
        _tier2_card("dagster-daemon", "dagster-daemon", "dagster-daemon", "Scheduler & Sensor Loop"),
        _tier2_card("dagster-user-code", "dagster-user-code", "dagster-user-code", "ETL & ML gRPC worker (:4000)"),
        _tier2_card("mlflow", "mlflow", "mlflow", "Model registry @champion (:5000)"),
        _tier2_card("trino", "trino", "trino", "Ad-hoc federated SQL (:8080)", adhoc=True),
    ]

    # Tier 3: Meta-Observability (monitor reports on itself via monitor_reachable)
    tier3_items = [
        {
            "key": k,
            "name": k,
            "log_service": "health-monitor" if k == "monitor" else k,
            "up": (monitor_reachable if k == "monitor" else _is_up(k)),
            "latency_ms": _lat_ms(k),
        }
        for k in ("victoriametrics", "victorialogs", "vector", "monitor", "vmalert")
    ]

    tier1_up_cnt = sum(1 for i in tier1_items if i["status"] == "up")
    tier1_deg_cnt = sum(1 for i in tier1_items if i["status"] == "degraded")
    tier1_down_cnt = sum(1 for i in tier1_items if i["status"] == "down")
    tier2_up_cnt = sum(1 for i in tier2_items if i["status"] == "up")
    tier2_issues = [f"{i['name']} {i['status_label'].lower()}" for i in tier2_items if i["status"] != "up"]

    if not monitor_reachable:
        overall_state = "degraded"
    elif tier1_down_cnt > 0 or (spock_total_cnt > 0 and spock_ok_cnt == 0) or firing_count > 0:
        overall_state = "critical"
    elif tier1_deg_cnt > 0 or tier2_issues or pending_count > 0:
        overall_state = "degraded"
    else:
        overall_state = "healthy"

    return {
        "generated_at": now_utc.isoformat(),
        "monitor": {
            "reachable": monitor_reachable,
            "telegram_configured": telegram_configured,
            "last_probe_ts": last_probe_ts,
            "up_count": up_count,
            "total_count": len(services),
            "services": services,
            "host": host_metrics,
        },
        "services_tiered": {
            "overall_state": overall_state,
            "tier1": tier1_items,
            "tier2": tier2_items,
            "tier3": tier3_items,
            "vm_targets": {"up": vm_targets_up, "total": len(vm_targets), "items": vm_targets},
            "summary": {
                "tier1_up": tier1_up_cnt,
                "tier1_degraded": tier1_deg_cnt,
                "tier1_down": tier1_down_cnt,
                "tier1_total": len(tier1_items),
                "tier2_up": tier2_up_cnt,
                "tier2_total": len(tier2_items),
                "tier2_issues": tier2_issues,
            },
        },
        "alerts": {
            "firing_count": firing_count,
            "pending_count": pending_count,
            "rules_total": len(all_rules),
            "active": active_alerts,
            "all_rules": all_rules,
            "notifications": alert_notifications,
        },
        "replication": {
            "spock": spock_rows,
            "haproxy": haproxy_rows,
            "nodes": repl_nodes,
            "silver_failover": silver_failover,
            "gold_failover": gold_failover,
            "pg_connections": pg_connections,
            "dead_tuples": dead_tuples,
        },
        "stream_telemetry": {
            "jetstream": js_tel,
            "events_by_status": events_by_status,
            "processing_lag_sec": processing_lag_sec,
            "tomtom_quota_used": tomtom_quota_used,
            "tomtom_quota_limit": tomtom_quota_limit,
            "inference_scored_total": inference_scored_total,
        },
        "resources": {
            "top_cpu": top_cpu[:12],
            "top_memory": top_memory[:12],
            "total_memory_mb": total_memory_mb,
        },
        "pipeline_performance": {
            "overall_success_rate": round(100.0 * tot_ok / tot_fin, 1) if tot_fin > 0 else 100.0,
            "by_job": by_job,
            "recent_errors": recent_errors,
        },
        "data_quality": {
            "summary": dq_summary,
            "checks": dq_rows[:40],
        },
    }


@app.post("/v1/predictions/validate", dependencies=[Depends(require_role("viewer"))])
def validate_prediction_payload(payload: dict[str, Any] = Body(...)):
    """Validate an inference input payload (F-12 valid vs malformed input contract)."""
    errors: list[str] = []
    trip_key = str(payload.get("trip_key") or "").strip()
    route_id = str(payload.get("route_id") or "").strip()
    if not trip_key:
        errors.append("trip_key is required")
    if not route_id:
        errors.append("route_id is required")

    def _num_range(field: str, lo: float, hi: float, required: bool = False) -> float | None:
        raw = payload.get(field)
        if raw is None:
            if required:
                errors.append(f"{field} is required")
            return None
        try:
            val = float(raw)
        except (TypeError, ValueError):
            errors.append(f"{field} must be numeric")
            return None
        if math.isnan(val) or math.isinf(val) or val < lo or val > hi:
            errors.append(f"{field} must be between {lo} and {hi}")
            return None
        return val

    dev = _num_range("deviation_now", -60.0, 60.0, required=True)
    prog = _num_range("progress_pct", 0.0, 1.0, required=False)
    spd = _num_range("speed_kmh", 0.0, 120.0, required=False)

    if errors:
        logger.warning(
            "Rejected malformed inference payload: %s",
            "; ".join(errors),
            extra={"domain": "wmata", "layer": "serving", "job": "/v1/predictions/validate", "error_type": "ValidationError"},
        )
        raise HTTPException(status_code=422, detail={"status": "error", "errors": errors})

    assert dev is not None
    score = round(dev * 0.92 + (1.2 if (prog is not None and prog > 0.6 and dev > 2.0) else 0.0), 3)
    return {
        "status": "success",
        "input_record_id": f"{trip_key}|validated",
        "route_id": route_id,
        "model_version": "v1",
        "predicted_delay_min": score,
        "predicted_late": int(score > 5.0),
        "validated_features": {"deviation_now": dev, "progress_pct": prog, "speed_kmh": spd},
    }


@app.get("/v1/ops/logs", dependencies=[Depends(require_role("operator"))])
def ops_logs(
    service: str = "",
    level: str = "",
    run_id: str = "",
    log_format: str = "",
    q: str = "",
    limit: int = Query(80, ge=1, le=300),
):
    """Query structured logs from VictoriaLogs filtered by service, level, run_id, or text."""
    return _query_vl_logs(
        service=service,
        level=level,
        run_id=run_id,
        log_format=log_format,
        q=q,
        limit=limit,
    )


@app.get("/v1/admin/users", dependencies=[Depends(require_role("admin"))])
def admin_users():
    """Return configured platform accounts and RBAC permission scopes (Admin only)."""
    return {"users": list_public_users()}


@app.get("/v1/admin/audit", dependencies=[Depends(require_role("admin"))])
def admin_audit(limit: int = Query(50, ge=1, le=250)):
    """Return recent security/access & auth audit events (Admin only)."""
    with _AUDIT_LOCK:
        events = list(_AUDIT_LOG)[:limit]
    entries = get_audit_log(limit=min(limit, 200))
    return {"count": len(events), "events": events, "entries": entries}


@app.get("/v1/admin/config-summary", dependencies=[Depends(require_role("admin"))])
def admin_config_summary():
    """Return non-secret security posture & configuration summary."""
    role_keys = _configured_role_keys()
    return {
        "auth_enabled": _auth_enabled(),
        "roles_configured": sorted(role_keys.keys()),
        "cors_allow_origins": _cors_origins(),
        "network_mode": "local_bridge_127_0_0_1",
        "tls_enabled": False,
        "read_only_db_port": GOLD_PORT,
    }


@app.post("/v1/admin/test-alert", dependencies=[Depends(require_role("admin"))])
def admin_test_alert(payload: dict[str, Any] = Body(default_factory=dict)):
    """Admin-only relay to trigger a smoke-test Telegram alert via health-monitor."""
    url = f"{MONITOR_URL.rstrip('/')}/api/monitoring/test-alert"
    req = urllib.request.Request(
        url,
        data=json.dumps(payload or {"status": "FIRING", "level": "INFO"}).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=6) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(status_code=502, detail=f"monitor relay unavailable: {exc}") from exc


@app.get("/v1/admin/dlq", dependencies=[Depends(require_role("admin"))])
def admin_dlq():
    """Inspect JetStream DLQ and real-time event stream status (Admin only)."""
    js = _fetch_jetstream_telemetry()
    streams = js.get("streams") or {}
    return {
        "dlq_stream": "wmata-dlq",
        "dlq_messages": int(js.get("dlq_messages") or 0),
        "realtime_events_messages": int(streams.get("realtime-events") or 0),
        "total_pending": int(js.get("total_pending") or 0),
        "consumer_pending": js.get("consumer_pending") or {},
        "streams": streams,
        "replay_cli": "python3 tools/replay_dlq.py --list",
    }


@app.get("/v1/admin/export/predictions", dependencies=[Depends(require_role("admin"))])
def admin_export_predictions(
    request: Request,
    route_id: str | None = None,
    limit: int = Query(500, ge=1, le=2000),
    conn=Depends(get_conn),
):
    """Export latest +15m ML predictions and reconciled ground truth as CSV (Admin only)."""
    sql = """
        SELECT p.route_id, p.trip_key, p.snapshot_ts, p.predicted_at,
               p.predicted_delay_min, p.actual_delay_min, p.abs_error,
               p.predicted_late, p.actual_late, p.model_version
        FROM public.serving_latest_predictions p
    """
    params: list[Any] = []
    if route_id:
        sql += " WHERE p.route_id = %s"
        params.append(route_id)
    sql += " ORDER BY p.predicted_at DESC LIMIT %s"
    params.append(limit)
    rows = _fetch(conn, sql, params)

    buf = io.StringIO()
    cols = [
        "route_id",
        "trip_key",
        "snapshot_ts",
        "predicted_at",
        "predicted_delay_min",
        "actual_delay_min",
        "abs_error",
        "predicted_late",
        "actual_late",
        "model_version",
    ]
    writer = csv.DictWriter(buf, fieldnames=cols)
    writer.writeheader()
    for r in rows:
        writer.writerow({c: r.get(c) for c in cols})

    actor_user = getattr(request.state, "auth_user", None) or {}
    record_audit(
        "admin_export",
        str(actor_user.get("email") or "admin"),
        "admin",
        client_ip_of(request),
        f"Exported {len(rows)} predictions CSV" + (f" (route={route_id})" if route_id else ""),
    )
    filename = f"metropulse_predictions_{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}.csv"
    return Response(
        content=buf.getvalue(),
        media_type="text/csv; charset=utf-8",
        headers={"Content-Disposition": f'attachment; filename="{filename}"'},
    )


@app.get("/v1/stream/events", dependencies=[Depends(require_role("viewer"))])
async def stream_events(request: Request, oneshot: bool = False):
    """Server-Sent Events (SSE) stream pushing real-time NATS pipeline updates."""
    queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=64)
    _SSE_SUBSCRIBERS.add(queue)

    async def event_generator():
        try:
            init_payload = json.dumps(
                {
                    "nats_connected": _NATS_CONNECTED,
                    "subscribers": len(_SSE_SUBSCRIBERS),
                    "ts": datetime.now(timezone.utc).isoformat(),
                },
                separators=(",", ":"),
            )
            yield f"event: connected\ndata: {init_payload}\n\n"
            if oneshot:
                return

            while True:
                if await request.is_disconnected():
                    break
                try:
                    msg = await asyncio.wait_for(queue.get(), timeout=15.0)
                    data_str = json.dumps(msg["data"], separators=(",", ":"), default=str)
                    yield f"event: {msg['event']}\ndata: {data_str}\n\n"
                except asyncio.TimeoutError:
                    yield f": keepalive {datetime.now(timezone.utc).isoformat()}\n\n"
        finally:
            _SSE_SUBSCRIBERS.discard(queue)

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )
