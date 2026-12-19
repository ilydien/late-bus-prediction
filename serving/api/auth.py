"""Role-based authentication and signed session handling for MetroPulse DC.

Uses Python standard library cryptography only:
  - Salted PBKDF2-HMAC-SHA256 password hashing (200,000 iterations)
  - HS256-signed session tokens stored in HttpOnly cookies (or Bearer headers)
  - Constant-time signature & hash comparisons via hmac.compare_digest
  - Lightweight brute-force throttling and bounded security audit log
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import os
import secrets
import threading
import time
from collections import deque
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from fastapi import HTTPException, Request, Response

SESSION_COOKIE_NAME = "metropulse_session"
SESSION_TTL_SECONDS = int(os.environ.get("AUTH_SESSION_TTL_SECONDS", str(12 * 3600)))
COOKIE_SECURE = os.environ.get("AUTH_COOKIE_SECURE", "false").strip().lower() in ("1", "true", "yes")
_PBKDF2_ITERS = 200_000
_SECRET_MIN_LEN = 32
_PASSWORD_MIN_LEN = 12


def _require_env(name: str, min_length: int = 1) -> str:
    """Read a required secret from the environment, failing closed when missing.

    The serving API must never boot with a built-in demo password or an empty
    signing key: a deployment that forgets .env would otherwise accept a
    publicly known credential.
    """
    value = os.environ.get(name, "").strip()
    if len(value) < min_length:
        raise RuntimeError(
            f"{name} must be set and at least {min_length} characters long. "
            "Copy .env.example to .env and generate real values "
            "(e.g. openssl rand -hex 32), then restart serving-api."
        )
    return value


_SESSION_SECRET = _require_env("AUTH_SECRET_KEY", _SECRET_MIN_LEN)


def _secret_bytes() -> bytes:
    return _SESSION_SECRET.encode("utf-8")


def _b64url_encode(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def _b64url_decode(encoded: str) -> bytes:
    pad = "=" * ((4 - len(encoded) % 4) % 4)
    return base64.urlsafe_b64decode(encoded + pad)


def hash_password(password: str, salt: bytes | None = None) -> str:
    salt_bytes = salt if salt is not None else secrets.token_bytes(16)
    dk = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt_bytes, _PBKDF2_ITERS)
    return f"pbkdf2_sha256${_PBKDF2_ITERS}${salt_bytes.hex()}${dk.hex()}"


def verify_password(password: str, stored_hash: str) -> bool:
    try:
        algo, iter_str, salt_hex, hash_hex = stored_hash.split("$", 3)
        if algo != "pbkdf2_sha256":
            return False
        iters = int(iter_str)
        salt_bytes = bytes.fromhex(salt_hex)
        expected = bytes.fromhex(hash_hex)
    except Exception:  # noqa: BLE001
        return False
    actual = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt_bytes, iters)
    return hmac.compare_digest(actual, expected)


@dataclass(frozen=True)
class UserAccount:
    user_id: str
    username: str
    email: str
    full_name: str
    title: str
    role: str  # "admin" | "user"
    password_hash: str
    permissions: tuple[str, ...]

    def to_public_dict(self) -> dict[str, Any]:
        return {
            "user_id": self.user_id,
            "username": self.username,
            "email": self.email,
            "full_name": self.full_name,
            "title": self.title,
            "role": self.role,
            # Session accounts map onto the two UI roles; the "operator" tier is
            # reachable through API keys only (see _resolve_principal in main.py).
            "rbac_role": "admin" if self.role == "admin" else "viewer",
            "is_admin": self.role == "admin",
            "can_ops": self.role == "admin",
            "permissions": list(self.permissions),
        }


ADMIN_PERMISSIONS: tuple[str, ...] = (
    "transit:read",
    "map:read",
    "analytics:read",
    "ml:read",
    "stream:subscribe",
    "ops:read",
    "logs:read",
    "admin:users",
    "admin:audit",
    "admin:dlq",
    "admin:export",
)

USER_PERMISSIONS: tuple[str, ...] = (
    "transit:read",
    "map:read",
    "analytics:read",
    "ml:read",
    "stream:subscribe",
)


def _build_default_accounts() -> dict[str, UserAccount]:
    admin_email = os.environ.get("AUTH_ADMIN_EMAIL", "admin@metropulse.dc").strip().lower()
    user_email = os.environ.get("AUTH_USER_EMAIL", "analyst@metropulse.dc").strip().lower()
    admin_pass = _require_env("AUTH_ADMIN_PASSWORD", _PASSWORD_MIN_LEN)
    user_pass = _require_env("AUTH_USER_PASSWORD", _PASSWORD_MIN_LEN)
    if admin_email == user_email:
        raise RuntimeError("AUTH_ADMIN_EMAIL and AUTH_USER_EMAIL must be different accounts.")
    if admin_pass == user_pass:
        raise RuntimeError("AUTH_ADMIN_PASSWORD and AUTH_USER_PASSWORD must not be identical.")

    admin = UserAccount(
        user_id="usr_admin_01",
        username="admin",
        email=admin_email,
        full_name="Maya Lin",
        title="Platform Operations Admin",
        role="admin",
        password_hash=hash_password(admin_pass),
        permissions=ADMIN_PERMISSIONS,
    )
    analyst = UserAccount(
        user_id="usr_analyst_01",
        username="analyst",
        email=user_email,
        full_name="Jordan Carter",
        title="Transit Operations Analyst",
        role="user",
        password_hash=hash_password(user_pass),
        permissions=USER_PERMISSIONS,
    )
    return {admin.user_id: admin, analyst.user_id: analyst}


_ACCOUNTS: dict[str, UserAccount] = _build_default_accounts()
_AUDIT_LOG: deque[dict[str, Any]] = deque(maxlen=200)
_FAILED_ATTEMPTS: dict[str, list[float]] = {}
_REVOCATION_LOCK = threading.Lock()
_REVOKED_TOKENS: dict[str, float] = {}
_MAX_REVOKED_TOKENS = 4096
_RATE_LIMIT_WINDOW_SEC = 300.0
_RATE_LIMIT_MAX_FAILURES = 12  # per client IP + identifier
_IP_RATE_LIMIT_MAX_FAILURES = 40  # per client IP, stops username spraying
_MAX_TRACKED_FAILURE_KEYS = 4096
# Verified against when the identifier is unknown so response timing does not
# reveal which emails exist.
_DUMMY_HASH = hash_password(secrets.token_hex(16))


# X-Forwarded-For is spoofable, so it is honoured only when the deployment sits
# behind a reverse proxy that overwrites it (AUTH_TRUST_PROXY=true). Otherwise
# the socket peer address is used, which keeps the login lockout meaningful.
_TRUST_PROXY = os.environ.get("AUTH_TRUST_PROXY", "false").strip().lower() in ("1", "true", "yes")


def client_ip_of(request: Request) -> str:
    if _TRUST_PROXY:
        fwd = request.headers.get("x-forwarded-for", "").strip()
        if fwd:
            return fwd.split(",")[0].strip()
    if request.client and request.client.host:
        return request.client.host
    return "unknown"


def record_audit(
    event: str,
    actor: str,
    role: str = "anonymous",
    ip: str = "unknown",
    detail: str = "",
) -> dict[str, Any]:
    entry = {
        "ts": datetime.now(timezone.utc).isoformat(),
        "event": event,
        "actor": actor,
        "role": role,
        "ip": ip,
        "detail": detail,
    }
    _AUDIT_LOG.appendleft(entry)
    return entry


def get_audit_log(limit: int = 50) -> list[dict[str, Any]]:
    bounded = max(1, min(int(limit), 200))
    return list(_AUDIT_LOG)[:bounded]


def list_public_users() -> list[dict[str, Any]]:
    return [acc.to_public_dict() for acc in _ACCOUNTS.values()]


def _find_account(identifier: str) -> UserAccount | None:
    ident = identifier.strip().lower()
    if not ident:
        return None
    for acc in _ACCOUNTS.values():
        if acc.email.lower() == ident or acc.username.lower() == ident:
            return acc
    return None


def _recent_failures(key: str, now: float) -> list[float]:
    cutoff = now - _RATE_LIMIT_WINDOW_SEC
    recent = [t for t in _FAILED_ATTEMPTS.get(key, []) if t >= cutoff]
    if recent:
        _FAILED_ATTEMPTS[key] = recent
    else:
        _FAILED_ATTEMPTS.pop(key, None)
    return recent


def _is_rate_limited(key: str, limit: int, now_ts: float | None = None) -> bool:
    now = time.time() if now_ts is None else now_ts
    return len(_recent_failures(key, now)) >= limit


def _record_failure(key: str, now_ts: float | None = None) -> None:
    now = time.time() if now_ts is None else now_ts
    if len(_FAILED_ATTEMPTS) >= _MAX_TRACKED_FAILURE_KEYS:
        cutoff = now - _RATE_LIMIT_WINDOW_SEC
        for stale_key in [k for k, stamps in _FAILED_ATTEMPTS.items() if not stamps or stamps[-1] < cutoff]:
            _FAILED_ATTEMPTS.pop(stale_key, None)
    _FAILED_ATTEMPTS.setdefault(key, []).append(now)


def _clear_failures(*keys: str) -> None:
    for key in keys:
        _FAILED_ATTEMPTS.pop(key, None)


def authenticate_user(identifier: str, password: str, ip: str = "unknown") -> UserAccount | None:
    ident_clean = identifier.strip().lower()
    identity_key = f"{ip}|{ident_clean}"
    ip_key = f"ip|{ip}"
    if _is_rate_limited(identity_key, _RATE_LIMIT_MAX_FAILURES) or _is_rate_limited(
        ip_key, _IP_RATE_LIMIT_MAX_FAILURES
    ):
        record_audit("login_rate_limited", ident_clean or "unknown", "anonymous", ip, "Too many failed sign-in attempts")
        raise HTTPException(
            status_code=429,
            detail="Too many failed login attempts. Please wait a few minutes and try again.",
            headers={"Retry-After": str(int(_RATE_LIMIT_WINDOW_SEC))},
        )

    account = _find_account(ident_clean)
    if account is None:
        # Equalize timing with a real verification before returning failure.
        verify_password(password, _DUMMY_HASH)
        _record_failure(identity_key)
        _record_failure(ip_key)
        record_audit("login_failed", ident_clean or "unknown", "anonymous", ip, "Invalid email/username or password")
        return None
    if not verify_password(password, account.password_hash):
        _record_failure(identity_key)
        _record_failure(ip_key)
        record_audit("login_failed", ident_clean or "unknown", "anonymous", ip, "Invalid email/username or password")
        return None

    _clear_failures(identity_key, ip_key)
    record_audit("login_success", account.email, account.role, ip, f"Signed in as {account.title}")
    return account


def create_session_token(account: UserAccount, ttl_seconds: int = SESSION_TTL_SECONDS) -> str:
    now = int(time.time())
    header = {"alg": "HS256", "typ": "JWT"}
    payload = {
        "jti": secrets.token_hex(16),
        "sub": account.user_id,
        "username": account.username,
        "email": account.email,
        "role": account.role,
        "iat": now,
        "exp": now + max(60, int(ttl_seconds)),
    }
    h_b64 = _b64url_encode(json.dumps(header, separators=(",", ":")).encode("utf-8"))
    p_b64 = _b64url_encode(json.dumps(payload, separators=(",", ":")).encode("utf-8"))
    signing_input = f"{h_b64}.{p_b64}".encode("ascii")
    sig = hmac.new(_secret_bytes(), signing_input, hashlib.sha256).digest()
    return f"{h_b64}.{p_b64}.{_b64url_encode(sig)}"


def _prune_revoked_locked(now: float) -> None:
    expired = [jti for jti, exp_ts in _REVOKED_TOKENS.items() if exp_ts <= now]
    for jti in expired:
        _REVOKED_TOKENS.pop(jti, None)
    while len(_REVOKED_TOKENS) >= _MAX_REVOKED_TOKENS:
        oldest_jti = min(_REVOKED_TOKENS, key=_REVOKED_TOKENS.__getitem__)
        _REVOKED_TOKENS.pop(oldest_jti, None)


def is_token_revoked(jti: str) -> bool:
    if not jti:
        return False
    now = time.time()
    with _REVOCATION_LOCK:
        exp_ts = _REVOKED_TOKENS.get(jti)
        if exp_ts is None:
            return False
        if exp_ts <= now:
            _REVOKED_TOKENS.pop(jti, None)
            return False
        return True


def _decode_verified_payload(token: str) -> dict[str, Any] | None:
    if not token or token.count(".") != 2:
        return None
    h_b64, p_b64, s_b64 = token.split(".", 2)
    signing_input = f"{h_b64}.{p_b64}".encode("ascii")
    expected_sig = _b64url_encode(hmac.new(_secret_bytes(), signing_input, hashlib.sha256).digest())
    if not hmac.compare_digest(s_b64, expected_sig):
        return None
    try:
        payload = json.loads(_b64url_decode(p_b64).decode("utf-8"))
    except Exception:  # noqa: BLE001
        return None
    if not isinstance(payload, dict):
        return None
    exp = payload.get("exp")
    if not isinstance(exp, (int, float)) or time.time() > float(exp):
        return None
    return payload


def revoke_session_token(token: str | None) -> bool:
    """Revoke a signed session token by recording its jti until expiry."""
    if not token:
        return False
    payload = _decode_verified_payload(token)
    if payload is None:
        return False
    jti = str(payload.get("jti") or "")
    if not jti:
        return False
    now = time.time()
    exp_ts = float(payload["exp"])
    with _REVOCATION_LOCK:
        _prune_revoked_locked(now)
        _REVOKED_TOKENS[jti] = exp_ts
    return True


def revoke_request_token(request: Request) -> bool:
    """Revoke whichever valid session token (Bearer or cookie) came with request."""
    return revoke_session_token(_extract_token(request))


def verify_session_token(token: str) -> UserAccount | None:
    payload = _decode_verified_payload(token)
    if payload is None:
        return None
    jti = str(payload.get("jti") or "")
    if jti and is_token_revoked(jti):
        return None
    sub = str(payload.get("sub") or "")
    return _ACCOUNTS.get(sub)


def set_session_cookie(response: Response, token: str, max_age: int = SESSION_TTL_SECONDS) -> None:
    response.set_cookie(
        key=SESSION_COOKIE_NAME,
        value=token,
        max_age=max_age,
        httponly=True,
        samesite="lax",
        secure=COOKIE_SECURE,
        path="/",
    )


def clear_session_cookie(response: Response) -> None:
    response.delete_cookie(
        key=SESSION_COOKIE_NAME,
        path="/",
        samesite="lax",
        httponly=True,
        secure=COOKIE_SECURE,
    )


def _extract_token(request: Request) -> str | None:
    auth_header = request.headers.get("authorization", "").strip()
    if auth_header.lower().startswith("bearer "):
        return auth_header[7:].strip()
    cookie_token = request.cookies.get(SESSION_COOKIE_NAME)
    if cookie_token:
        return cookie_token.strip()
    return None


def get_optional_user(request: Request) -> dict[str, Any] | None:
    token = _extract_token(request)
    if not token:
        return None
    acc = verify_session_token(token)
    return acc.to_public_dict() if acc is not None else None


# Authorization is enforced exclusively by main.require_role(), which resolves
# both session users and API keys. Keeping a second, session-only dependency
# here invited drift between the two RBAC paths, so it was removed.
