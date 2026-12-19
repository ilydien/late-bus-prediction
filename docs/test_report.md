# Test report

## Host suite (serving, streaming, silver merge, quality, governance)

```bash
pytest -q
```

```text
94 passed, 1 skipped in 5.73s
```

`tests/test_train_helpers.py` secara otomatis di-*skip* pada host jika `lightgbm` tidak terpasang, lalu dijalankan penuh di dalam image `wmata-ml`.

| File | Tests | Covers |
|---|---:|---|
| `tests/test_serving_api.py` | 30 | FastAPI routes, session login/lockout, RBAC matrix, admin governance, CSV export, MOVE shape, security/CSP headers, JWT `jti` revocation |
| `tests/test_consumer_helpers.py` | 23 | Bronze consumer helpers, dedup, late-event/DLQ routing, MOVE payloads |
| `tests/test_quality_checks.py` | 8 | 32 quality checks, `skipped` handling |
| `tests/test_merge_silver.py` | 7 | Idempotent staging truncate, chunked `ctid` merge upsert/do-nothing, rollback, run_log |
| `tests/test_shared_observability.py` | 6 | JSON logging + alert delivery guards |
| `tests/test_health_monitor.py` | 5 | probes, Telegram relay, quota reader |
| `tests/test_batch_inference.py` | 4 | batch scoring helpers |
| `tests/test_promote_gate.py` | 4 | MLflow promotion gates |
| `tests/test_quality_integration.py` | 2 | quarantine round-trip |
| `tests/test_quality_quarantine.py` | 2 | row-level quarantine rules |
| `tests/test_run_log.py` | 2 | pipeline-run lineage |
| `tests/test_run_log_db.py` | 1 | DB write path |

### Auth tests added for the session login (`F-16`)

- `test_login_lockout_after_repeated_failures` — 12 wrong passwords → `401`,
  next attempt (even with the correct password) → `429` + `Retry-After: 300`;
  a different client IP still signs in; `login_rate_limited` reaches the audit log.
- `test_auth_module_fails_closed_without_secrets` — missing/short
  `AUTH_SECRET_KEY` raises `RuntimeError` instead of falling back to a default.
- `test_non_admin_rbac_allows_transit_blocks_ops_and_admin` — analyst session:
  transit `200`, `/v1/ops/*` and `/v1/admin/*` `403`.
- `test_admin_governance_endpoints_bearer_and_logout` — admin users/audit/DLQ/CSV,
  bearer token, logout invalidates the cookie; `/v1/admin/users` never returns a
  `password_hash`.
- `SecurityRbacTest` — API-key ladder `viewer < operator < admin`.
- `test_unauthenticated_blocked_on_api_but_health_and_login_open` — anonymous
  `/v1/*` → `401`; the login page contains no password or `AUTH_*` value.

`tests/conftest.py` provisions throwaway `AUTH_*` values before importing
`serving/api`, so the suite never depends on the developer's `.env`.

## ML image suite (LightGBM / training & batch/merge helpers)

`tests/test_train_helpers.py` needs the ML image (`lightgbm`, `mlflow`), so the host `pytest` run skips it cleanly while `wmata-ml` runs it:

```bash
docker run --rm --network wmata-lateness_wmata-lateness-dev \
  --env-file .env \
  -v "$PWD/ml:/app" -v "$PWD/consumer:/app/consumer:ro" \
  -v "$PWD/tests:/app/tests:ro" -v "$PWD/quality:/app/quality:ro" \
  -v "$PWD/governance:/app/governance:ro" \
  -e PYTHONPATH=/app:/app/tests wmata-ml:latest \
  sh -c 'cd /app && coverage run --source=train_trip_delay,batch_inference,promote_model,consumer.merge_silver,quality,governance -m unittest tests.test_train_helpers tests.test_batch_inference tests.test_promote_gate tests.test_merge_silver tests.test_quality_checks tests.test_quality_integration tests.test_quality_quarantine tests.test_run_log tests.test_run_log_db && coverage report -m'
```

Last measured ML-image run:

```text
Ran 35 tests in 0.274s
OK
TOTAL  921 statements  424 missed  54% coverage
```

Coverage by module (same run):

| Module | Coverage |
|---|---:|
| `batch_inference.py` | 41% |
| `consumer/merge_silver.py` | 88% |
| `governance/run_log.py` | 73% |
| `promote_model.py` | 43% |
| `quality/checks.py` | 69% |
| `quality/quarantine.py` | 22% |
| `train_trip_delay.py` | 55% |

The total exceeds the F-18 minimum of 40%. The lowest modules are the
DB/Spark orchestration paths (`merge_silver`, consumer main loop, training
main); their pure helpers are covered separately.

## Reproducibility notes

- `pyproject.toml` sets `pythonpath = [".", "ml", "serving/api"]`, so `pytest`
  works without exporting `PYTHONPATH` manually.
- `tests/conftest.py` supplies test-only auth secrets; runtime secrets remain in
  the gitignored `.env`.
- `pytest` is the reference runner; `unittest` also works for
  `test_serving_api.py` because the file provisions the same env defaults before
  importing `main`.
