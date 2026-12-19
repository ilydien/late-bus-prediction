import io
import json
import os
import unittest
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import patch

from fastapi.testclient import TestClient

# Also provision credentials for `python -m unittest`, where conftest.py is not loaded.
os.environ.setdefault("AUTH_SECRET_KEY", "test-only-session-secret-0123456789abcdef")
os.environ.setdefault("AUTH_ADMIN_PASSWORD", "TestAdmin!234567")
os.environ.setdefault("AUTH_USER_PASSWORD", "TestAnalyst!234567")

import main

ADMIN_PASSWORD = os.environ["AUTH_ADMIN_PASSWORD"]
ANALYST_PASSWORD = os.environ["AUTH_USER_PASSWORD"]


class FakeCursor:
    def __init__(self):
        self.sql = ""

    def execute(self, sql, params=()):
        self.sql = sql

    def fetchall(self):
        if "serving_freshness" in self.sql:
            return [
                {
                    "max_snapshot_ts": datetime(2020, 2, 8, 23, 59, tzinfo=timezone.utc),
                    "max_service_date": datetime(2020, 2, 8).date(),
                    "max_predicted_at": datetime(2026, 11, 18, tzinfo=timezone.utc),
                    "generated_at": datetime(2026, 11, 18, tzinfo=timezone.utc),
                }
            ]
        if "SELECT 1" in self.sql:
            return [{"ok": 1}]
        if "FROM public.pipeline_runs" in self.sql and "GROUP BY r.job_name" in self.sql:
            return [
                {
                    "job_name": "silver_consumer",
                    "layer": "silver",
                    "total_runs": 10,
                    "success_runs": 9,
                    "failed_runs": 1,
                    "running_runs": 0,
                    "avg_duration_sec": 3.5,
                    "p95_duration_sec": 7.2,
                    "max_duration_sec": 8.0,
                    "latest_status": "success",
                    "latest_started_at": datetime(2026, 11, 24, 9, 0, tzinfo=timezone.utc),
                    "latest_error": None,
                }
            ]
        if "FROM public.pipeline_runs" in self.sql and "lower(status) = 'failed'" in self.sql:
            return [
                {
                    "run_id": "run-fail-1",
                    "job_name": "silver_consumer",
                    "layer": "silver",
                    "status": "failed",
                    "started_at": datetime(2026, 11, 24, 8, 55, tzinfo=timezone.utc),
                    "finished_at": datetime(2026, 11, 24, 8, 56, tzinfo=timezone.utc),
                    "error": "boom",
                }
            ]
        if "FROM public.data_quality_runs" in self.sql:
            return [
                {
                    "run_id": "dq-1",
                    "layer": "gold",
                    "dataset": "trip_delay_features",
                    "check_name": "no_null_pk",
                    "status": "pass",
                    "severity": "critical",
                    "observed": 0.0,
                    "threshold": 0.0,
                    "checked_at": datetime(2026, 11, 24, 5, 0, tzinfo=timezone.utc),
                }
            ]
        return [
            {
                "route_id": "F8",
                "service_date": datetime(2020, 2, 8).date(),
                "trips": 1,
                "avg_deviation": 1.0,
                "on_time_pct": 1.0,
            }
        ]

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False


class FakeConn:
    def cursor(self, cursor_factory=None):
        return FakeCursor()

    def close(self):
        pass


def fake_conn():
    yield FakeConn()


class ServingApiTest(unittest.TestCase):
    def setUp(self):
        self._env_patch = patch.dict(
            os.environ,
            {
                "API_AUTH_ENABLED": "true",
                "API_VIEWER_KEY": "test-viewer-key",
                "API_OPERATOR_KEY": "test-operator-key",
                "API_ADMIN_KEY": "test-admin-key",
            },
        )
        self._env_patch.start()
        main.app.dependency_overrides[main.get_conn] = fake_conn
        main.auth_mod._FAILED_ATTEMPTS.clear()
        self.client = TestClient(main.app)
        login_resp = self.client.post(
            "/v1/auth/login",
            json={"identifier": "admin@metropulse.dc", "password": ADMIN_PASSWORD},
        )
        self.assertEqual(login_resp.status_code, 200)

    def tearDown(self):
        main.app.dependency_overrides.clear()
        self._env_patch.stop()

    def test_health(self):
        response = self.client.get("/health")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()["status"], "ok")

    def test_invalid_date_format(self):
        response = self.client.get(
            "/v1/routes/delay?start_date=bad&end_date=2020-02-08"
        )
        self.assertEqual(response.status_code, 422)

    def test_start_after_end(self):
        response = self.client.get(
            "/v1/routes/delay?start_date=2020-02-09&end_date=2020-02-08"
        )
        self.assertEqual(response.status_code, 400)

    def test_routes_delay(self):
        response = self.client.get(
            "/v1/routes/delay?start_date=2020-02-01&end_date=2020-02-08&route_id=F8"
        )
        self.assertEqual(response.status_code, 200)
        body = response.json()
        self.assertIn("data", body)
        self.assertIn("freshness", body)
        self.assertEqual(body["data"][0]["route_id"], "F8")

    def test_freshness(self):
        response = self.client.get("/v1/freshness")
        self.assertEqual(response.status_code, 200)
        self.assertIn("max_snapshot_ts", response.json())

    def test_limit_validation(self):
        response = self.client.get("/v1/predictions/latest?limit=0")
        self.assertEqual(response.status_code, 422)

    def test_dashboard_html(self):
        response = self.client.get("/")
        self.assertEqual(response.status_code, 200)
        self.assertIn("WMATA", response.text)
        self.assertIn("TomTom", response.text)

    def test_routes_list(self):
        response = self.client.get("/v1/routes/list")
        self.assertEqual(response.status_code, 200)
        self.assertIn("F8", response.json()["routes"])

    def test_traffic_corridors_fallback(self):
        response = self.client.get("/v1/traffic/corridors")
        self.assertEqual(response.status_code, 200)
        body = response.json()
        self.assertIn("data", body)
        self.assertGreaterEqual(len(body["data"]), 16)

    def test_stream_status(self):
        response = self.client.get("/v1/stream/status")
        self.assertEqual(response.status_code, 200)
        body = response.json()
        self.assertIn("freshness", body)
        self.assertIn("pipeline_runs", body)

    def test_stream_events_sse_oneshot(self):
        response = self.client.get("/v1/stream/events?oneshot=true")
        self.assertEqual(response.status_code, 200)
        self.assertIn("text/event-stream", response.headers.get("content-type", ""))
        self.assertIn("event: connected", response.text)

    def test_multipage_routes_and_static_assets(self):
        for route in ("/", "/dashboard", "/live-map", "/root-cause", "/ml-forecast", "/pipeline"):
            resp = self.client.get(route)
            self.assertEqual(resp.status_code, 200, f"failed route {route}")
            self.assertIn("MetroPulse", resp.text)
        pipe_resp = self.client.get("/pipeline")
        for marker in (
            "ops-signal-strip",
            "ops-tier1-tbody",
            "ops-tier2-grid",
            "ops-tier3-strip",
            "ops-node-grid",
            "pipePerfChart",
            "ops-logs-tbody",
            "log-live-toggle-btn",
            "ops-log-json-panel",
        ):
            self.assertIn(marker, pipe_resp.text)
        css_resp = self.client.get("/static/styles.css")
        self.assertEqual(css_resp.status_code, 200)
        js_resp = self.client.get("/static/app.js")
        self.assertEqual(js_resp.status_code, 200)

    def test_ops_overview(self):
        def fake_fetch(url: str, timeout: float = 2.0):
            if "/api/monitoring/summary" in url:
                return {
                    "telegram_configured": True,
                    "last_probe_ts": 1795501869.0,
                    "services": {
                        "serving-api": {"up": True, "status": "ok", "duration_s": 0.004},
                        "nats": {"up": True, "status": "ok", "duration_s": 0.002},
                    },
                    "host": {
                        "cpu_percent": 4.5,
                        "cpu_cores": 8.0,
                        "cpu_used_cores": 0.36,
                        "memory_percent": 50.0,
                        "memory_used_gb": 8.0,
                        "memory_total_gb": 16.0,
                        "disk_percent": 60.0,
                        "disk_used_gb": 120.0,
                        "disk_total_gb": 200.0,
                    },
                    "metrics": {
                        "spock_replicating": [
                            {"labels": {"layer": "silver", "datname": "wmata", "subscription_name": "sub_1"}, "value": 1.0}
                        ],
                        "haproxy_active_servers": [
                            {"labels": {"proxy": "silver_rw_backend"}, "value": 1.0},
                            {"labels": {"proxy": "gold_rw_backend"}, "value": 1.0},
                        ],
                        "haproxy_server_status": [
                            {"labels": {"proxy": "silver_rw_backend", "server": "spock-silver-1"}, "value": 1.0},
                            {"labels": {"proxy": "silver_rw_backend", "server": "spock-silver-2"}, "value": 1.0},
                            {"labels": {"proxy": "gold_rw_backend", "server": "spock-gold-1"}, "value": 1.0},
                            {"labels": {"proxy": "gold_rw_backend", "server": "spock-gold-2"}, "value": 1.0},
                        ],
                        "pg_connections_by_layer": [
                            {"labels": {"layer": "infra"}, "value": 9.0},
                            {"labels": {"layer": "silver"}, "value": 6.0},
                        ],
                        "pg_dead_tuples_by_layer": [
                            {"labels": {"layer": "silver"}, "value": 12.0},
                        ],
                        "vm_scrape_targets": [
                            {"labels": {"job": "health-monitor"}, "value": 1.0},
                            {"labels": {"job": "haproxy"}, "value": 1.0},
                        ],
                        "tomtom_poll_requests": [
                            {"labels": {"mode": "realtime"}, "value": 140.0},
                        ],
                        "stream_events_total": [
                            {"labels": {"status": "processed"}, "value": 42.0},
                        ],
                        "stream_processing_lag": [
                            {"labels": {"bucket": "wmata"}, "value": 1.5},
                        ],
                        "inference_scored_total": [
                            {"labels": {"model_version": "v1"}, "value": 125.0},
                        ],
                        "alert_notifications_total": [
                            {"labels": {"status": "FIRING"}, "value": 2.0},
                        ],
                        "container_cpu_pct": [
                            {"labels": {"name": "wmata-lateness-serving-api-1"}, "value": 2.4}
                        ],
                        "container_memory_bytes": [
                            {"labels": {"name": "wmata-lateness-serving-api-1"}, "value": 104857600.0}
                        ],
                    },
                }
            if "/api/v1/rules" in url:
                return {
                    "data": {
                        "groups": [
                            {
                                "name": "wmata_platform_alerts",
                                "rules": [
                                    {
                                        "name": "ServiceDown",
                                        "state": "firing",
                                        "health": "ok",
                                        "labels": {"severity": "critical"},
                                        "annotations": {"summary": "Down"},
                                        "alerts": [{"state": "firing", "annotations": {"summary": "Down"}}],
                                    }
                                ],
                            }
                        ]
                    }
                }
            return None

        with patch.object(main, "_fetch_json_url", side_effect=fake_fetch):
            response = self.client.get("/v1/ops/overview")

        self.assertEqual(response.status_code, 200)
        body = response.json()
        self.assertTrue(body["monitor"]["reachable"])
        self.assertTrue(body["monitor"]["telegram_configured"])
        self.assertEqual(body["monitor"]["up_count"], 2)
        self.assertEqual(body["monitor"]["host"]["memory_used_gb"], 8.0)
        self.assertEqual(body["alerts"]["firing_count"], 1)
        self.assertEqual(body["replication"]["spock"][0]["is_replicating"], 1)
        self.assertEqual(body["replication"]["haproxy"][0]["active_servers"], 1)
        self.assertEqual(body["resources"]["top_memory"][0]["name"], "serving-api")
        self.assertEqual(body["pipeline_performance"]["by_job"][0]["job_name"], "silver_consumer")
        self.assertEqual(body["pipeline_performance"]["recent_errors"][0]["run_id"], "run-fail-1")
        self.assertEqual(body["data_quality"]["summary"]["pass"], 1)
        self.assertEqual(body["services_tiered"]["overall_state"], "critical")
        self.assertEqual(len(body["services_tiered"]["tier1"]), 11)
        self.assertEqual(len(body["services_tiered"]["tier2"]), 8)
        self.assertEqual(body["services_tiered"]["vm_targets"]["up"], 2)
        self.assertEqual(len(body["replication"]["nodes"]), 4)
        self.assertEqual(body["replication"]["pg_connections"]["infra"], 9)
        self.assertEqual(body["stream_telemetry"]["tomtom_quota_used"], 140)
        self.assertEqual(body["stream_telemetry"]["inference_scored_total"], 125)
        self.assertEqual(body["alerts"]["notifications"]["firing"], 2)

    def test_ops_logs(self):
        ndjson = (
            json.dumps(
                {
                    "_time": "2026-11-24T09:00:00Z",
                    "level": "ERROR",
                    "service": "stream-inference",
                    "run_id": "run-abc",
                    "log_format": "json",
                    "error_type": "RuntimeError",
                    "_msg": "Inference failed",
                }
            )
            + "\n"
        ).encode("utf-8")

        class FakeResp:
            def __enter__(self):
                return self

            def __exit__(self, *args):
                return False

            def read(self):
                return ndjson

        with patch("main.urllib.request.urlopen", return_value=FakeResp()) as mock_open:
            response = self.client.get(
                "/v1/ops/logs?service=stream-inference&level=ERROR&run_id=run-abc&log_format=json&q=failed&limit=10"
            )

        self.assertEqual(response.status_code, 200)
        body = response.json()
        self.assertTrue(body["reachable"])
        self.assertEqual(body["count"], 1)
        self.assertEqual(body["logs"][0]["service"], "stream-inference")
        self.assertEqual(body["logs"][0]["run_id"], "run-abc")
        self.assertIn('service:"stream-inference"', body["query"])
        self.assertIn('level:"ERROR"', body["query"])
        self.assertTrue(mock_open.called)

    def test_analytics_root_cause(self):
        response = self.client.get(
            "/v1/analytics/root-cause?start_date=2020-02-01&end_date=2020-02-08"
        )
        self.assertEqual(response.status_code, 200)
        body = response.json()
        for key in (
            "executive_summary",
            "delay_distribution",
            "progress_curve",
            "congestion_tiers",
            "driver_attribution",
            "incident_breakdown",
            "feature_drivers",
            "route_diagnostics",
            "freshness",
        ):
            self.assertIn(key, body)
        self.assertEqual(len(body["delay_distribution"]), 5)
        self.assertEqual(len(body["progress_curve"]), 5)

    def test_unauthenticated_blocked_on_api_but_health_and_login_open(self):
        anon = TestClient(main.app)
        self.assertEqual(anon.get("/health").status_code, 200)
        login_page = anon.get("/login")
        self.assertEqual(login_page.status_code, 200)
        for marker in (
            "auth-gate",
            "login-form",
            "demo-role-card",
            "pipeline-locked-view",
            "admin-governance-panel",
        ):
            self.assertIn(marker, login_page.text)
        # Credentials live in .env only; the login page must never publish them.
        for secret_marker in ("Admin@Metro2026!", "Analyst@Metro2026!", "AUTH_ADMIN_PASSWORD="):
            self.assertNotIn(secret_marker, login_page.text)

        me = anon.get("/v1/auth/me")
        self.assertEqual(me.status_code, 200)
        self.assertFalse(me.json()["authenticated"])
        self.assertIsNone(me.json()["user"])

        for protected in (
            "/v1/routes/list",
            "/v1/freshness",
            "/v1/traffic/corridors",
            "/v1/stream/status",
            "/v1/ops/overview",
            "/v1/ops/logs",
            "/v1/admin/users",
            "/v1/admin/audit",
        ):
            self.assertEqual(anon.get(protected).status_code, 401, f"expected 401 for {protected}")

    def test_invalid_login_rejected(self):
        anon = TestClient(main.app)
        bad = anon.post(
            "/v1/auth/login",
            json={"identifier": "admin@metropulse.dc", "password": "WrongPassword123!"},
        )
        self.assertEqual(bad.status_code, 401)
        self.assertIn("Invalid credentials", bad.json()["detail"])

    def test_login_lockout_after_repeated_failures(self):
        attacker = TestClient(main.app)
        with patch.object(main, "client_ip_of", return_value="198.51.100.77"):
            for _ in range(main.auth_mod._RATE_LIMIT_MAX_FAILURES):
                resp = attacker.post(
                    "/v1/auth/login",
                    json={"identifier": "admin@metropulse.dc", "password": "WrongPassword123!"},
                )
                self.assertEqual(resp.status_code, 401)

            # Correct password is refused while the lockout window is active.
            locked = attacker.post(
                "/v1/auth/login",
                json={"identifier": "admin@metropulse.dc", "password": ADMIN_PASSWORD},
            )
            self.assertEqual(locked.status_code, 429)
            self.assertEqual(locked.headers.get("retry-after"), "300")
            self.assertIn("Too many failed login attempts", locked.json()["detail"])

        # A different client IP is not affected by another client's failures.
        with patch.object(main, "client_ip_of", return_value="198.51.100.78"):
            clean = attacker.post(
                "/v1/auth/login",
                json={"identifier": "admin@metropulse.dc", "password": ADMIN_PASSWORD},
            )
            self.assertEqual(clean.status_code, 200)

        audit = self.client.get("/v1/admin/audit?limit=50").json()["entries"]
        self.assertIn("login_rate_limited", [e["event"] for e in audit])

    def test_forwarded_for_is_ignored_without_trust_proxy(self):
        request = SimpleNamespace(
            headers={"x-forwarded-for": "203.0.113.9, 10.0.0.1"},
            client=SimpleNamespace(host="172.18.0.1"),
        )
        self.assertEqual(main.auth_mod.client_ip_of(request), "172.18.0.1")
        with patch.object(main.auth_mod, "_TRUST_PROXY", True):
            self.assertEqual(main.auth_mod.client_ip_of(request), "203.0.113.9")

    def test_auth_module_fails_closed_without_secrets(self):
        with self.assertRaises(RuntimeError) as missing:
            main.auth_mod._require_env("AUTH_DOES_NOT_EXIST_FOR_TEST", 32)
        self.assertIn("AUTH_DOES_NOT_EXIST_FOR_TEST", str(missing.exception))

        with patch.dict(os.environ, {"AUTH_TOO_SHORT_FOR_TEST": "short"}):
            with self.assertRaises(RuntimeError):
                main.auth_mod._require_env("AUTH_TOO_SHORT_FOR_TEST", 32)

    def test_non_admin_rbac_allows_transit_blocks_ops_and_admin(self):
        analyst = TestClient(main.app)
        resp = analyst.post(
            "/v1/auth/login",
            json={"identifier": "analyst@metropulse.dc", "password": ANALYST_PASSWORD},
        )
        self.assertEqual(resp.status_code, 200)
        payload = resp.json()
        self.assertTrue(payload["authenticated"])
        self.assertEqual(payload["user"]["role"], "user")
        self.assertFalse(payload["user"]["is_admin"])

        me = analyst.get("/v1/auth/me").json()
        self.assertTrue(me["authenticated"])
        self.assertEqual(me["user"]["username"], "analyst")

        # Allowed transit & streaming routes
        self.assertEqual(analyst.get("/v1/routes/list").status_code, 200)
        self.assertEqual(analyst.get("/v1/traffic/corridors").status_code, 200)
        self.assertEqual(analyst.get("/v1/stream/events?oneshot=true").status_code, 200)
        st = analyst.get("/v1/stream/status")
        self.assertEqual(st.status_code, 200)
        self.assertEqual(st.json()["pipeline_runs"], [])

        # Blocked ops & admin routes (403 Forbidden)
        for admin_path in (
            "/v1/ops/overview",
            "/v1/ops/logs",
            "/v1/admin/users",
            "/v1/admin/audit",
            "/v1/admin/dlq",
            "/v1/admin/export/predictions",
        ):
            res = analyst.get(admin_path)
            self.assertEqual(res.status_code, 403, f"expected 403 for non-admin on {admin_path}")

    def test_admin_governance_endpoints_bearer_and_logout(self):
        users_resp = self.client.get("/v1/admin/users")
        self.assertEqual(users_resp.status_code, 200)
        users = users_resp.json()["users"]
        self.assertEqual(len(users), 2)
        for u in users:
            self.assertNotIn("password_hash", u)
            self.assertNotIn("password", u)
            self.assertIn(u["rbac_role"], {"admin", "viewer"})
            self.assertEqual(u["can_ops"], u["is_admin"])

        dlq_resp = self.client.get("/v1/admin/dlq")
        self.assertEqual(dlq_resp.status_code, 200)
        self.assertEqual(dlq_resp.json()["dlq_stream"], "wmata-dlq")

        csv_resp = self.client.get("/v1/admin/export/predictions?limit=10")
        self.assertEqual(csv_resp.status_code, 200)
        self.assertIn("text/csv", csv_resp.headers.get("content-type", ""))
        self.assertIn("route_id,trip_key", csv_resp.text)

        audit_resp = self.client.get("/v1/admin/audit?limit=20")
        self.assertEqual(audit_resp.status_code, 200)
        events = [e["event"] for e in audit_resp.json()["entries"]]
        self.assertIn("login_success", events)
        self.assertIn("admin_export", events)

        # Bearer token works on a cookie-less client
        token = self.client.post(
            "/v1/auth/login",
            json={"identifier": "admin", "password": ADMIN_PASSWORD},
        ).json()["token"]
        bearer_client = TestClient(main.app)
        self.assertEqual(
            bearer_client.get("/v1/admin/users", headers={"Authorization": f"Bearer {token}"}).status_code,
            200,
        )

        # Logout invalidates cookie session
        out = self.client.post("/v1/auth/logout")
        self.assertEqual(out.status_code, 200)
        self.assertFalse(out.json()["authenticated"])
        self.assertIn("Max-Age=0", out.headers.get("set-cookie", ""))
        self.assertIn("HttpOnly", out.headers.get("set-cookie", ""))
        self.assertEqual(self.client.get("/v1/admin/users").status_code, 401)

    def test_traffic_corridors_realtime_plus_move_comparison_and_move_only(self):
        rt_sample = [
            {
                "corridor_id": "dc_16th_st_nw",
                "snapshot_ts": "2026-11-27T01:00:00+00:00",
                "corridor_name": "16th St NW & U St NW",
                "query_lat": 38.9169,
                "query_lon": -77.0365,
                "current_speed_kmh": 20.0,
                "free_flow_speed_kmh": 40.0,
                "speed_ratio": 0.5,
                "delay_sec": 95,
            }
        ]
        mv_sample = [
            {
                "corridor_id": "dc_16th_st_nw",
                "snapshot_ts": "2026-11-27T00:30:00+00:00",
                "corridor_name": "16th St NW & U St NW",
                "query_lat": 38.9169,
                "query_lon": -77.0365,
                "current_speed_kmh": 25.0,
                "free_flow_speed_kmh": 42.0,
                "speed_ratio": 0.595,
                "delay_sec": 65,
                "move_job_id": "7777",
                "move_source_type": "route_analysis",
                "sample_size": 550,
                "map_version": "2026.09",
            }
        ]

        # Both Real-Time + MOVE active: returns live row enriched with MOVE delta
        with (
            patch.object(main, "_fetch_latest_realtime_corridors", return_value=rt_sample),
            patch.object(main, "_fetch_latest_move_corridors", return_value=mv_sample),
        ):
            resp = self.client.get("/v1/traffic/corridors")
            self.assertEqual(resp.status_code, 200)
            body = resp.json()
            self.assertEqual(body["source"], "silver.traffic.tomtom_flow_segment+tomtom_move_corridor_stats")
            self.assertEqual(body["sources_active"], {"realtime": True, "move": True})
            self.assertEqual(body["realtime_count"], 1)
            self.assertEqual(body["move_count"], 1)
            row = body["data"][0]
            self.assertEqual(row["data_source"], "realtime+move")
            self.assertEqual(row["move_avg_speed_kmh"], 25.0)
            self.assertEqual(row["speed_vs_move_delta_kmh"], -5.0)
            self.assertEqual(row["speed_vs_move_delta_pct"], -20.0)

            mv_resp = self.client.get("/v1/traffic/move-stats")
            self.assertEqual(mv_resp.status_code, 200)
            self.assertEqual(mv_resp.json()["count"], 1)
            self.assertEqual(mv_resp.json()["data"][0]["move_job_id"], "7777")

        # MOVE-only fallback: seamlessly populates corridor data when realtime is empty
        with (
            patch.object(main, "_fetch_latest_realtime_corridors", return_value=[]),
            patch.object(main, "_fetch_latest_move_corridors", return_value=mv_sample),
        ):
            resp2 = self.client.get("/v1/traffic/corridors")
            self.assertEqual(resp2.status_code, 200)
            body2 = resp2.json()
            self.assertEqual(body2["source"], "silver.traffic.tomtom_move_corridor_stats")
            self.assertEqual(body2["sources_active"], {"realtime": False, "move": True})
            self.assertEqual(body2["data"][0]["data_source"], "move")

    def test_prediction_payload_validation_valid_and_malformed(self):
        valid = self.client.post(
            "/v1/predictions/validate",
            json={"trip_key": "t1|2026-12-01", "route_id": "70", "deviation_now": 3.5, "progress_pct": 0.7, "speed_kmh": 22.0},
        )
        self.assertEqual(valid.status_code, 200)
        self.assertEqual(valid.json()["status"], "success")
        self.assertEqual(valid.json()["route_id"], "70")

        malformed = self.client.post(
            "/v1/predictions/validate",
            json={"trip_key": "", "route_id": "70", "deviation_now": 999.0, "progress_pct": 1.8},
        )
        self.assertEqual(malformed.status_code, 422)
        self.assertEqual(malformed.json()["detail"]["status"], "error")
        self.assertGreaterEqual(len(malformed.json()["detail"]["errors"]), 3)


class SecurityRbacTest(unittest.TestCase):
    def setUp(self):
        self._env_patch = patch.dict(
            os.environ,
            {
                "API_AUTH_ENABLED": "true",
                "API_VIEWER_KEY": "test-viewer-key",
                "API_OPERATOR_KEY": "test-operator-key",
                "API_ADMIN_KEY": "test-admin-key",
            },
        )
        self._env_patch.start()
        with main._AUDIT_LOCK:
            main._AUDIT_LOG.clear()
        main.app.dependency_overrides[main.get_conn] = fake_conn
        self.client = TestClient(main.app)

    def tearDown(self):
        main.app.dependency_overrides.clear()
        self._env_patch.stop()

    def test_public_routes_and_unauthenticated_401(self):
        self.assertEqual(self.client.get("/health").status_code, 200)
        self.assertEqual(self.client.get("/").status_code, 200)

        for ep in ("/v1/freshness", "/v1/ops/overview", "/v1/ops/logs", "/v1/admin/audit"):
            resp = self.client.get(ep)
            self.assertEqual(resp.status_code, 401, f"expected 401 for {ep}")

        bad = self.client.get("/v1/freshness", headers={"X-API-Key": "wrong-key"})
        self.assertEqual(bad.status_code, 401)

    def test_viewer_role_403_on_operator_and_admin(self):
        hdr = {"X-API-Key": "test-viewer-key"}
        me = self.client.get("/v1/auth/me", headers=hdr)
        self.assertEqual(me.status_code, 200)
        self.assertEqual(me.json()["role"], "viewer")
        self.assertFalse(me.json()["permissions"]["ops_observability"])

        self.assertEqual(self.client.get("/v1/freshness", headers=hdr).status_code, 200)
        self.assertEqual(
            self.client.get("/v1/stream/events?oneshot=true&api_key=test-viewer-key").status_code,
            200,
        )
        self.assertEqual(self.client.get("/v1/ops/overview", headers=hdr).status_code, 403)
        self.assertEqual(self.client.get("/v1/ops/logs", headers=hdr).status_code, 403)
        self.assertEqual(self.client.get("/v1/admin/audit", headers=hdr).status_code, 403)
        self.assertEqual(self.client.post("/v1/admin/test-alert", headers=hdr).status_code, 403)

    def test_operator_role_403_on_admin_but_200_on_ops(self):
        hdr = {"Authorization": "Bearer test-operator-key"}
        with patch.object(main, "_fetch_json_url", return_value=None):
            self.assertEqual(self.client.get("/v1/ops/overview", headers=hdr).status_code, 200)
        with patch.object(main, "_query_vl_logs", return_value={"query": "*", "reachable": True, "count": 0, "logs": []}):
            self.assertEqual(self.client.get("/v1/ops/logs", headers=hdr).status_code, 200)
        self.assertEqual(self.client.get("/v1/admin/audit", headers=hdr).status_code, 403)
        self.assertEqual(self.client.get("/v1/admin/config-summary", headers=hdr).status_code, 403)
        self.assertEqual(self.client.post("/v1/admin/test-alert", headers=hdr).status_code, 403)

    def test_admin_audit_and_config_summary(self):
        # Trigger one 401 and one 403 first
        self.client.get("/v1/ops/overview")
        self.client.get("/v1/admin/audit", headers={"X-API-Key": "test-viewer-key"})

        adm = {"X-API-Key": "test-admin-key"}
        cfg = self.client.get("/v1/admin/config-summary", headers=adm)
        self.assertEqual(cfg.status_code, 200)
        self.assertTrue(cfg.json()["auth_enabled"])
        self.assertEqual(cfg.json()["roles_configured"], ["admin", "operator", "viewer"])

        audit = self.client.get("/v1/admin/audit?limit=10", headers=adm)
        self.assertEqual(audit.status_code, 200)
        events = audit.json()["events"]
        statuses = {e["status_code"] for e in events}
        self.assertIn(401, statuses)
        self.assertIn(403, statuses)
        self.assertIn(200, statuses)

    def test_security_response_headers_and_csp(self):
        health = self.client.get("/health")
        self.assertEqual(health.status_code, 200)
        self.assertEqual(health.headers.get("x-content-type-options"), "nosniff")
        self.assertEqual(health.headers.get("x-frame-options"), "DENY")
        self.assertEqual(health.headers.get("referrer-policy"), "strict-origin-when-cross-origin")
        self.assertEqual(health.headers.get("cross-origin-opener-policy"), "same-origin")
        csp = health.headers.get("content-security-policy", "")
        self.assertIn("frame-ancestors 'none'", csp)
        self.assertIn("https://tile.openstreetmap.org", csp)

        v1 = self.client.get("/v1/admin/config-summary", headers={"X-API-Key": "test-admin-key"})
        self.assertEqual(v1.status_code, 200)
        self.assertEqual(v1.headers.get("cache-control"), "no-store")

    def test_jwt_jti_revocation_blocks_token_and_cookie_replay_after_logout(self):
        c1 = TestClient(main.app)
        login = c1.post("/v1/auth/login", json={"identifier": "admin", "password": ADMIN_PASSWORD})
        self.assertEqual(login.status_code, 200)
        token = login.json()["token"]
        cookie_val = c1.cookies.get("metropulse_session")
        self.assertEqual(token, cookie_val)

        # Bearer and cookie both work before logout
        self.assertEqual(
            TestClient(main.app).get("/v1/admin/users", headers={"Authorization": f"Bearer {token}"}).status_code,
            200,
        )

        # Logout revokes jti server-side
        out = TestClient(main.app).post("/v1/auth/logout", headers={"Authorization": f"Bearer {token}"})
        self.assertEqual(out.status_code, 200)
        self.assertTrue(out.json().get("revoked"))

        # Replaying old Bearer token or old cookie fails closed with 401
        self.assertEqual(
            TestClient(main.app).get("/v1/admin/users", headers={"Authorization": f"Bearer {token}"}).status_code,
            401,
        )
        replay_cookie_client = TestClient(main.app)
        replay_cookie_client.cookies.set("metropulse_session", cookie_val)
        self.assertEqual(replay_cookie_client.get("/v1/admin/users").status_code, 401)


if __name__ == "__main__":
    unittest.main()
