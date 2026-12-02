#!/usr/bin/env python3
"""Benchmark harness (TBP F-19).

Collects, in one consistent run:
  1. batch throughput      -> public.pipeline_runs (rows / duration per job)
  2. stream freshness      -> VictoriaMetrics range samples of stream lag/freshness
  3. serving latency       -> N timed requests to serving-api (p50/p95)
  4. resource usage        -> docker stats snapshot + DB/object storage size

Usage:
  python tools/benchmark.py --label persistent --out docs/benchmark_results.csv
  python tools/benchmark.py --label submit --out docs/benchmark_results.csv --append

The CSV is append-only so before/after runs stay comparable (same hardware,
same sample counts, warm-up disabled for the very first request).
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import statistics
import subprocess
import time
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
API_URL = os.environ.get("BENCH_API_URL", "http://127.0.0.1:18000")
VM_URL = os.environ.get("BENCH_VM_URL", "http://127.0.0.1:8428")
COMPOSE = ["docker", "compose", "-f", str(ROOT / "compose.dev.yaml"), "--profile", "dev"]


def _env_file() -> dict[str, str]:
    path = ROOT / ".env"
    out: dict[str, str] = {}
    if path.exists():
        for line in path.read_text().splitlines():
            if "=" in line and not line.strip().startswith("#"):
                k, v = line.split("=", 1)
                out[k.strip()] = v.strip()
    return out


ENV = _env_file()
API_KEY = ENV.get("API_OPERATOR_KEY", "")


def psql(svc: str, db: str, sql: str) -> str:
    cmd = COMPOSE + ["exec", "-T", svc, "psql", "-U", "postgres", "-d", db, "-At", "-c", sql]
    return subprocess.check_output(cmd, text=True).strip()


def vm_query_range(expr: str, minutes: int = 30) -> list[float]:
    end = int(time.time())
    start = end - minutes * 60
    params = urllib.parse.urlencode({"query": expr, "start": start, "end": end, "step": "15s"})
    url = f"{VM_URL}/api/v1/query_range?{params}"
    try:
        with urllib.request.urlopen(url, timeout=10) as resp:
            raw = json.loads(resp.read().decode())
    except Exception:
        return []
    values: list[float] = []
    for series in (raw.get("data") or {}).get("result") or []:
        for _, val in series.get("values") or []:
            try:
                values.append(float(val))
            except (TypeError, ValueError):
                continue
    return values


def pct(values: list[float], p: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    idx = min(len(ordered) - 1, max(0, int(round((p / 100.0) * (len(ordered) - 1)))))
    return round(ordered[idx], 3)


def http_latency(path: str, samples: int = 40) -> dict[str, float | None]:
    latencies: list[float] = []
    errors = 0
    headers = {"X-API-Key": API_KEY} if API_KEY else {}
    for i in range(samples):
        req = urllib.request.Request(f"{API_URL}{path}", headers=headers)
        t0 = time.perf_counter()
        try:
            with urllib.request.urlopen(req, timeout=10) as resp:
                resp.read()
                if resp.status >= 400:
                    errors += 1
        except Exception:
            errors += 1
            continue
        latencies.append((time.perf_counter() - t0) * 1000.0)
    return {
        "p50_ms": pct(latencies, 50),
        "p95_ms": pct(latencies, 95),
        "max_ms": round(max(latencies), 3) if latencies else None,
        "samples": len(latencies),
        "errors": errors,
    }


def batch_throughput() -> dict[str, object]:
    rows = psql(
        "spock-gold-1",
        "wmata",
        """
        SELECT coalesce(json_agg(t), '[]'::json)
        FROM (
          SELECT job_name,
                 count(*) AS runs,
                 round(avg(EXTRACT(EPOCH FROM (finished_at - started_at)))::numeric, 3) AS avg_sec,
                 round(max(EXTRACT(EPOCH FROM (finished_at - started_at)))::numeric, 3) AS max_sec
          FROM public.pipeline_runs
          WHERE finished_at IS NOT NULL AND lower(status) = 'success'
          GROUP BY job_name
          ORDER BY runs DESC
        ) t
        """,
    )
    per_job = json.loads(rows or "[]")
    silver_rows = psql(
        "spock-silver-1", "wmata", "SELECT count(*) FROM public.bus_trip_snapshot"
    )
    gold_rows = psql(
        "spock-gold-1", "wmata", "SELECT count(*) FROM public.model_predictions"
    )
    return {
        "per_job": per_job,
        "silver_bus_trip_snapshot_rows": int(silver_rows or 0),
        "gold_model_predictions_rows": int(gold_rows or 0),
    }


def docker_stats() -> dict[str, float]:
    out = subprocess.check_output(
        ["docker", "stats", "--no-stream", "--format", "{{.Name}}|{{.CPUPerc}}|{{.MemUsage}}"],
        text=True,
    )
    total_mb = 0.0
    containers = 0
    for line in out.strip().splitlines():
        parts = line.split("|")
        if len(parts) < 3:
            continue
        containers += 1
        # MemUsage looks like "123.4MiB / 1.5GiB"; parse only the used part.
        used = parts[2].split("/")[0].strip()
        num = "".join(ch for ch in used if ch.isdigit() or ch == ".")
        try:
            val = float(num)
        except ValueError:
            continue
        low = used.lower()
        if "gib" in low:
            val *= 1024.0
        elif "kib" in low:
            val /= 1024.0
        elif "b" in low and "mib" not in low and "gib" not in low:
            val /= (1024.0 * 1024.0)
        total_mb += val

    storage_mb = 0.0
    try:
        res = subprocess.run(
            [
                "docker", "run", "--rm",
                "-v", f"{ROOT / 'storage'}:/storage:ro",
                "docker.io/library/alpine:3.20",
                "du", "-sm", "/storage",
            ],
            capture_output=True, text=True, timeout=180,
        )
        if res.returncode == 0 and res.stdout.strip():
            storage_mb = float(res.stdout.split()[0])
    except Exception:
        storage_mb = 0.0

    return {
        "containers": containers,
        "total_container_mem_mb": round(total_mb, 1),
        "storage_dir_mb": round(storage_mb, 1),
    }


def running_consumer_mode() -> str:
    try:
        out = subprocess.check_output(
            COMPOSE + ["exec", "-T", "consumer", "printenv", "CONSUMER_SPARK_MODE"],
            text=True, stderr=subprocess.DEVNULL,
        ).strip()
        return out or "unknown"
    except Exception:
        return "unknown"


def collect(label: str) -> dict[str, object]:
    lag_samples = vm_query_range("wmata_stream_processing_lag_seconds")
    fresh_samples = vm_query_range(
        "time() - wmata_stream_last_event_timestamp{stream=~\"silver-.*|wmata-inference\"}"
    )
    fresh_latency = http_latency("/v1/freshness", samples=40)
    route_latency = http_latency(
        "/v1/routes/delay?start_date=2026-11-25&end_date=2026-12-01", samples=20
    )
    bt = batch_throughput()
    stats = docker_stats()
    return {
        "label": label,
        "measured_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "consumer_spark_mode": running_consumer_mode(),
        "stream_lag_p50_sec": pct(lag_samples, 50),
        "stream_lag_p95_sec": pct(lag_samples, 95),
        "stream_lag_samples": len(lag_samples),
        "stream_freshness_p50_sec": pct(fresh_samples, 50),
        "stream_freshness_p95_sec": pct(fresh_samples, 95),
        "stream_freshness_samples": len(fresh_samples),
        "api_freshness_p50_ms": fresh_latency["p50_ms"],
        "api_freshness_p95_ms": fresh_latency["p95_ms"],
        "api_routes_p50_ms": route_latency["p50_ms"],
        "api_routes_p95_ms": route_latency["p95_ms"],
        "api_errors": fresh_latency["errors"] + route_latency["errors"],
        "silver_bus_trip_snapshot_rows": bt["silver_bus_trip_snapshot_rows"],
        "gold_model_predictions_rows": bt["gold_model_predictions_rows"],
        "containers_running": stats["containers"],
        "container_mem_total_mb": stats["total_container_mem_mb"],
        "storage_dir_mb": stats["storage_dir_mb"],
        "batch_jobs": json.dumps(bt["per_job"]),
    }


def main() -> int:
    ap = argparse.ArgumentParser(description="F-19 benchmark snapshot")
    ap.add_argument("--label", required=True)
    ap.add_argument("--out", default="docs/benchmark_results.csv")
    ap.add_argument("--append", action="store_true")
    args = ap.parse_args()

    row = collect(args.label)
    out = ROOT / args.out
    out.parent.mkdir(parents=True, exist_ok=True)
    write_header = not args.append or not out.exists()
    with out.open("a", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(row.keys()))
        if write_header:
            writer.writeheader()
        writer.writerow(row)

    summary = {k: v for k, v in row.items() if k != "batch_jobs"}
    print(json.dumps(summary, indent=2))
    print("batch_jobs:", json.dumps(json.loads(row["batch_jobs"]), indent=2))
    print(f"csv: {out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
