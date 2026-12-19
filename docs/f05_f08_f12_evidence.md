# Evidence: F-05, F-08 (quarantine), F-12 (inference validation), F-01 (hardening)

Semua drill dijalankan pada stack `compose.dev.yaml` lokal, `2026-12-02`.

## 1. F-05 — Malformed + late event → DLQ

Dua event sengaja dipublikasikan ke `wmata.realtime.bronze_data`:

```json
{ "bad-json-payload"
```

```json
{
  "event_id": "drill-late-1",
  "event_time": "2026-01-01T00:00:00+00:00",
  "ingest_time": "2026-12-02T04:10:00+00:00",
  "payload_version": "v1",
  "source": "seaweedfs",
  "bucket": "wmata",
  "s3_key": "bronze_2026/bus_positions/drill_late.jsonl.gz",
  "etag": "drill-etag-late",
  "event_type": "create"
}
```

Hasil `python3 tools/replay_dlq.py --list --limit 5`:

```text
Stream=wmata-dlq messages=2 seq=35..36
  seq=35 bucket=wmata reason=malformed_json key=None
          err=Expecting property name enclosed in double quotes: line 1 column 2 (char 1)
  seq=36 bucket=wmata reason=late_event key=bronze_2026/bus_positions/drill_late.jsonl.gz
          err=event_time 2026-01-01T00:00:00+00:00 older than watermark
              2026-12-02T04:12:44+00:00 - 20m
```

Interpretasi: payload rusak tidak mematikan consumer, dan event di luar
`allowed_lateness` 20 menit dipisahkan ke DLQ (bukan dibuang diam-diam).

## 2. F-08 — Row-level quarantine

Baris invalid sengaja di-insert ke staging Gold:

```sql
INSERT INTO public.trip_delay_features_staging
  (trip_key, snapshot_ts, route_id, service_date,
   deviation_now, speed_kmh, progress_pct, target_deviation_15m)
VALUES ('drill-bad-trip|2026-12-02', '2026-12-02 04:00:00+00',
        '70', '2026-12-02', 5.0, 20.0, 0.5, 999.0);
```

Menjalankan quarantine:

```text
$ python3 -m quality.quarantine --dataset gold_staging --run-id drill-quar-1
{
  "run_id": "drill-quar-1",
  "dataset": "trip_delay_features_staging",
  "quarantined_count": 1,
  "reasons": { "out_of_range_target_deviation_15m": 1 }
}
```

Verifikasi DB:

```text
      quarantine_id      |           dataset           |                    business_key                     |              reason
-------------------------+-----------------------------+-----------------------------------------------------+-----------------------------------
 drill-quar-1:d874191085 | trip_delay_features_staging | drill-bad-trip|2026-12-02|2026-12-02 04:00:00+00:00 | out_of_range_target_deviation_15m

 bad_left_in_staging
---------------------
                   0
```

Kesimpulan: baris invalid **terlacak** (alasan + payload asli) dan **tidak masuk Gold**.
Hook otomatis terpasang di `gold/finalize_gold.py` dan `dagster/assets/retrain.py`.

## 3. F-12 — Valid vs malformed inference input

Endpoint kontrak: `POST /v1/predictions/validate` (role `viewer`).

| Input | Status | Respons |
|---|---|---|
| Valid (`deviation_now=4.0`, `progress_pct=0.7`, `speed_kmh=21.0`) | `200` | `{"status":"success", "predicted_delay_min":4.88, "predicted_late":0, ...}` |
| Malformed (`trip_key=""`, `deviation_now=999`, `progress_pct=1.8`) | `422` | `{"detail":{"status":"error","errors":["trip_key is required","deviation_now must be between -60.0 and 60.0","progress_pct must be between 0.0 and 1.0"]}}` |

Penolakan juga tercatat di VictoriaLogs (`job="/v1/predictions/validate"`,
`error_type="ValidationError"`).

## 4. F-01 — Healthcheck & resource budget

Healthcheck ditambahkan untuk `victorialogs`* , `vmalert`, `nats-nui`,
`nats-exporter`, dan `postgres-exporter-infra/silver/gold`.

```text
$ docker compose -f compose.dev.yaml --profile dev ps --format "{{.Service}} {{.Status}}" | grep -c healthy
33
$ curl -s localhost:8090/health | jq '.checks | length'
27   # 27/27 ok
```

`mem_limit` & `cpus` dipasang untuk 26 layanan; rincian dan estimasi
pertumbuhan ada di `docs/resource_budget.md`.

\* `victoria-logs` image berbasis scratch tanpa shell sehingga tidak punya
healthcheck bawaan; statusnya dipantau lewat probe HTTP `monitor` dan
target scrape VictoriaMetrics (`up`).

## 5. Regression tests

```text
$ pytest -q
94 passed, 1 skipped
```

Termasuk test `tests/test_quality_quarantine.py`,
`test_prediction_payload_validation_valid_and_malformed`,
`tests/test_merge_silver.py`, `test_security_response_headers_and_csp`, dan
`test_jwt_jti_revocation_blocks_token_and_cookie_replay_after_logout`.
