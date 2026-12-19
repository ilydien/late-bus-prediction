# F-11 experiment and versioning report

## Model versions (current active MLflow registry)

All 2020 ablation experiments below evaluate on the exact same held-out test day (`2020-01-10`, 80,993 rows) using `TRAIN_MAX_DATE=2020-01-10`, `TRAIN_MIN_DAYS=3`, `TRAIN_VALID_DAYS=1`, `TRAIN_TEST_DAYS=1`:

| Version / Model | Run Name / ID | Features | MAE | RMSE | R² | F1 late >5 |
|---|---|---:|---:|---:|---:|---:|
| Baseline `route_hour` | logged on test split | 2 | 4.9388 | 7.7514 | -0.0450 | 0.4078 |
| Baseline `persistence` | logged on test split | 1 | 2.6202 | 4.0538 | 0.7142 | 0.7048 |
| `v1` | `lgbm-trip-delay-live-bootstrap` | — | 0.0553 | 0.2902 | — | — |
| `v2` (**@champion**) | `lgbm-trip-delay-2020-01-10-without_ddot` (`3a43e47c6050425a831d158aba746e9d`) | 17 | **2.2733** | **3.4350** | **0.7948** | **0.7448** |
| `v3` (**@challenger**) | `lgbm-trip-delay-2020-01-10-with_ddot` (`d287fd7678b64e45864e6f4d8d537d3f`) | 22 | 2.2955 | 3.4829 | 0.7890 | 0.7409 |

*(Note: `v1` was the initial bootstrap stub trained on live pre-reconciled rows where `target_deviation_15m == deviation_now`; `v2` and `v3` are real 15-minute-ahead LightGBM models over the 2020 archive, both outperforming `baseline_persistence` by ~13% MAE.)*

## Ablation & Promotion State (`ml/promote_model.py`)

- `v2` (`without_ddot`, 17 features, `feature_hash=56379d5ad9a78198`) was promoted as `@champion` (`--init-champion`).
- `v3` (`with_ddot`, 22 features including 5 DDOT spatial features, `feature_hash=46fe13e56672f9e2`) was evaluated against `@champion=v2` via `promote_model.py --candidate-version 3`:
  - Output: `candidate=v3 champion=v2 mae=2.2955/2.2733 rmse=3.4829/3.4350 f1=0.7409/0.7448 checks(mae=False,rmse=True,f1=True) promote=False`
  - Result: **`champion=v2`** kept (`stream-inference` actively scores live buses using `v2`); **`challenger=v3`** assigned for comparison in MLflow `:5000`.
- Promotion gate rule: MAE improvement ≥ 2.5%, RMSE ≤ +2%, F1 drop ≤ 0.01.

## Split

```text
train : 2020-01-06 .. 2020-01-08  (259,022 rows)
valid : 2020-01-09                (89,029 rows)
test  : 2020-01-10                (80,993 rows)
```

Artifacts logged per run:

```text
feature_contract.json
route_categories.json
model/
```

## Stream & Test Inference Integration

- Live `stream-inference` loads `models:/trip_delay_lgbm@champion` (`v2`) and scores 1,000 recent Gold rows per event-driven cycle into `public.model_predictions` (tagging `model_version='v2'`, `inference_run_id`, `status='success'`).
- Both `2020-01-10` evaluation runs wrote 80,993 test rows each to `public.model_predictions` and `public.model_performance_daily`.

## Evidence queries

```sql
SELECT model_version, count(*), max(predicted_at)
FROM public.model_predictions
GROUP BY model_version
ORDER BY max(predicted_at) DESC;
```

```sql
SELECT service_date, model_version, n_predictions, mae, rmse, accuracy_late_5
FROM public.model_performance_daily
ORDER BY service_date DESC, model_version
LIMIT 10;
```
