# Runbook: Data Quality Gate & Quarantine

Operasi kualitas data: menjalankan/mengulang gate, membaca laporan, menangani
baris quarantine, dan maintenance tabel. Terkait alert `PipelineJobFailed`
(asset `data_quality_audit`) dan `ServiceDown`/`ResourceHigh`.

Referensi kode: `quality/checks.py`, `quality/gx_gate.py`,
`quality/quarantine.py`, `gold/finalize_gold.py`, `dagster/assets/quality_audit.py`,
`tools/maintenance.sh`, `docs/data_quality.md`, `docs/great_expectations.md`.

---

## 1. Cek Cepat

```bash
# Laporan terakhir
cat quality/reports/latest.json | jq '.summary, (.results[] | select(.status != "pass"))'
cat quality/reports/gx_latest.json | jq '.success'

# Riwayat audit di DB
docker compose -f compose.dev.yaml --profile dev exec -T spock-gold-1 \
  psql -U postgres -d wmata -c \
  "SELECT run_id, checked_at, summary FROM public.data_quality_runs ORDER BY checked_at DESC LIMIT 5;"

# Isi quarantine
docker compose -f compose.dev.yaml --profile dev exec -T spock-gold-1 \
  psql -U postgres -d wmata -c \
  "SELECT dataset, reason, count(*) FROM public.data_quality_quarantine GROUP BY 1,2 ORDER BY 3 DESC;"

# Sisa baris di staging
docker compose -f compose.dev.yaml --profile dev exec -T spock-gold-1 \
  psql -U postgres -d wmata -At \
  -c "SELECT count(*) FROM public.trip_delay_features_staging;"

# Log audit terakhir
docker compose -f compose.dev.yaml --profile dev logs --tail=100 dagster-user-code | grep -i quality
```

Metrik: `wmata_pipeline_job_runs_total{status="failed"}`,
`wmata_stream_events_total{status="..."}`; panel dashboard `/pipeline`.

---

## 2. Diagnosa

| Gejala | Penyebab umum | Cek |
|---|---|---|
| `quality.checks` gagal (critical) | data Silver/Gold kosong, null/range violation, freshness basi | `results[]` dengan `status=fail`, `check_name`, `observed`, `threshold` |
| GX gate gagal | ekspektasi schema/kolom/range tidak terpenuhi | `gx_latest.json` |
| Staging tidak kosong setelah finalize | merge gagal di tengah atau ada baris invalid lolos | count staging, `bad_left_in_staging` |
| Quarantine membengkak | perubahan sumber data / bug transformasi | group by `reason`, `dataset` |
| `pipeline_runs` status `failed` | gate menghentikan job sebelum merge | kolom `error` run terkait |

---

## 3. Tindakan Pemulihan

### 3.1 Jalankan ulang quality gate manual

```bash
# Semua layer
docker exec -e PYTHONPATH=/opt/dagster/app \
  wmata-lateness-dagster-user-code-1 \
  python -m quality.checks --layer all

# Hanya gold staging (gagal bila ada critical)
docker exec -e PYTHONPATH=/opt/dagster/app \
  wmata-lateness-dagster-user-code-1 \
  python -m quality.checks --layer gold_staging --fail-on-critical

# GX gate
docker exec -e PYTHONPATH=/opt/dagster/app \
  wmata-lateness-dagster-user-code-1 \
  python -m quality.gx_gate --dataset staging --fail-on-error
docker exec -e PYTHONPATH=/opt/dagster/app \
  wmata-lateness-dagster-user-code-1 \
  python -m quality.gx_gate --dataset gold --fail-on-error
```

Atau lewat Dagster: materialize asset `data_quality_audit` / jalankan
`data_quality_audit_job`.

### 3.2 Tangani baris quarantine

```bash
# Lihat detail baris (reason, business_key, raw_payload)
docker compose -f compose.dev.yaml --profile dev exec -T spock-gold-1 \
  psql -U postgres -d wmata -c \
  "SELECT quarantine_id, dataset, business_key, reason, quarantined_at
   FROM public.data_quality_quarantine ORDER BY quarantined_at DESC LIMIT 20;"
```

- Jika aturan/transformasi yang salah: perbaiki kode/aturan, lalu jalankan
  backfill rentang terdampak (`docs/batch_runbook.md` § Backfill).
- Jika data sumber memang invalid: biarkan di quarantine (audit trail), jangan
  dihapus kecuali sudah diverifikasi. Hapus selektif hanya setelah keputusan
  tercatat.

### 3.3 Perbaiki & merge ulang Gold

```bash
# Materialize ulang fitur Gold (incremental/full otomatis dari watermark)
docker exec -e DAGSTER_HOME=/tmp/dagster_home \
  wmata-lateness-dagster-user-code-1 \
  sh -c 'mkdir -p /tmp/dagster_home && dagster asset materialize \
    -f /opt/dagster/app/definitions.py --select gold_trip_delay_features'
```

### 3.4 Maintenance tabel (dead tuples setelah upsert besar)

```bash
./tools/maintenance.sh            # VACUUM (ANALYZE) + quality audit
./tools/maintenance.sh --vacuum   # vacuum saja
./tools/maintenance.sh --quality  # audit saja
```

---

## 4. Verifikasi

```bash
# Ringkasan gate: fail=0 (warn boleh, terdokumentasi)
cat quality/reports/latest.json | jq '.summary'

# Tidak ada baris invalid tersisa di staging
docker compose -f compose.dev.yaml --profile dev exec -T spock-gold-1 \
  psql -U postgres -d wmata -At \
  -c "SELECT count(*) FROM public.trip_delay_features_staging;"

# Audit run sukses tercatat
docker compose -f compose.dev.yaml --profile dev exec -T spock-gold-1 \
  psql -U postgres -d wmata -c \
  "SELECT run_id, status, row_counts FROM public.pipeline_runs
   WHERE job_name='data_quality_audit' ORDER BY started_at DESC LIMIT 3;"
```

Baseline sehat: `total 32 / pass 31 / warn 1 / fail 0` (`docs/evidence_matrix.md` F-08).
Drill quarantine: `docs/f05_f08_f12_evidence.md` §2.

---

## 5. Batasan yang Diketahui

- Gate `fail_on_critical` menghentikan job sebelum merge; baris invalid
  dipindahkan ke quarantine hanya saat `gold/finalize_gold.py` dijalankan.
- `warn` tidak menggagalkan job, jadi perlu ditinjau manual.
- `quality.checks` membaca data langsung dari DB Silver/Gold; bila DB sedang
  failover, query bisa gagal sementara.
- VACUUM tidak berjalan otomatis terjadwal; jalankan `tools/maintenance.sh`
  setelah backfill/upsert besar (`docs/benchmark.md` § 4).

---

## 6. Referensi

- `quality/checks.py`, `quality/gx_gate.py`, `quality/quarantine.py`
- `gold/finalize_gold.py`, `dagster/assets/quality_audit.py`,
  `dagster/assets/retrain.py`
- `tools/maintenance.sh`
- `docs/data_quality.md`, `docs/great_expectations.md`,
  `docs/f05_f08_f12_evidence.md`, `docs/batch_runbook.md`
