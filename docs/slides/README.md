# Progress deck (8 slide)

Deck presentasi mingguan, dibuat lokal dengan `python-pptx` meniru gaya template
Canva tim (kanvas putih, judul besar, empat pilar berwarna dengan garis penghubung
dan kartu bertint).

| File | Isi |
|---|---|
| `build_deck.py` | generator deck (satu sumber kebenaran) |
| `deck_progress.pptx` | hasil, bisa dibuka di PowerPoint / di-upload ke Canva |
| `deck_progress.pdf` | versi siap presentasi / cetak |
| `assets/*.jpg` | tangkapan layar dashboard, MLflow, HAProxy |

> **Ukuran repo:** total `docs/slides/` ± 1,2 MB (gambar + PPTX + PDF),
> sehingga disimpan langsung di Git tanpa Git LFS. Regenerasi aset mengikuti
> langkah di bawah.

## Cara membangun ulang

```bash
python3 -m pip install python-pptx     # sekali saja
python3 docs/slides/build_deck.py
soffice --headless --convert-to pdf --outdir docs/slides docs/slides/deck_progress.pptx
```

## Yang perlu diisi manual

1. **Identitas** — ubah `GROUP_LABEL`, `MEMBERS`, `DECK_DATE` di bagian atas
   `build_deck.py`, lalu jalankan ulang (deck di-regenerate otomatis).
2. **Screenshot Telegram** — slide 5 punya kotak placeholder. Setelah deck dibuka,
   klik kanan kotak → *Change Picture* → pilih tangkapan layar chat bot.
   Sensor nama bot dan chat ID sebelum menempel.
3. Kalau ingin menambah slide, cukup tambah fungsi `slide_*` baru dan panggil di
   `main()`.

## Memindahkan ke Canva

`File → Upload` di Canva, pilih `deck_progress.pptx`. Canva mengonversinya menjadi
desain yang bisa diedit (teks, bentuk, dan gambar tetap terpisah), sehingga bisa
dipoles dengan aset/tema yang sudah dipakai template lama.

## Isi deck

| # | Slide |
|---|---|
| 1 | Cover + 4 pilar (Data · Streaming · ML · Observability) |
| 2 | Status requirement: 18 ✅ / 2 🟡 / 0 ❌ + chip F-01…F-20 |
| 3 | Enam blok pekerjaan minggu ini |
| 4 | Bukti runtime (dashboard + angka Gold/MLflow) |
| 5 | Alerting: 10 rule + placeholder Telegram |
| 6 | Keamanan: sesi + API key, lockout, fail-closed, hasil uji 401/403/429 |
| 7 | Recovery drill + benchmark |
| 8 | Kendala terbuka + rencana berikutnya |

Semua angka diambil dari kondisi nyata: `docs/evidence_matrix.md`,
`docs/benchmark.md`, `docs/recovery_runbook.md`, `docs/security_audit.md`.
