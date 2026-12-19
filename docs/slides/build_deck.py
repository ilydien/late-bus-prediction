#!/usr/bin/env python3
"""Build the weekly progress deck (8 slides) for the DABD project.

Visual language mirroring the team's Canva template:
white canvas, big Montserrat headline, four coloured pillars
(yellow / orange / magenta / blue) with connector lines and tinted cards.

Run:  python3 docs/slides/build_deck.py
Out:  docs/slides/deck_progress.pptx  (+ PDF via soffice)
"""

from __future__ import annotations

from pathlib import Path

from pptx import Presentation
from pptx.dml.color import RGBColor
from pptx.enum.shapes import MSO_SHAPE
from pptx.enum.text import MSO_ANCHOR, PP_ALIGN
from pptx.util import Emu, Inches, Pt

# --------------------------------------------------------------------------- #
# Editable metadata
# --------------------------------------------------------------------------- #
GROUP_LABEL = "Kelompok 4"
DECK_TITLE = "Late Bus Prediction"
DECK_SUBTITLE = "WMATA Real-Time Lateness Platform  ·  Progress Minggu Ini"
DECK_DATE = "2 Desember 2026"
MEMBERS = "Nama 1 (NIM)  ·  Nama 2 (NIM)  ·  Nama 3 (NIM)  ·  Nama 4 (NIM)"
REPO = "github.com/ilydien/late-bus-prediction"

HERE = Path(__file__).resolve().parent
ASSETS = HERE / "assets"

# --------------------------------------------------------------------------- #
# Design tokens (sampled from the Canva template)
# --------------------------------------------------------------------------- #
INK = RGBColor(0x1A, 0x1A, 0x1A)
GRAY = RGBColor(0x6B, 0x72, 0x80)
LINE = RGBColor(0xE5, 0xE7, 0xEB)
WHITE = RGBColor(0xFF, 0xFF, 0xFF)

PALETTE = [
    (RGBColor(0xF5, 0xB3, 0x01), RGBColor(0xFF, 0xF8, 0xE1)),  # yellow
    (RGBColor(0xE8, 0x59, 0x0C), RGBColor(0xFF, 0xF1, 0xE8)),  # orange
    (RGBColor(0xC2, 0x18, 0x5B), RGBColor(0xFC, 0xE4, 0xEC)),  # magenta
    (RGBColor(0x15, 0x65, 0xC0), RGBColor(0xE3, 0xF0, 0xFC)),  # blue
]
GREEN = RGBColor(0x05, 0x96, 0x69)
GREEN_TINT = RGBColor(0xEC, 0xFD, 0xF5)
AMBER = RGBColor(0xD9, 0x77, 0x06)
AMBER_TINT = RGBColor(0xFF, 0xFB, 0xEB)

HEAD_FONT = "Montserrat"
BODY_FONT = "Montserrat"

MARGIN = Inches(0.72)
SLIDE_W = Inches(13.333)
SLIDE_H = Inches(7.5)
CONTENT_W = SLIDE_W - 2 * MARGIN


# --------------------------------------------------------------------------- #
# primitives
# --------------------------------------------------------------------------- #
def new_slide(prs: Presentation):
    slide = prs.slides.add_slide(prs.slide_layouts[6])
    bg = slide.shapes.add_shape(MSO_SHAPE.RECTANGLE, 0, 0, SLIDE_W, SLIDE_H)
    bg.fill.solid()
    bg.fill.fore_color.rgb = WHITE
    bg.line.fill.background()
    bg.shadow.inherit = False
    return slide


def text(
    slide,
    value: str,
    left,
    top,
    width,
    height,
    *,
    size: int = 14,
    bold: bool = False,
    color=INK,
    font: str = BODY_FONT,
    align=PP_ALIGN.LEFT,
    anchor=MSO_ANCHOR.TOP,
    line_spacing: float = 1.0,
    space_after: int = 0,
):
    box = slide.shapes.add_textbox(left, top, width, height)
    tf = box.text_frame
    tf.word_wrap = True
    tf.vertical_anchor = anchor
    tf.margin_left = 0
    tf.margin_right = 0
    tf.margin_top = 0
    tf.margin_bottom = 0
    lines = value.split("\n")
    for idx, line in enumerate(lines):
        para = tf.paragraphs[0] if idx == 0 else tf.add_paragraph()
        para.alignment = align
        para.line_spacing = line_spacing
        para.space_after = Pt(space_after)
        run = para.add_run()
        run.text = line
        run.font.size = Pt(size)
        run.font.bold = bold
        run.font.name = font
        run.font.color.rgb = color
    return box


def shape(slide, kind, left, top, width, height, *, fill=WHITE, line=None, line_w=1.0, radius=None):
    shp = slide.shapes.add_shape(kind, left, top, width, height)
    if fill is None:
        shp.fill.background()
    else:
        shp.fill.solid()
        shp.fill.fore_color.rgb = fill
    if line is None:
        shp.line.fill.background()
    else:
        shp.line.color.rgb = line
        shp.line.width = Pt(line_w)
    shp.shadow.inherit = False
    if radius is not None and kind == MSO_SHAPE.ROUNDED_RECTANGLE:
        try:
            shp.adjustments[0] = radius
        except Exception:
            pass
    return shp


def slide_header(slide, title: str, subtitle: str | None = None, *, kicker: str | None = None):
    if kicker:
        text(slide, kicker.upper(), MARGIN, Inches(0.52), Inches(8.0), Inches(0.3),
             size=10, bold=True, color=GRAY)
    text(slide, title, MARGIN, Inches(0.78), Inches(10.6), Inches(0.9),
         size=40, bold=True, color=INK, line_spacing=0.95)
    if subtitle:
        text(slide, subtitle, MARGIN, Inches(1.58), Inches(10.9), Inches(0.34),
             size=13, color=GRAY, line_spacing=1.15)
    text(slide, GROUP_LABEL, SLIDE_W - MARGIN - Inches(2.2), Inches(0.58),
         Inches(2.2), Inches(0.3), size=11, color=GRAY, align=PP_ALIGN.RIGHT)
    # thin divider under header
    ln = slide.shapes.add_shape(MSO_SHAPE.RECTANGLE, MARGIN, Inches(1.94), CONTENT_W, Emu(9525))
    ln.fill.solid()
    ln.fill.fore_color.rgb = LINE
    ln.line.fill.background()
    ln.shadow.inherit = False


def footer(slide, page: int, note: str = REPO):
    text(slide, note, MARGIN, SLIDE_H - Inches(0.52), Inches(8.0), Inches(0.3),
         size=8.5, color=GRAY)
    text(slide, f"{page} / 8", SLIDE_W - MARGIN - Inches(1.2), SLIDE_H - Inches(0.52),
         Inches(1.2), Inches(0.3), size=8.5, color=GRAY, align=PP_ALIGN.RIGHT)


def pillars(slide, items, top, *, height=Inches(3.5), label_size=9.5, body_size=9.5):
    """Four coloured pillars: ring icon -> connector -> tinted card (template motif)."""
    gap = Inches(0.22)
    col_w = int((CONTENT_W - gap * 3) / 4)
    ring = Inches(0.98)
    for idx, item in enumerate(items):
        accent, tint = PALETTE[idx % 4]
        left = MARGIN + idx * (col_w + gap)

        # ring with big index numeral
        circle = shape(slide, MSO_SHAPE.OVAL, left + int((col_w - ring) / 2), top,
                       ring, ring, fill=WHITE, line=accent, line_w=3.0)
        tf = circle.text_frame
        tf.word_wrap = False
        para = tf.paragraphs[0]
        para.alignment = PP_ALIGN.CENTER
        run = para.add_run()
        run.text = item.get("badge", f"{idx + 1:02d}")
        run.font.size = Pt(17)
        run.font.bold = True
        run.font.name = HEAD_FONT
        run.font.color.rgb = accent

        # connector
        conn_top = top + ring
        line = slide.shapes.add_shape(MSO_SHAPE.RECTANGLE, left + int(col_w / 2) - Emu(12700),
                                      conn_top, Emu(25400), Inches(0.34))
        line.fill.solid()
        line.fill.fore_color.rgb = accent
        line.line.fill.background()
        line.shadow.inherit = False

        # card
        card_top = conn_top + Inches(0.34)
        card_h = top + height - card_top
        shape(slide, MSO_SHAPE.ROUNDED_RECTANGLE, left, card_top, col_w, card_h,
              fill=tint, line=None, radius=0.06)

        chip_w = min(col_w - Inches(0.2), Inches(2.9))
        shape(slide, MSO_SHAPE.RECTANGLE, left + int((col_w - chip_w) / 2),
              card_top + Inches(0.16), chip_w, Inches(0.32), fill=accent)

        text(slide, item["label"].upper(),
             left + int((col_w - chip_w) / 2), card_top + Inches(0.21), chip_w, Inches(0.24),
             size=label_size, bold=True, color=WHITE, align=PP_ALIGN.CENTER)

        text(slide, item["body"], left + Inches(0.16), card_top + Inches(0.58),
             col_w - Inches(0.32), card_h - Inches(0.74),
             size=body_size, color=GRAY, align=PP_ALIGN.CENTER, line_spacing=1.25,
             anchor=MSO_ANCHOR.MIDDLE)


def kpi_cards(slide, items, top, *, height=Inches(1.15), value_size=25, label_size=9):
    gap = Inches(0.18)
    col_w = int((CONTENT_W - gap * (len(items) - 1)) / len(items))
    for idx, (value, label, accent) in enumerate(items):
        left = MARGIN + idx * (col_w + gap)
        shape(slide, MSO_SHAPE.ROUNDED_RECTANGLE, left, top, col_w, height,
              fill=WHITE, line=LINE, line_w=1.0, radius=0.08)
        bar = slide.shapes.add_shape(MSO_SHAPE.RECTANGLE, left, top, Inches(0.055), height)
        bar.fill.solid()
        bar.fill.fore_color.rgb = accent
        bar.line.fill.background()
        bar.shadow.inherit = False
        text(slide, value, left + Inches(0.22), top + Inches(0.14), col_w - Inches(0.34),
             Inches(0.5), size=value_size, bold=True, color=INK)
        text(slide, label.upper(), left + Inches(0.22), top + height - Inches(0.42),
             col_w - Inches(0.34), Inches(0.34), size=label_size, bold=True, color=GRAY,
             line_spacing=1.1)


def table(slide, rows, left, top, width, col_widths, *, row_h=Inches(0.34),
          head_size=9, body_size=9, head_fill=RGBColor(0xF3, 0xF4, 0xF6)):
    n_rows = len(rows)
    n_cols = len(rows[0])
    shp = slide.shapes.add_table(n_rows, n_cols, left, top, width, row_h * n_rows)
    tbl = shp.table
    for idx, w in enumerate(col_widths):
        tbl.columns[idx].width = w
    for r in range(n_rows):
        tbl.rows[r].height = row_h
        for c in range(n_cols):
            cell = tbl.cell(r, c)
            cell.margin_left = Inches(0.09)
            cell.margin_right = Inches(0.05)
            cell.margin_top = Inches(0.03)
            cell.margin_bottom = Inches(0.03)
            cell.vertical_anchor = MSO_ANCHOR.MIDDLE
            cell.fill.solid()
            cell.fill.fore_color.rgb = head_fill if r == 0 else WHITE
            tf = cell.text_frame
            tf.word_wrap = True
            para = tf.paragraphs[0]
            run = para.add_run()
            run.text = str(rows[r][c])
            run.font.size = Pt(head_size if r == 0 else body_size)
            run.font.bold = r == 0
            run.font.name = BODY_FONT
            run.font.color.rgb = GRAY if r == 0 else INK
    return tbl


def badge(slide, label, left, top, *, accent=GREEN, tint=GREEN_TINT, size=8.5, width=None):
    width = width or Inches(1.05)
    shape(slide, MSO_SHAPE.ROUNDED_RECTANGLE, left, top, width, Inches(0.26),
          fill=tint, line=None, radius=0.5)
    text(slide, label.upper(), left, top + Inches(0.045), width, Inches(0.2),
         size=size, bold=True, color=accent, align=PP_ALIGN.CENTER)


def picture_fit(slide, path, left, top, width, height):
    """Place an image inside the box preserving aspect ratio (centre-cropped)."""
    from PIL import Image

    if not Path(path).exists():
        shape(slide, MSO_SHAPE.ROUNDED_RECTANGLE, left, top, width, height,
              fill=RGBColor(0xF7, 0xF8, 0xFA), line=LINE, radius=0.04)
        text(slide, "screenshot menyusul", left, top + height / 2 - Inches(0.15),
             width, Inches(0.3), size=9, color=GRAY, align=PP_ALIGN.CENTER)
        return
    with Image.open(path) as im:
        iw, ih = im.size
    box_ratio = width / height
    img_ratio = iw / ih
    pic = slide.shapes.add_picture(str(path), left, top, width=width, height=height)
    if img_ratio > box_ratio:
        # crop left/right
        excess = (1 - box_ratio / img_ratio) / 2
        pic.crop_left = excess
        pic.crop_right = excess
    else:
        excess = (1 - img_ratio / box_ratio) / 2
        pic.crop_top = excess
        pic.crop_bottom = excess
    pic.line.color.rgb = LINE
    pic.line.width = Pt(1)


# --------------------------------------------------------------------------- #
# slides
# --------------------------------------------------------------------------- #
def slide_cover(prs):
    slide = new_slide(prs)

    text(slide, DECK_DATE.upper(), MARGIN, Inches(0.62), Inches(6.0), Inches(0.3),
         size=10, bold=True, color=GRAY)
    text(slide, GROUP_LABEL, SLIDE_W - MARGIN - Inches(3.0), Inches(0.62), Inches(3.0),
         Inches(0.3), size=11, color=GRAY, align=PP_ALIGN.RIGHT)

    text(slide, DECK_TITLE, MARGIN, Inches(1.05), Inches(11.9), Inches(1.0),
         size=46, bold=True, color=INK, line_spacing=0.95)
    text(slide, DECK_SUBTITLE, MARGIN, Inches(2.02), Inches(11.3), Inches(0.4),
         size=15, color=GRAY)

    pillars(slide, [
        {"badge": "01", "label": "Data Engineering & Ingestion",
         "body": "Batch arsip 2020 + poller live\nWMATA & TomTom ke Bronze"},
        {"badge": "02", "label": "Streaming Real-Time",
         "body": "Webhook → NATS JetStream →\nSpark → Silver, event-time & DLQ"},
        {"badge": "03", "label": "Machine Learning",
         "body": "LightGBM + MLflow registry,\nprediksi delay +15 menit"},
        {"badge": "04", "label": "Observability & Security",
         "body": "27 health probe, 10 alert,\nRBAC, backup & dashboard"},
    ], Inches(2.72), height=Inches(3.28))

    text(slide, MEMBERS, MARGIN, SLIDE_H - Inches(0.82), Inches(10.0), Inches(0.3),
         size=9.5, color=GRAY)
    text(slide, REPO, MARGIN, SLIDE_H - Inches(0.52), Inches(10.0), Inches(0.3),
         size=9.5, color=GRAY)


def slide_status(prs):
    slide = new_slide(prs)
    slide_header(slide, "Status requirement", "Delapan belas dari dua puluh requirement TBP sudah terbukti dengan bukti eksekusi.",
                 kicker="Ringkasan")

    # ---- left summary ----
    text(slide, "18", MARGIN, Inches(2.0), Inches(2.2), Inches(1.1),
         size=80, bold=True, color=PALETTE[0][0], line_spacing=0.9)
    text(slide, "/ 20 TERPENUHI", MARGIN + Inches(0.04), Inches(3.02), Inches(2.4),
         Inches(0.26), size=9.5, bold=True, color=GRAY)

    text(slide, "2", MARGIN + Inches(0.04), Inches(3.46), Inches(0.5), Inches(0.5),
         size=26, bold=True, color=AMBER)
    text(slide, "batasan", MARGIN + Inches(0.5), Inches(3.5), Inches(1.9), Inches(0.28),
         size=9, bold=True, color=GRAY)
    text(slide, "terdokumentasi", MARGIN + Inches(0.5), Inches(3.69), Inches(1.9),
         Inches(0.26), size=8, color=GRAY)

    text(slide, "0", MARGIN + Inches(0.04), Inches(3.99), Inches(0.5), Inches(0.5),
         size=26, bold=True, color=GREEN)
    text(slide, "belum ada", MARGIN + Inches(0.5), Inches(4.03), Inches(1.9), Inches(0.28),
         size=9, bold=True, color=GRAY)

    # ---- 2x2 KPI grid on the right ----
    grid_left = MARGIN + Inches(4.1)
    grid_w = CONTENT_W - Inches(4.1)
    card_w = int((grid_w - Inches(0.2)) / 2)
    card_h = Inches(0.95)
    kpis = [
        ("27 / 27", "Service probe sehat", PALETTE[0][0]),
        ("10", "Alert rule aktif", PALETTE[1][0]),
        ("94", "Unit test host lulus", PALETTE[2][0]),
        ("4 / 4", "Spock replikasi", PALETTE[3][0]),
    ]
    for idx, (value, label, accent) in enumerate(kpis):
        row, col = divmod(idx, 2)
        left = grid_left + col * (card_w + Inches(0.2))
        top = Inches(2.06) + row * (card_h + Inches(0.18))
        shape(slide, MSO_SHAPE.ROUNDED_RECTANGLE, left, top, card_w, card_h,
              fill=WHITE, line=LINE, line_w=1.0, radius=0.08)
        bar = slide.shapes.add_shape(MSO_SHAPE.RECTANGLE, left, top, Inches(0.055), card_h)
        bar.fill.solid()
        bar.fill.fore_color.rgb = accent
        bar.line.fill.background()
        bar.shadow.inherit = False
        text(slide, value, left + Inches(0.22), top + Inches(0.12), card_w - Inches(0.34),
             Inches(0.45), size=23, bold=True, color=INK)
        text(slide, label.upper(), left + Inches(0.22), top + Inches(0.62),
             card_w - Inches(0.34), Inches(0.24), size=8.5, bold=True, color=GRAY)

    # ---- requirement chips ----
    text(slide, "STATUS PER REQUIREMENT  F-01 … F-20", MARGIN, Inches(4.42), Inches(6.0),
         Inches(0.28), size=9, bold=True, color=GRAY)

    codes = [f"F-{i:02d}" for i in range(1, 21)]
    amber = {"F-07", "F-20"}
    gap_x = Inches(0.06)
    cell_w = int((CONTENT_W - 9 * gap_x) / 10)
    cell_h = Inches(0.34)
    gap_y = Inches(0.08)
    start_left = MARGIN
    top = Inches(4.74)
    for idx, code in enumerate(codes):
        row, col = divmod(idx, 10)
        left = start_left + col * (cell_w + gap_x)
        is_amber = code in amber
        shape(slide, MSO_SHAPE.ROUNDED_RECTANGLE, left, top + row * (cell_h + gap_y),
              cell_w, cell_h,
              fill=AMBER_TINT if is_amber else GREEN_TINT, line=None, radius=0.18)
        text(slide, code, left, top + row * (cell_h + gap_y) + Inches(0.075), cell_w,
             Inches(0.22), size=8.5, bold=True,
             color=AMBER if is_amber else GREEN, align=PP_ALIGN.CENTER)

    # ---- open limitations ----
    shape(slide, MSO_SHAPE.ROUNDED_RECTANGLE, MARGIN, Inches(5.68), CONTENT_W, Inches(0.95),
          fill=RGBColor(0xF8, 0xFA, 0xFC), line=LINE, radius=0.05)
    text(slide, "Dua batasan yang dinyatakan terbuka",
         MARGIN + Inches(0.25), Inches(5.79), Inches(6.0), Inches(0.26),
         size=9.5, bold=True, color=INK)
    text(slide,
         "F-07  Parquet tersambung ke Trino (lake_parquet), tetap snapshot imutabel bukan Iceberg/Delta — ADR-07.\n"
         "F-20  PPT final, video demo, dan daftar kontribusi anggota masih harus dilengkapi tim.",
         MARGIN + Inches(0.25), Inches(6.04), CONTENT_W - Inches(0.5), Inches(0.5),
         size=8.5, color=GRAY, line_spacing=1.45)

    footer(slide, 2, "docs/evidence_matrix.md")


def slide_work(prs):
    slide = new_slide(prs)
    slide_header(slide, "Yang dikerjakan minggu ini", "Enam blok pekerjaan, semuanya sudah berjalan di stack lokal.",
                 kicker="Progress")

    items = [
        ("Logging", "Semua service menulis JSON dengan service, level, dan run_id; Vector mengklasifikasi log infrastruktur non-JSON.", PALETTE[0]),
        ("Health & alert", "Probe diperluas ke 27 layanan; 10 rule vmalert (job gagal, lag, service down, replikasi, DLQ) diteruskan ke Telegram.", PALETTE[1]),
        ("Dashboard /pipeline", "Tata letak 3 tier: jalur kritis real-time, CDC/batch/MLOps, dan infra ops; status UP/DEGRADED/DOWN.", PALETTE[2]),
        ("Keamanan", "Login sesi JWT jti + revocation saat logout, API key RBAC, lockout, CSP/security headers, dan audit di /v1/admin/audit.", PALETTE[3]),
        ("Recovery", "Backup ber-checksum, restore terverifikasi, dan drill failover Spock nyata (RPO 0).", PALETTE[0]),
        ("Benchmark & ADR", "Harness benchmark + CSV, ADR-01…05, resource budget, dan evidence matrix F-01…F-20.", PALETTE[1]),
    ]

    gap_x = Inches(0.3)
    gap_y = Inches(0.22)
    col_w = int((CONTENT_W - gap_x) / 2)
    row_h = Inches(1.32)
    for idx, (title, body, pal) in enumerate(items):
        row, col = divmod(idx, 2)
        left = MARGIN + col * (col_w + gap_x)
        top = Inches(2.1) + row * (row_h + gap_y)
        accent, tint = pal
        shape(slide, MSO_SHAPE.ROUNDED_RECTANGLE, left, top, col_w, row_h,
              fill=WHITE, line=LINE, radius=0.06)
        shape(slide, MSO_SHAPE.RECTANGLE, left, top, Inches(0.06), row_h, fill=accent)
        text(slide, f"{idx + 1:02d}", left + Inches(0.24), top + Inches(0.15),
             Inches(0.5), Inches(0.3), size=11, bold=True, color=accent)
        text(slide, title, left + Inches(0.68), top + Inches(0.14), col_w - Inches(0.9),
             Inches(0.3), size=14, bold=True, color=INK)
        text(slide, body, left + Inches(0.68), top + Inches(0.48), col_w - Inches(0.92),
             Inches(0.75), size=9.2, color=GRAY, line_spacing=1.3)

    footer(slide, 3, "docs/observability-standard.md · docs/security_audit.md · docs/recovery_runbook.md")


def slide_evidence(prs):
    slide = new_slide(prs)
    slide_header(slide, "Bukti runtime", "Dashboard membaca layer serving secara langsung — bukan mockup.",
                 kicker="Evidence")

    img_w = int((CONTENT_W - Inches(0.25)) / 2)
    img_h = Inches(2.6)
    picture_fit(slide, ASSETS / "dashboard_pipeline.jpg", MARGIN, Inches(2.0), img_w, img_h)
    picture_fit(slide, ASSETS / "dashboard_executive.jpg",
                MARGIN + img_w + Inches(0.25), Inches(2.0), img_w, img_h)
    text(slide, "Pipeline Health — Tier 1/2/3, replikasi per node, log explorer",
         MARGIN, Inches(4.68), img_w, Inches(0.25), size=8.5, color=GRAY)
    text(slide, "Executive Pulse — SLA, distribusi delay, hotspot rute",
         MARGIN + img_w + Inches(0.25), Inches(4.68), img_w, Inches(0.25),
         size=8.5, color=GRAY)

    kpi_cards(slide, [
        ("3,14M+", "Baris Silver (2020+2026)", PALETTE[3][0]),
        ("253k+", "Prediksi Gold", PALETTE[2][0]),
        ("@champion", "LightGBM v2 di MLflow", PALETTE[1][0]),
        ("10 / 10", "Scrape target UP", PALETTE[0][0]),
    ], Inches(5.1), height=Inches(1.15))

    footer(slide, 4, "GET /v1/freshness · /v1/ops/overview · MLflow :5000")


def slide_alerts(prs):
    slide = new_slide(prs)
    slide_header(slide, "Alerting terbukti end-to-end", "Sepuluh aturan tervalidasi; dua di antaranya sudah memicu notifikasi nyata ke Telegram.",
                 kicker="F-15")

    rows = [
        ["Rule", "Ambang / pemicu", "Severity"],
        ["PipelineJobFailed", "job gagal dalam 5 menit", "critical"],
        ["StreamConsumerLagHigh", "pending > 1000 selama 3 menit", "warning"],
        ["StreamFreshnessStale", "event terakhir > 5 menit", "warning"],
        ["ServiceDown", "probe gagal 1 menit", "critical"],
        ["HostResourceHigh", "RAM/disk host > 85%", "critical"],
        ["SpockReplicationDown", "replikasi = 0 selama 1 menit", "critical"],
        ["HAProxyBackendDown", "backend aktif = 0", "critical"],
        ["DlqMessagesPresent", "ada pesan baru di wmata-dlq", "warning"],
        ["ServingApiDown", "health serving-api gagal", "critical"],
        ["VictoriaMetricsDiskLow", "disk VM < 1 GB", "critical"],
    ]
    table(slide, rows, MARGIN, Inches(1.98), Inches(6.7),
          [Inches(2.15), Inches(3.3), Inches(1.25)], row_h=Inches(0.335),
          head_size=8.5, body_size=8.5)

    # Telegram placeholder (user pastes their screenshot)
    box_left = MARGIN + Inches(7.05)
    box_w = CONTENT_W - Inches(7.05)
    shape(slide, MSO_SHAPE.ROUNDED_RECTANGLE, box_left, Inches(2.02), box_w, Inches(2.62),
          fill=RGBColor(0xF8, 0xFA, 0xFC), line=LINE, radius=0.05)
    text(slide, "TEMPEL SCREENSHOT TELEGRAM", box_left, Inches(2.2), box_w, Inches(0.28),
         size=9, bold=True, color=GRAY, align=PP_ALIGN.CENTER)
    text(slide, "FIRING  →  RESOLVED", box_left, Inches(2.55), box_w, Inches(0.3),
         size=13, bold=True, color=PALETTE[3][0], align=PP_ALIGN.CENTER)
    text(slide,
         "Klik kanan area ini → Change Picture →\npilih tangkapan layar chat bot Telegram.\n"
         "Sensor nama bot dan chat ID sebelum menempel.",
         box_left + Inches(0.3), Inches(2.95), box_w - Inches(0.6), Inches(1.3),
         size=8.5, color=GRAY, align=PP_ALIGN.CENTER, line_spacing=1.5)

    text(slide, "Bukti relay tercatat di metrik", box_left, Inches(4.82), box_w, Inches(0.28),
         size=9, bold=True, color=GRAY)
    text(slide, "wmata_alert_notifications_total  →  34 FIRING / 28 RESOLVED\n"
                "POST /api/monitoring/test-alert  →  {\"status\":\"sent\"}",
         box_left, Inches(5.1), box_w, Inches(0.7), size=8.5, color=INK, line_spacing=1.5)

    footer(slide, 5, "configs/vmalert/alerts.yml · docs/runbooks/alerts.md")


def slide_security(prs):
    slide = new_slide(prs)
    slide_header(slide, "Kontrol akses & audit", "Sesi email/password + API key, lockout, dan startup yang menolak kredensial default.",
                 kicker="F-16")

    rows = [
        ["Aktor", "Kredensial", "Boleh akses"],
        ["viewer", "sesi analyst / API_VIEWER_KEY", "transit, prediksi, stream"],
        ["operator", "API_OPERATOR_KEY", "+ ops overview & logs"],
        ["admin", "sesi admin / API_ADMIN_KEY", "+ users, audit, DLQ, export"],
    ]
    table(slide, rows, MARGIN, Inches(2.02), Inches(5.2),
          [Inches(0.85), Inches(2.05), Inches(2.3)], row_h=Inches(0.46),
          head_size=8.5, body_size=8.5)

    text(slide, "Hasil uji akses", MARGIN, Inches(3.95), Inches(4.0), Inches(0.3),
         size=10, bold=True, color=INK)
    checks = [
        ("password demo lama → login", "401", AMBER, AMBER_TINT),
        ("analyst → /v1/ops/overview", "403", AMBER, AMBER_TINT),
        ("12 login gagal → login benar", "429", AMBER, AMBER_TINT),
        ("admin → /v1/admin/audit", "200", GREEN, GREEN_TINT),
    ]
    for idx, (label, code, accent, tint) in enumerate(checks):
        top = Inches(4.3) + idx * Inches(0.42)
        text(slide, label, MARGIN, top + Inches(0.03), Inches(4.2), Inches(0.28),
             size=9.5, color=INK)
        badge(slide, code, MARGIN + Inches(4.35), top, accent=accent, tint=tint,
              width=Inches(0.72), size=8.5)

    box_left = MARGIN + Inches(5.62)
    box_w = CONTENT_W - Inches(5.62)
    shape(slide, MSO_SHAPE.ROUNDED_RECTANGLE, box_left, Inches(2.02), box_w, Inches(3.25),
          fill=GREEN_TINT, line=None, radius=0.05)
    text(slide, "HIGIENITAS KREDENSIAL", box_left + Inches(0.28), Inches(2.22), box_w - Inches(0.5),
         Inches(0.3), size=9, bold=True, color=GREEN)
    text(slide,
         "• PBKDF2 200k + JWT jti HttpOnly/SameSite\n"
         "• Revocation jti server-side saat logout\n"
         "• Header CSP, X-Frame-Options, nosniff\n"
         "• Startup fail-closed + lockout 12/5 mnt\n"
         "• Halaman login tidak memuat password\n"
         "• CORS dibatasi, server bind 127.0.0.1",
         box_left + Inches(0.28), Inches(2.55), box_w - Inches(0.55), Inches(2.4),
         size=9, color=INK, line_spacing=1.5)

    text(slide, "Audit: login_success/failed/rate_limited, access_denied → ring buffer 250 event + VictoriaLogs (job=\"security_audit\").",
         box_left + Inches(0.28), Inches(5.42), box_w - Inches(0.55), Inches(0.6),
         size=8, color=GRAY, line_spacing=1.35)

    footer(slide, 6, "docs/security_audit.md · tests/test_serving_api.py (lockout, fail-closed, RBAC)")


def slide_recovery(prs):
    slide = new_slide(prs)
    slide_header(slide, "Recovery & performa", "Kegagalan nyata diuji, bukan hanya dikonfigurasi.",
                 kicker="F-17 · F-19")

    # timeline
    steps = [
        ("04:07:40", "stop spock-silver-1", "fault injection", PALETTE[1][0]),
        ("04:08:03", "HAProxy → node 2", "RW pindah, 590.501 baris utuh", PALETTE[0][0]),
        ("04:08:03", "start spock-silver-1", "node kembali", PALETTE[3][0]),
        ("04:08:26", "replicating", "4/4 node pulih ±23 s", GREEN),
    ]
    text(slide, "DRILL FAILOVER", MARGIN, Inches(1.98), Inches(5.0), Inches(0.3),
         size=9, bold=True, color=GRAY)
    for idx, (ts, title, body, accent) in enumerate(steps):
        top = Inches(2.32) + idx * Inches(0.85)
        dot = shape(slide, MSO_SHAPE.OVAL, MARGIN, top + Inches(0.07), Inches(0.16),
                    Inches(0.16), fill=accent)
        text(slide, ts, MARGIN + Inches(0.32), top, Inches(0.85), Inches(0.25),
             size=8.5, bold=True, color=GRAY)
        text(slide, title, MARGIN + Inches(1.2), top, Inches(2.2), Inches(0.25),
             size=10.5, bold=True, color=INK)
        text(slide, body, MARGIN + Inches(1.2), top + Inches(0.26), Inches(3.4),
             Inches(0.25), size=8.5, color=GRAY)
        if idx < len(steps) - 1:
            seg = slide.shapes.add_shape(MSO_SHAPE.RECTANGLE, MARGIN + Inches(0.072),
                                         top + Inches(0.23), Emu(12700), Inches(0.62))
            seg.fill.solid()
            seg.fill.fore_color.rgb = LINE
            seg.line.fill.background()
            seg.shadow.inherit = False

    # restore proof
    shape(slide, MSO_SHAPE.ROUNDED_RECTANGLE, MARGIN, Inches(5.62), Inches(5.6), Inches(0.72),
          fill=GREEN_TINT, line=None, radius=0.06)
    text(slide, "Restore drill:  TRUNCATE → restore → 4.519 baris & MD5 identik",
         MARGIN + Inches(0.22), Inches(5.85), Inches(5.2), Inches(0.3),
         size=9, bold=True, color=GREEN)

    # benchmark numbers
    box_left = MARGIN + Inches(6.1)
    box_w = CONTENT_W - Inches(6.1)
    text(slide, "BENCHMARK (host 28 core / 31 GB)", box_left, Inches(1.98), box_w,
         Inches(0.3), size=9, bold=True, color=GRAY)
    kpis = [
        ("26 ms", "p95 API /v1/freshness", PALETTE[3][0]),
        ("11 s", "p95 stream lag", PALETTE[0][0]),
        ("11.600", "baris/detik saat backfill", PALETTE[2][0]),
        ("22×", "lebih cepat dengan SparkSession reuse", PALETTE[1][0]),
    ]
    for idx, (value, label, accent) in enumerate(kpis):
        row, col = divmod(idx, 2)
        left = box_left + col * (box_w / 2)
        top = Inches(2.35) + row * Inches(1.05)
        text(slide, value, int(left), top, int(box_w / 2 - Inches(0.1)), Inches(0.45),
             size=24, bold=True, color=accent)
        text(slide, label, int(left), top + Inches(0.48), int(box_w / 2 - Inches(0.15)),
             Inches(0.45), size=8.5, color=GRAY, line_spacing=1.25)

    # failover state snapshot (readable, replaces an unreadable stats screenshot)
    rows = [
        ["Backend RW", "Node 1", "Node 2"],
        ["silver_rw", "DOWN  L4TOUT", "UP · melayani"],
        ["gold_rw", "UP", "UP · backup"],
    ]
    table(slide, rows, box_left, Inches(4.72), int(box_w),
          [Inches(1.35), Inches(1.75), int(box_w) - Inches(3.1)], row_h=Inches(0.34),
          head_size=8.5, body_size=8.5)
    text(slide, "HAProxy stats saat node 1 dimatikan: backend silver_rw pindah ke node 2",
         box_left, Inches(5.82), int(box_w), Inches(0.3), size=8, color=GRAY)

    footer(slide, 7, "docs/recovery_runbook.md · docs/benchmark.md")


def slide_next(prs):
    slide = new_slide(prs)
    slide_header(slide, "Kendala & rencana", "Yang belum selesai dinyatakan terbuka, bukan disembunyikan.",
                 kicker="Next")

    cards = [
        ("F-07  Batasan penyimpanan",
         "Parquet disimpan sebagai snapshot imutabel per run_id; belum Iceberg/Delta sehingga belum ada "
         "time travel atau merge-on-read. Alternatif & alasan ada di ADR-07.", AMBER, AMBER_TINT),
        ("F-20  Dokumen akhir",
         "PPT final, rekaman video demo, dan daftar kontribusi per anggota belum lengkap; "
         "skrip demo dan evidence matrix sudah tersedia untuk dipakai.", AMBER, AMBER_TINT),
    ]
    for idx, (title, body, accent, tint) in enumerate(cards):
        top = Inches(1.98) + idx * Inches(1.32)
        shape(slide, MSO_SHAPE.ROUNDED_RECTANGLE, MARGIN, top, Inches(6.2), Inches(1.15),
              fill=tint, line=None, radius=0.06)
        text(slide, title, MARGIN + Inches(0.25), top + Inches(0.17), Inches(5.7),
             Inches(0.3), size=11, bold=True, color=accent)
        text(slide, body, MARGIN + Inches(0.25), top + Inches(0.5), Inches(5.75),
             Inches(0.6), size=9, color=INK, line_spacing=1.35)

    text(slide, "RENCANA BERIKUTNYA", MARGIN + Inches(6.6), Inches(1.98), Inches(5.0),
         Inches(0.3), size=9, bold=True, color=GRAY)
    steps = [
        "Lengkapi PPT final & video demo (pakai docs/demo_script.md)",
        "Aktifkan jadwal retrain setelah data live 2026 mencukupi",
        "Tambah TLS dan MFA opsional di luar loopback demo",
        "Isi tabel kontribusi anggota dan tanda tangan bukti commit",
    ]
    for idx, item in enumerate(steps):
        top = Inches(2.36) + idx * Inches(0.62)
        num = shape(slide, MSO_SHAPE.OVAL, MARGIN + Inches(6.6), top, Inches(0.28),
                    Inches(0.28), fill=PALETTE[idx][0])
        text(slide, str(idx + 1), MARGIN + Inches(6.6), top + Inches(0.045),
             Inches(0.28), Inches(0.2), size=9, bold=True, color=WHITE,
             align=PP_ALIGN.CENTER)
        text(slide, item, MARGIN + Inches(7.0), top + Inches(0.02), Inches(4.6),
             Inches(0.5), size=9.5, color=INK, line_spacing=1.3)

    shape(slide, MSO_SHAPE.ROUNDED_RECTANGLE, MARGIN, Inches(5.72), CONTENT_W, Inches(0.78),
          fill=RGBColor(0xF8, 0xFA, 0xFC), line=LINE, radius=0.06)
    text(slide, "Terima kasih — pertanyaan dan masukan sangat kami harapkan.",
         MARGIN, Inches(5.92), CONTENT_W, Inches(0.35), size=13, bold=True, color=INK,
         align=PP_ALIGN.CENTER)

    footer(slide, 8, "docs/demo_script.md · docs/team_contributions.md")


def main() -> None:
    prs = Presentation()
    prs.slide_width = SLIDE_W
    prs.slide_height = SLIDE_H
    slide_cover(prs)
    slide_status(prs)
    slide_work(prs)
    slide_evidence(prs)
    slide_alerts(prs)
    slide_security(prs)
    slide_recovery(prs)
    slide_next(prs)
    out = HERE / "deck_progress.pptx"
    prs.save(out)
    print(f"saved {out}")


if __name__ == "__main__":
    main()
