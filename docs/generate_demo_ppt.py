from pptx import Presentation
from pptx.util import Inches, Pt, Emu
from pptx.dml.color import RGBColor
from pptx.enum.text import PP_ALIGN
from pptx.util import Inches, Pt
import pptx.oxml.ns as nsmap
from lxml import etree

# ── Color palette ──────────────────────────────────────────────────────────────
DARK_BG    = RGBColor(0x1A, 0x1A, 0x2E)   # deep navy
ACCENT     = RGBColor(0x16, 0x21, 0x3E)   # mid navy
HIGHLIGHT  = RGBColor(0x0F, 0x3D, 0x66)   # blue
ORANGE     = RGBColor(0xE9, 0x4F, 0x37)   # accent orange
WHITE      = RGBColor(0xFF, 0xFF, 0xFF)
LIGHT_GRAY = RGBColor(0xB0, 0xC4, 0xDE)
GREEN      = RGBColor(0x2E, 0xCC, 0x71)
TEAL       = RGBColor(0x17, 0xA5, 0x89)
YELLOW     = RGBColor(0xF3, 0x9C, 0x12)

W = Inches(13.33)   # widescreen width
H = Inches(7.5)     # widescreen height

prs = Presentation()
prs.slide_width  = W
prs.slide_height = H

BLANK = prs.slide_layouts[6]   # truly blank layout


# ── Helpers ────────────────────────────────────────────────────────────────────

def bg(slide, color=DARK_BG):
    """Fill slide background."""
    bg_shape = slide.shapes.add_shape(
        1, 0, 0, W, H)
    bg_shape.fill.solid()
    bg_shape.fill.fore_color.rgb = color
    bg_shape.line.fill.background()
    return bg_shape


def txbox(slide, text, left, top, width, height,
          font_size=18, bold=False, color=WHITE,
          align=PP_ALIGN.LEFT, wrap=True, italic=False):
    tb = slide.shapes.add_textbox(left, top, width, height)
    tf = tb.text_frame
    tf.word_wrap = wrap
    p  = tf.paragraphs[0]
    p.alignment = align
    run = p.add_run()
    run.text = text
    run.font.size     = Pt(font_size)
    run.font.bold     = bold
    run.font.italic   = italic
    run.font.color.rgb = color
    return tb


def rect(slide, left, top, width, height, fill_color, line_color=None, line_width=None):
    shape = slide.shapes.add_shape(1, left, top, width, height)
    shape.fill.solid()
    shape.fill.fore_color.rgb = fill_color
    if line_color:
        shape.line.color.rgb = line_color
        if line_width:
            shape.line.width = line_width
    else:
        shape.line.fill.background()
    return shape


def rounded_rect(slide, left, top, width, height, fill_color,
                 line_color=None, line_width=Pt(1.5)):
    shape = slide.shapes.add_shape(
        5,  # MSO_SHAPE_TYPE.ROUNDED_RECTANGLE
        left, top, width, height)
    shape.fill.solid()
    shape.fill.fore_color.rgb = fill_color
    if line_color:
        shape.line.color.rgb = line_color
        shape.line.width = line_width
    else:
        shape.line.fill.background()
    # Adjust corner radius
    adj = shape.adjustments
    try:
        adj[0] = 0.05
    except Exception:
        pass
    return shape


def label_box(slide, label, left, top, width, height,
              box_color, font_size=13, text_color=WHITE, bold=True):
    rounded_rect(slide, left, top, width, height, box_color,
                 line_color=WHITE, line_width=Pt(0.75))
    txbox(slide, label, left, top + Inches(0.05), width, height - Inches(0.05),
          font_size=font_size, bold=bold, color=text_color, align=PP_ALIGN.CENTER)


def arrow(slide, x1, y1, x2, y2, color=LIGHT_GRAY, width=Pt(1.5)):
    """Draw a connector arrow from (x1,y1) to (x2,y2)."""
    connector = slide.shapes.add_connector(1, x1, y1, x2, y2)
    connector.line.color.rgb = color
    connector.line.width = width


def bullet_slide(title_text, bullets, subtitle=None):
    slide = prs.slides.add_slide(BLANK)
    bg(slide)

    # Top accent bar
    rect(slide, 0, 0, W, Inches(0.08), ORANGE)

    # Title
    txbox(slide, title_text, Inches(0.5), Inches(0.2), Inches(12.3), Inches(0.7),
          font_size=32, bold=True, color=WHITE)

    if subtitle:
        txbox(slide, subtitle, Inches(0.5), Inches(0.85), Inches(12.3), Inches(0.4),
              font_size=16, italic=True, color=LIGHT_GRAY)

    # Bullets
    start_y = Inches(1.05) if not subtitle else Inches(1.3)
    for item in bullets:
        indent   = item.get("indent", 0)
        text     = item["text"]
        sz       = item.get("size", 20)
        col      = item.get("color", WHITE)
        bold     = item.get("bold", False)
        prefix   = "  " * indent + ("• " if indent else "▸ ")
        txbox(slide, prefix + text,
              Inches(0.5 + indent * 0.3), start_y,
              Inches(12.3 - indent * 0.3), Inches(0.4),
              font_size=sz, color=col, bold=bold)
        start_y += Inches(0.38 if sz <= 18 else 0.46)
    return slide


# ══════════════════════════════════════════════════════════════════════════════
#  SLIDE 1 — Title
# ══════════════════════════════════════════════════════════════════════════════
slide = prs.slides.add_slide(BLANK)
bg(slide)
rect(slide, 0, 0, W, Inches(0.1), ORANGE)
rect(slide, 0, Inches(7.4), W, Inches(0.1), ORANGE)

# Big title
txbox(slide, "Event Streaming &\nBatch Ingestion Platform",
      Inches(0.8), Inches(1.6), Inches(11.7), Inches(2.2),
      font_size=52, bold=True, color=WHITE, align=PP_ALIGN.CENTER)

txbox(slide, "Architecture Demo",
      Inches(0.8), Inches(3.7), Inches(11.7), Inches(0.7),
      font_size=28, bold=False, color=ORANGE, align=PP_ALIGN.CENTER)

txbox(slide, "One shared control plane · Streaming · Batch · DQ · Observability",
      Inches(0.8), Inches(4.5), Inches(11.7), Inches(0.5),
      font_size=18, italic=True, color=LIGHT_GRAY, align=PP_ALIGN.CENTER)


# ══════════════════════════════════════════════════════════════════════════════
#  SLIDE 2 — High-Level Architecture Diagram  (redesigned)
# ══════════════════════════════════════════════════════════════════════════════

# ── Diagram-specific palette (calm, harmonious) ────────────────────────────────
C_BG       = RGBColor(0x1C, 0x21, 0x28)   # slide background
C_CP_BAND  = RGBColor(0x25, 0x2D, 0x38)   # control-plane band fill
C_STR_BG   = RGBColor(0x11, 0x1E, 0x2E)   # streaming panel fill
C_BAT_BG   = RGBColor(0x11, 0x1E, 0x11)   # batch panel fill
C_DIM      = RGBColor(0x76, 0x83, 0x90)   # dim label text

# Box role colours
C_USER     = RGBColor(0x53, 0x9B, 0xF5)   # steel blue   – user entry
C_CP_BOX   = RGBColor(0x35, 0x40, 0x50)   # slate        – CP components
C_INFRA    = RGBColor(0x63, 0x47, 0xB8)   # soft indigo  – Terraform
C_ALERT    = RGBColor(0x9B, 0x36, 0x6B)   # muted rose   – Alerting
C_SOURCE   = RGBColor(0x7C, 0x55, 0xC8)   # violet       – SQS / Source DB
C_PROC     = RGBColor(0x2E, 0x70, 0xC2)   # steel blue   – Cloud Fn / DAG Gen
C_VALID    = RGBColor(0xA8, 0x75, 0x20)   # warm amber   – Contracts + DQ
C_ORCH     = RGBColor(0x27, 0x85, 0x56)   # forest green – Pub/Sub / Composer
C_SINK     = RGBColor(0x1E, 0x7A, 0x6E)   # teal         – BigQuery / Dataflow
C_LOG      = RGBColor(0x2A, 0x4F, 0x7A)   # dark navy    – Logs

# Arrow / border colours
A_CP       = RGBColor(0x6A, 0x74, 0x82)   # neutral grey for CP flow
A_DEPLOY   = RGBColor(0x8A, 0x65, 0xD4)   # indigo       – Terraform deploys
A_STR      = RGBColor(0x53, 0x9B, 0xF5)   # blue         – streaming flow
A_BAT      = RGBColor(0x57, 0xAB, 0x5A)   # green        – batch flow
B_STR      = RGBColor(0x53, 0x9B, 0xF5)   # streaming panel border
B_BAT      = RGBColor(0x57, 0xAB, 0x5A)   # batch panel border

# ── Layout constants ───────────────────────────────────────────────────────────
CP_Y   = Inches(1.27)
RBH    = Inches(0.56)           # box height (both CP rows and flow boxes)
R1Y    = CP_Y + Inches(0.18)   # CP row-1 top  = 1.45"
R2Y    = R1Y + RBH + Inches(0.18)  # CP row-2 top  = 2.19"
CP_BOT = R2Y + RBH + Inches(0.10)  # CP band bottom = 2.85"
CP_H   = CP_BOT - CP_Y             # band height   = 1.58"
RT_Y   = CP_BOT + Inches(0.28)     # runtime panels start = 3.13"
RT_H   = H - RT_Y - Inches(0.18)   # runtime panel height = 4.19"
FL_Y   = RT_Y + Inches(0.60)       # flow-box row top = 3.73"
SF_Y   = FL_Y  + RBH + Inches(0.30)  # chip row top = 4.69"
SF_H   = Inches(0.40)
OB_Y   = SF_Y  + SF_H + Inches(0.22) # observation note top = 5.31"

# ── Slide background ───────────────────────────────────────────────────────────
slide = prs.slides.add_slide(BLANK)
bg_s = slide.shapes.add_shape(1, 0, 0, W, H)
bg_s.fill.solid(); bg_s.fill.fore_color.rgb = C_BG; bg_s.line.fill.background()

# top accent bar (thin)
rect(slide, 0, 0, W, Inches(0.055), C_USER)

# Title
txbox(slide, "Platform Architecture",
      Inches(0.55), Inches(0.10), Inches(12.2), Inches(0.52),
      font_size=27, bold=True, color=WHITE)

# ── USERS ─────────────────────────────────────────────────────────────────────
label_box(slide, "Users / Operators",
          Inches(1.0), Inches(0.72), Inches(2.0), Inches(0.40),
          C_USER, font_size=12)
# Users → CP (straight down to React UI)
arrow(slide, Inches(2.0), Inches(1.12), Inches(2.0), R1Y, A_CP, Pt(1.5))

# ── CONTROL PLANE BAND ────────────────────────────────────────────────────────
rect(slide, Inches(0.20), CP_Y, Inches(12.93), CP_H, C_CP_BAND)
txbox(slide, "CONTROL PLANE",
      Inches(0.28), CP_Y + Inches(0.04), Inches(2.2), Inches(0.24),
      font_size=8, bold=True, color=C_DIM)

# Row 1: React UI  →  FastAPI Backend  →  PostgreSQL Metadata Store
label_box(slide, "React UI",                Inches(1.0), R1Y, Inches(2.0), RBH, C_CP_BOX, font_size=13)
label_box(slide, "FastAPI Backend",         Inches(3.3), R1Y, Inches(2.7), RBH, C_CP_BOX, font_size=13)
label_box(slide, "PostgreSQL  Metadata Store", Inches(6.3), R1Y, Inches(3.4), RBH, C_CP_BOX, font_size=13)

arrow(slide, Inches(3.0),  R1Y + RBH/2, Inches(3.3),  R1Y + RBH/2, A_CP, Pt(1.5))
arrow(slide, Inches(6.0),  R1Y + RBH/2, Inches(6.3),  R1Y + RBH/2, A_CP, Pt(1.5))
# FastAPI ↓ Terraform
arrow(slide, Inches(4.65), R1Y + RBH,   Inches(4.65), R2Y,          A_CP, Pt(1.5))

# Row 2: Terraform Orchestrator  |  Alerting Cloud Function
label_box(slide, "Terraform Orchestrator",  Inches(3.3), R2Y, Inches(3.8), RBH, C_INFRA, font_size=13)
label_box(slide, "Alerting  Cloud Function", Inches(7.4), R2Y, Inches(2.9), RBH, C_ALERT, font_size=12)

# ── RUNTIME PANELS ────────────────────────────────────────────────────────────
# Streaming panel
rounded_rect(slide, Inches(0.20), RT_Y, Inches(6.25), RT_H,
             C_STR_BG, line_color=B_STR, line_width=Pt(1.5))
txbox(slide, "STREAMING  RUNTIME",
      Inches(0.35), RT_Y + Inches(0.09), Inches(4.0), Inches(0.34),
      font_size=10, bold=True, color=B_STR)

# Batch panel
rounded_rect(slide, Inches(6.70), RT_Y, Inches(6.43), RT_H,
             C_BAT_BG, line_color=B_BAT, line_width=Pt(1.5))
txbox(slide, "BATCH  RUNTIME",
      Inches(6.85), RT_Y + Inches(0.09), Inches(4.0), Inches(0.34),
      font_size=10, bold=True, color=B_BAT)

# ── Deploy arrows: Terraform → runtime panels ─────────────────────────────────
TF_CX   = Inches(3.3 + 3.8 / 2)   # Terraform center-x = 5.20"
TF_BOT  = R2Y + RBH                # = 2.85"
STR_TX  = Inches(2.5)              # entry point in streaming panel
BAT_TX  = Inches(10.2)             # entry point in batch panel

arrow(slide, TF_CX, TF_BOT, STR_TX, RT_Y, A_DEPLOY, Pt(1.5))
arrow(slide, TF_CX, TF_BOT, BAT_TX, RT_Y, A_DEPLOY, Pt(1.5))
txbox(slide, "deploys", Inches(1.45), TF_BOT + Inches(0.04), Inches(1.0), Inches(0.26),
      font_size=8, italic=True, color=A_DEPLOY)
txbox(slide, "deploys", Inches(8.0), TF_BOT + Inches(0.04), Inches(1.0), Inches(0.26),
      font_size=8, italic=True, color=A_DEPLOY)

# ── STREAMING flow boxes (4 boxes, w=1.20, gap=0.15) ─────────────────────────
# inner panel x: 0.45 → 6.25,  usable = 5.80"
# total span: 4*1.20 + 3*0.15 = 5.25"  → centering margin = (5.80-5.25)/2 = 0.275"
SBX_W  = Inches(1.20)
SBX_0  = Inches(0.45 + 0.275)   # = 0.725"
SBX_G  = Inches(0.15)

STR_FLOW = [
    ("AWS SQS",             C_SOURCE),
    ("Cloud Fn v2",         C_PROC),
    ("Contracts\n+ DQ",     C_VALID),
    ("Pub/Sub\n& BigQuery", C_ORCH),
]
for i, (lbl, col) in enumerate(STR_FLOW):
    bx = SBX_0 + i * (SBX_W + SBX_G)
    label_box(slide, lbl, bx, FL_Y, SBX_W, RBH, col, font_size=12)

FL_MID = FL_Y + RBH / 2
for i in range(len(STR_FLOW) - 1):
    x1 = SBX_0 + i * (SBX_W + SBX_G) + SBX_W
    x2 = x1 + SBX_G
    arrow(slide, x1, FL_MID, x2, FL_MID, A_STR, Pt(1.5))

# Streaming chips
STR_CHIPS = ["Overlap Control", "Exactly-once", "Retry & Recovery", "Event + Inst. Logs"]
# 4 * 1.10 + 3 * 0.10 = 4.70"  →  centered in 5.25"  → margin = 0.275"
SCH_W  = Inches(1.10)
SCH_0  = SBX_0 + Inches(0.275)
SCH_G  = Inches(0.10)
for i, lbl in enumerate(STR_CHIPS):
    cx = SCH_0 + i * (SCH_W + SCH_G)
    rounded_rect(slide, cx, SF_Y, SCH_W, SF_H,
                 RGBColor(0x18, 0x2A, 0x40),
                 line_color=B_STR, line_width=Pt(0.75))
    txbox(slide, lbl, cx + Inches(0.05), SF_Y + Inches(0.04),
          SCH_W - Inches(0.1), SF_H, font_size=9,
          color=RGBColor(0xAD, 0xBA, 0xC7), align=PP_ALIGN.CENTER)

# Streaming observation note
txbox(slide, "● streaming_event_log   ● streaming_instance_registry   →  PostgreSQL",
      Inches(0.45), OB_Y, Inches(5.60), Inches(0.35),
      font_size=9, italic=True, color=C_DIM)

# ── BATCH flow boxes (5 boxes, w=1.0, gap=0.15) ───────────────────────────────
# inner panel x: 6.95 → 13.13, usable = 6.18" (use 5.90 for margin comfort)
# total: 5*1.0 + 4*0.15 = 5.60"  → centering: (5.90-5.60)/2 = 0.15" margin
BBX_W  = Inches(1.00)
BBX_0  = Inches(6.95 + 0.15)    # = 7.10"
BBX_G  = Inches(0.15)

BAT_FLOW = [
    ("Source DB\n(PG/MySQL/MSSQL)", C_SOURCE),
    ("DAG Generator",               C_PROC),
    ("Composer /\nAirflow",         C_ORCH),
    ("Dataflow /\nSmall CF",        C_SINK),
    ("BQ Merge\n+ DQ",              C_VALID),
]
for i, (lbl, col) in enumerate(BAT_FLOW):
    bx = BBX_0 + i * (BBX_W + BBX_G)
    label_box(slide, lbl, bx, FL_Y, BBX_W, RBH, col, font_size=11)

for i in range(len(BAT_FLOW) - 1):
    x1 = BBX_0 + i * (BBX_W + BBX_G) + BBX_W
    x2 = x1 + BBX_G
    arrow(slide, x1, FL_MID, x2, FL_MID, A_BAT, Pt(1.5))

# Batch chips
BAT_CHIPS = ["Schema Sync", "Watermark / Incr.", "SCD1 / SCD2 Merge", "Size Routing"]
# 4 * 1.15 + 3 * 0.10 = 4.90"  centered in 5.60" → margin = 0.35"
BCH_W  = Inches(1.15)
BCH_0  = BBX_0 + Inches(0.35)   # = 7.45"
BCH_G  = Inches(0.10)
for i, lbl in enumerate(BAT_CHIPS):
    cx = BCH_0 + i * (BCH_W + BCH_G)
    rounded_rect(slide, cx, SF_Y, BCH_W, SF_H,
                 RGBColor(0x11, 0x25, 0x11),
                 line_color=B_BAT, line_width=Pt(0.75))
    txbox(slide, lbl, cx + Inches(0.05), SF_Y + Inches(0.04),
          BCH_W - Inches(0.1), SF_H, font_size=9,
          color=RGBColor(0xAD, 0xBA, 0xC7), align=PP_ALIGN.CENTER)

# Batch observation note
txbox(slide, "● batch_run_log   ● dq_run_log   →  PostgreSQL",
      Inches(6.95), OB_Y, Inches(5.60), Inches(0.35),
      font_size=9, italic=True, color=C_DIM)

# ── Bottom legend ─────────────────────────────────────────────────────────────
LEG_Y = OB_Y + Inches(0.42)
txbox(slide, "▶  data flow",
      Inches(0.35), LEG_Y, Inches(1.4), Inches(0.28),
      font_size=9, color=RGBColor(0xAD, 0xBA, 0xC7))
txbox(slide, "▶  Terraform deployment",
      Inches(1.8), LEG_Y, Inches(2.2), Inches(0.28),
      font_size=9, color=A_DEPLOY)


# ══════════════════════════════════════════════════════════════════════════════
#  SLIDE 4 — Control Plane Deep-Dive
# ══════════════════════════════════════════════════════════════════════════════
bullet_slide(
    "Control Plane",
    [
        {"text": "React UI  →  FastAPI backend  →  PostgreSQL metadata store", "size": 22, "bold": True, "color": TEAL},
        {"text": "", "size": 8},
        {"text": "What the backend does", "size": 19, "bold": True, "color": YELLOW},
        {"text": "Pipeline creation, validation, and deployment orchestration", "indent": 1, "size": 18},
        {"text": "Terraform run management and runtime tfvars generation", "indent": 1, "size": 18},
        {"text": "Batch source discovery, DAG generation, BQ table provisioning", "indent": 1, "size": 18},
        {"text": "Scheduler pause/resume, rollback, destroy", "indent": 1, "size": 18},
        {"text": "", "size": 8},
        {"text": "What PostgreSQL stores", "size": 19, "bold": True, "color": YELLOW},
        {"text": "Shared: environments, pipelines, deployments, audit_log", "indent": 1, "size": 18},
        {"text": "Streaming: connectors, policy, schedule, sinks, contracts, runtime", "indent": 1, "size": 18},
        {"text": "Batch: connections, jobs, table/column configs, run log, schema change log", "indent": 1, "size": 18},
        {"text": "Cross-cutting: dq_rule_catalog, dq_rule_mapping, dq_run_log, alert_config", "indent": 1, "size": 18},
    ]
)


# ══════════════════════════════════════════════════════════════════════════════
#  SLIDE 5 — Streaming Pipeline
# ══════════════════════════════════════════════════════════════════════════════
bullet_slide(
    "Streaming Pipeline",
    [
        {"text": "AWS SQS  →  Cloud Function v2  →  Contract validation  →  DQ  →  Pub/Sub / BigQuery", "size": 18, "bold": True, "color": TEAL},
        {"text": "", "size": 8},
        {"text": "Deploy once through Terraform — runtime config loaded from PostgreSQL at startup", "size": 19},
        {"text": "", "size": 8},
        {"text": "Event processing", "size": 19, "bold": True, "color": YELLOW},
        {"text": "Parse SQS message  →  derive dedupe ID  →  validate against contract  →  run DQ  →  fan-out sinks", "indent": 1, "size": 17},
        {"text": "", "size": 8},
        {"text": "Overlap & exactly-once (application layer)", "size": 19, "bold": True, "color": YELLOW},
        {"text": "Instance registry tracks every Cloud Function execution", "indent": 1, "size": 17},
        {"text": "Timed-out instances recovered; pending events drained safely", "indent": 1, "size": 17},
        {"text": "Deterministic dedupe ID + event log prevents double-publish across retries", "indent": 1, "size": 17},
        {"text": "", "size": 8},
        {"text": "Contract validation uses service_name-keyed JSON Schema per pipeline", "size": 18, "color": LIGHT_GRAY},
        {"text": "Observability: streaming_event_log + streaming_instance_registry (CPU, mem, cost)", "size": 18, "color": LIGHT_GRAY},
    ]
)


# ══════════════════════════════════════════════════════════════════════════════
#  SLIDE 6 — Batch Pipeline
# ══════════════════════════════════════════════════════════════════════════════
bullet_slide(
    "Batch Pipeline",
    [
        {"text": "Source DB  →  Backend metadata  →  Generated Airflow DAG  →  Dataflow / small CF  →  BigQuery", "size": 17, "bold": True, "color": GREEN},
        {"text": "", "size": 8},
        {"text": "Source types: PostgreSQL · MySQL · MSSQL", "size": 18},
        {"text": "", "size": 8},
        {"text": "Metadata model", "size": 19, "bold": True, "color": YELLOW},
        {"text": "batch_connection → batch_job → batch_table_config → batch_column_config", "indent": 1, "size": 17},
        {"text": "DAG generator reads active metadata and emits Composer-ready DAG files", "indent": 1, "size": 17},
        {"text": "", "size": 8},
        {"text": "Per-table task chain in each DAG", "size": 19, "bold": True, "color": YELLOW},
        {"text": "schema_sync  →  get_watermark  →  extract  →  size_check  →  merge/load  →  run_dq", "indent": 1, "size": 17},
        {"text": "", "size": 8},
        {"text": "Load strategies: FULL_LOAD · INCREMENTAL+SCD1 · INCREMENTAL+SCD2", "size": 18},
        {"text": "Small-table optimization: Cloud Function path avoids Dataflow startup cost", "size": 18},
        {"text": "Schema drift: additive — new columns added, removed columns marked inactive", "size": 18},
    ]
)


# ══════════════════════════════════════════════════════════════════════════════
#  SLIDE 7 — Data Quality & Observability
# ══════════════════════════════════════════════════════════════════════════════
bullet_slide(
    "Data Quality & Observability",
    [
        {"text": "DQ is centrally configured and runtime-specific in execution", "size": 21, "bold": True, "color": YELLOW},
        {"text": "", "size": 8},
        {"text": "Streaming DQ", "size": 19, "bold": True, "color": TEAL},
        {"text": "In-process inside the Cloud Function — no extra runtime hop", "indent": 1, "size": 18},
        {"text": "Rules loaded from dq_rule_mapping → evaluated per event → aggregated to dq_run_log", "indent": 1, "size": 18},
        {"text": "", "size": 8},
        {"text": "Batch DQ", "size": 19, "bold": True, "color": GREEN},
        {"text": "Post-merge DAG task — runs after load/merge completes", "indent": 1, "size": 18},
        {"text": "BatchDQHandler loads rules, executes checks, writes dq_run_log", "indent": 1, "size": 18},
        {"text": "Integrated and functional — still being hardened", "indent": 1, "size": 18, "color": LIGHT_GRAY},
        {"text": "", "size": 8},
        {"text": "Operational telemetry", "size": 19, "bold": True, "color": ORANGE},
        {"text": "streaming_event_log · streaming_instance_registry · batch_run_log · dq_run_log · deployments", "indent": 1, "size": 17},
        {"text": "Unified pipeline list + detail APIs — same UI shape for streaming and batch", "indent": 1, "size": 18},
        {"text": "Alerting Cloud Function — failure alerts + daily summaries via pipeline_alert_config", "indent": 1, "size": 18},
    ]
)


# ══════════════════════════════════════════════════════════════════════════════
#  SLIDE 8 — Key Strengths
# ══════════════════════════════════════════════════════════════════════════════
slide = prs.slides.add_slide(BLANK)
bg(slide)
rect(slide, 0, 0, W, Inches(0.08), ORANGE)
txbox(slide, "Key Strengths",
      Inches(0.5), Inches(0.15), Inches(12.3), Inches(0.6),
      font_size=30, bold=True, color=WHITE)

cards = [
    ("1. Metadata-Driven",
     "Pipelines generated from stored metadata — no per-pipeline hand-coded logic.",
     TEAL),
    ("2. Unified Control Plane",
     "Streaming and batch share auth, deployment history, inventory, DQ concepts, and operational APIs.",
     HIGHLIGHT),
    ("3. Operational Traceability",
     "Deployments, run logs, DQ logs, event logs, and alert config all modeled in schema.",
     RGBColor(0x7D, 0x3C, 0x98)),
    ("4. Extensibility",
     "Schema already has hooks for transforms, scaling policy, dataset-scoped DQ, and alerting.",
     RGBColor(0xC0, 0x39, 0x2B)),
    ("5. Practical Runtime Design",
     "Batch: schema sync + size routing. Streaming: overlap handling, dedupe, retry, event-state recovery.",
     RGBColor(0x1A, 0x5E, 0x99)),
]

CW = Inches(2.4)
CH = Inches(4.8)
GAP = Inches(0.12)
START_X = Inches(0.35)
CARD_Y = Inches(1.0)

for i, (title, body, color) in enumerate(cards):
    cx = START_X + i * (CW + GAP)
    rounded_rect(slide, cx, CARD_Y, CW, CH, color,
                 line_color=WHITE, line_width=Pt(0.5))
    txbox(slide, title, cx + Inches(0.1), CARD_Y + Inches(0.15),
          CW - Inches(0.2), Inches(0.65),
          font_size=15, bold=True, color=WHITE, align=PP_ALIGN.CENTER)
    # divider line
    rect(slide, cx + Inches(0.1), CARD_Y + Inches(0.8),
         CW - Inches(0.2), Inches(0.03), WHITE)
    txbox(slide, body, cx + Inches(0.12), CARD_Y + Inches(0.95),
          CW - Inches(0.24), CH - Inches(1.1),
          font_size=14, color=WHITE, wrap=True, align=PP_ALIGN.LEFT)


# ══════════════════════════════════════════════════════════════════════════════
#  SLIDE 9 — Demo Flow
# ══════════════════════════════════════════════════════════════════════════════
bullet_slide(
    "Suggested Demo Flow",
    [
        {"text": "1  Problem statement", "size": 20, "bold": True, "color": ORANGE},
        {"text": "Fragmented ingestion → replaced by one control plane for streaming and batch", "indent": 1, "size": 17},
        {"text": "", "size": 8},
        {"text": "2  Control-plane model", "size": 20, "bold": True, "color": ORANGE},
        {"text": "Show UI, backend APIs, PostgreSQL metadata, Terraform orchestration", "indent": 1, "size": 17},
        {"text": "", "size": 8},
        {"text": "3  Streaming walk-through", "size": 20, "bold": True, "color": ORANGE},
        {"text": "Config → deploy → Cloud Function → contracts/DQ → overlap handling → Pub/Sub/BQ → logs", "indent": 1, "size": 17},
        {"text": "", "size": 8},
        {"text": "4  Batch walk-through", "size": 20, "bold": True, "color": ORANGE},
        {"text": "Connection → metadata → DAG generation → Composer/Dataflow → schema sync → BQ merge → DQ → run log", "indent": 1, "size": 17},
        {"text": "", "size": 8},
        {"text": "5  Observability & operations", "size": 20, "bold": True, "color": ORANGE},
        {"text": "Unified pipeline views, deployment history, scheduler control, destroy path, alerting", "indent": 1, "size": 17},
    ]
)


# ══════════════════════════════════════════════════════════════════════════════
#  SLIDE 10 — Safe Language
# ══════════════════════════════════════════════════════════════════════════════
bullet_slide(
    "Safe Language For The Demo",
    subtitle="Use these when you want to stay accurate without overcommitting",
    bullets=[
        {"text": '"The framework is metadata-driven today, with some schema-forward hooks already in place\n  for the next set of runtime features."', "size": 17, "color": TEAL},
        {"text": "", "size": 6},
        {"text": '"The current implementation is strongest in control-plane structure, deployment flow,\n  and operational logging."', "size": 17, "color": TEAL},
        {"text": "", "size": 6},
        {"text": '"Contracts and DQ are already integrated; the remaining work is about hardening\n  and standardizing a few execution paths."', "size": 17, "color": TEAL},
        {"text": "", "size": 6},
        {"text": '"Batch and streaming share the same platform model even though their runtimes\n  are intentionally different."', "size": 17, "color": TEAL},
        {"text": "", "size": 6},
        {"text": '"Users manage pipeline metadata through the UI and backend APIs;\n  direct table updates are not the intended operating model."', "size": 17, "color": TEAL},
    ]
)


# ══════════════════════════════════════════════════════════════════════════════
#  Save
# ══════════════════════════════════════════════════════════════════════════════
OUT = "/Users/chinskuriakose/Documents/GitHub/ext_fr_event_streaming/docs/demo_presentation.pptx"
prs.save(OUT)
print(f"Saved: {OUT}")
