#!/usr/bin/env python3
"""
Generate draw.io XML files for all platform diagrams.
Run from any directory: python docs/diagrams/generate_drawio.py
Outputs *.drawio files alongside this script.
"""

import os
from itertools import count as _count

# ─── ID factory ───────────────────────────────────────────────────────────────
_ctr = _count(10)
def _id(): return str(next(_ctr))

# ─── XML helpers ──────────────────────────────────────────────────────────────
def _e(s):
    return str(s).replace("&","&amp;").replace("<","&lt;").replace(">","&gt;").replace('"',"&quot;")

def _wrap(name, inner):
    return (
        '<?xml version="1.0" encoding="UTF-8"?>\n<mxfile>\n'
        f'  <diagram name="{_e(name)}">\n'
        '    <mxGraphModel dx="1422" dy="762" grid="1" gridSize="10" guides="1"'
        ' tooltips="1" connect="1" arrows="1" fold="1" page="1" pageScale="1"'
        ' pageWidth="5000" pageHeight="7000" math="0" shadow="0"'
        ' background="#FFFFFF">\n'
        '      <root>\n'
        '        <mxCell id="0"/>\n'
        '        <mxCell id="1" parent="0"/>\n'
        + inner +
        '      </root>\n    </mxGraphModel>\n  </diagram>\n</mxfile>\n'
    )

def _vertex(cid, value, style, parent="1", x=0, y=0, w=160, h=40):
    return (
        f'        <mxCell id="{cid}" value="{_e(value)}" style="{style}"'
        f' vertex="1" parent="{parent}">'
        f'<mxGeometry x="{x}" y="{y}" width="{w}" height="{h}" as="geometry"/>'
        f'</mxCell>\n'
    )

def _edge(cid, value, src, tgt, style="", parent="1"):
    base = "edgeStyle=orthogonalEdgeStyle;html=1;fontSize=11;exitX=1;exitY=0.5;exitDx=0;exitDy=0;entryX=0;entryY=0.5;entryDx=0;entryDy=0;"
    return (
        f'        <mxCell id="{cid}" value="{_e(value)}" style="{base}{style}"'
        f' edge="1" source="{src}" target="{tgt}" parent="{parent}">'
        f'<mxGeometry relative="1" as="geometry"/>'
        f'</mxCell>\n'
    )

# ─── ER entity builder ────────────────────────────────────────────────────────
ROW_H  = 24
HDR_H  = 32
COL_W  = 270
LBL_W  = 46

def _er_entity(name, pk_cols, fk_attrs, attrs, x, y, fill, stroke):
    """
    pk_cols  : [(col, type), ...]   shown with PK label
    fk_attrs : [(col, type), ...]   shown with FK label
    attrs    : [(col, type), ...]   shown plain
    Returns  (entity_cell_id, xml_string)
    """
    xml = ""
    n_rows = len(pk_cols) + len(fk_attrs) + len(attrs)
    h = HDR_H + n_rows * ROW_H
    eid = _id()
    xml += (
        f'        <mxCell id="{eid}" value="{_e(name)}"'
        f' style="shape=table;startSize={HDR_H};container=1;collapsible=1;childLayout=tableLayout;'
        f'fixedRows=1;rowLines=0;fontStyle=1;align=center;resizeLast=1;fontSize=13;'
        f'fillColor={fill};strokeColor={stroke};"'
        f' vertex="1" parent="1">'
        f'<mxGeometry x="{x}" y="{y}" width="{COL_W}" height="{h}" as="geometry"/></mxCell>\n'
    )

    def _row(label, col_name, col_type, y_off, lbl_style=""):
        rid = _id()
        xml_r = (
            f'        <mxCell id="{rid}" value=""'
            f' style="shape=tableRow;horizontal=0;startSize=0;swimlaneHead=0;swimlaneBody=0;'
            f'fillColor=none;collapsible=0;dropTarget=0;points=[[0,0.5],[1,0.5],[0.5,0],[0.5,1]];'
            f'portConstraint=northsoutheastwest;fontSize=12;top=0;left=0;right=0;bottom=1;"'
            f' vertex="1" parent="{eid}">'
            f'<mxGeometry y="{y_off}" width="{COL_W}" height="{ROW_H}" as="geometry"/></mxCell>\n'
        )
        lid = _id()
        xml_r += (
            f'        <mxCell id="{lid}" value="{_e(label)}"'
            f' style="shape=partialRectangle;connectable=0;fillColor=none;'
            f'top=0;left=0;bottom=0;right=0;overflow=hidden;fontSize=11;{lbl_style}"'
            f' vertex="1" parent="{rid}">'
            f'<mxGeometry width="{LBL_W}" height="{ROW_H}" as="geometry">'
            f'<mxRectangle width="{LBL_W}" height="{ROW_H}" as="alternateBounds"/>'
            f'</mxGeometry></mxCell>\n'
        )
        vid = _id()
        xml_r += (
            f'        <mxCell id="{vid}" value="{_e(col_name)} : {_e(col_type)}"'
            f' style="shape=partialRectangle;connectable=0;fillColor=none;'
            f'top=0;left=0;bottom=0;right=0;overflow=hidden;fontSize=12;"'
            f' vertex="1" parent="{rid}">'
            f'<mxGeometry x="{LBL_W}" width="{COL_W - LBL_W}" height="{ROW_H}" as="geometry">'
            f'<mxRectangle width="{COL_W - LBL_W}" height="{ROW_H}" as="alternateBounds"/>'
            f'</mxGeometry></mxCell>\n'
        )
        return rid, xml_r

    y_off = HDR_H
    row_ids = {}
    for col, typ in pk_cols:
        rid, rx = _row("PK", col, typ, y_off, "fontStyle=1;")
        row_ids[col] = rid; xml += rx; y_off += ROW_H
    for col, typ in fk_attrs:
        rid, rx = _row("FK", col, typ, y_off, "fontStyle=2;fontColor=#555555;")
        row_ids[col] = rid; xml += rx; y_off += ROW_H
    for col, typ in attrs:
        rid, rx = _row("", col, typ, y_off)
        row_ids[col] = rid; xml += rx; y_off += ROW_H

    return eid, row_ids, xml

def _er_rel(src, tgt, label=""):
    return (
        f'        <mxCell id="{_id()}" value="{_e(label)}"'
        f' style="edgeStyle=entityRelationEdgeStyle;endArrow=ERmanyToOne;startArrow=ERone;'
        f'html=1;fontSize=11;"'
        f' edge="1" source="{src}" target="{tgt}" parent="1">'
        f'<mxGeometry relative="1" as="geometry"/></mxCell>\n'
    )

# ─── Swimlane activity helpers ────────────────────────────────────────────────
LANE_W   = 340
STEP_W   = 300
STEP_H   = 50
DEC_W    = 260
DEC_H    = 60
GAP_Y    = 30

STEP_STYLE = ("rounded=1;whiteSpace=wrap;html=1;fontSize=12;"
              "verticalAlign=middle;spacingLeft=6;spacingRight=6;")
DEC_STYLE  = ("rhombus;whiteSpace=wrap;html=1;fontSize=12;"
              "verticalAlign=middle;")
NOTE_STYLE = ("shape=note;whiteSpace=wrap;html=1;fontSize=11;"
              "fillColor=#fff9c4;strokeColor=#d6b656;")
ARROW      = "edgeStyle=orthogonalEdgeStyle;html=1;fontSize=11;"

def _swimlane_container(cid, title, x, y, w, h, fill="#f5f5f5", stroke="#666666"):
    return (
        f'        <mxCell id="{cid}" value="{_e(title)}"'
        f' style="shape=pool;startSize=25;horizontal=1;fillColor={fill};strokeColor={stroke};'
        f'fontStyle=1;fontSize=13;"'
        f' vertex="1" parent="1">'
        f'<mxGeometry x="{x}" y="{y}" width="{w}" height="{h}" as="geometry"/></mxCell>\n'
    )

def _lane(cid, title, parent, x, y, w, h, fill="#ffffff", stroke="#aaaaaa"):
    return (
        f'        <mxCell id="{cid}" value="{_e(title)}"'
        f' style="swimlane;startSize=25;horizontal=0;fillColor={fill};strokeColor={stroke};'
        f'fontStyle=1;fontSize=12;"'
        f' vertex="1" parent="{parent}">'
        f'<mxGeometry x="{x}" y="{y}" width="{w}" height="{h}" as="geometry"/></mxCell>\n'
    )

def _step(cid, label, parent, x, y, w=STEP_W, h=STEP_H, fill="#dae8fc", stroke="#6c8ebf"):
    style = STEP_STYLE + f"fillColor={fill};strokeColor={stroke};"
    return _vertex(cid, label, style, parent=parent, x=x, y=y, w=w, h=h)

def _decision(cid, label, parent, x, y, w=DEC_W, h=DEC_H, fill="#fff2cc", stroke="#d6b656"):
    style = DEC_STYLE + f"fillColor={fill};strokeColor={stroke};"
    return _vertex(cid, label, style, parent=parent, x=x, y=y, w=w, h=h)

def _arrow(src, tgt, label="", style=""):
    return _edge(_id(), label, src, tgt, style)

# ══════════════════════════════════════════════════════════════════════════════
# 1.  control-data-plane-tables.drawio
# ══════════════════════════════════════════════════════════════════════════════
def build_er():
    xml = ""
    SH_F, SH_K = "#CE93D8", "#4A148C"  # shared — Material Purple 200 / 900
    S_F,  S_K  = "#90CAF9", "#0D47A1"  # streaming — Material Blue 200 / 900
    B_F,  B_K  = "#A5D6A7", "#1B5E20"  # batch — Material Green 200 / 900
    T_F,  T_K  = "#FFE082", "#E65100"  # telemetry — Material Amber 200 / deep-orange 900

    GAP_Y_ER = 30
    X = [20, 330, 640, 950, 1260]   # column x positions
    ids = {}

    def place_col(col_idx, entities, fill, stroke, start_y=20):
        nonlocal xml
        y = start_y
        for (name, pk, fk, plain) in entities:
            eid, _, ex = _er_entity(name, pk, fk, plain, X[col_idx], y, fill, stroke)
            ids[name] = eid
            xml += ex
            rows = len(pk) + len(fk) + len(plain)
            y += HDR_H + rows * ROW_H + GAP_Y_ER
        return y

    # Column 0 — shared tables
    col0 = [
        ("environments",
            [("env_id","UUID")],
            [],
            [("name","TEXT"),("gcp_project_id","TEXT"),("region","TEXT"),("default_network","TEXT"),("created_at","TIMESTAMP"),("created_by","TEXT")]),
        ("pipelines",
            [("pipeline_id","UUID")],
            [("env_id","UUID")],
            [("name","TEXT"),("pipeline_type","TEXT"),("state","TEXT"),("created_at","TIMESTAMP"),("updated_at","TIMESTAMP"),("created_by","TEXT")]),
        ("deployments",
            [("deployment_id","TEXT")],
            [("pipeline_id","UUID")],
            [("config_version","INT"),("desired_spec_snapshot","JSONB"),("status","TEXT"),("error_message","TEXT"),("started_at","TIMESTAMP"),("ended_at","TIMESTAMP"),("triggered_by","TEXT")]),
        ("audit_log",
            [("audit_id","UUID")],
            [("env_id","UUID"),("deployment_id","TEXT")],
            [("entity_type","TEXT"),("entity_id","UUID"),("action","TEXT"),("diff","JSONB"),("created_at","TIMESTAMP"),("created_by","TEXT")]),
        ("login_info",
            [("user_id","UUID")],
            [],
            [("login_type","TEXT"),("email","TEXT"),("password_hash","TEXT"),("oauth_id","TEXT"),("display_name","TEXT"),("avatar_url","TEXT"),("is_active","BOOLEAN"),("last_login_at","TIMESTAMP"),("created_at","TIMESTAMP"),("updated_at","TIMESTAMP")]),
    ]

    # Column 1 — streaming connectors + pipelines
    col1 = [
        ("streaming_connectors",
            [("connector_id","UUID")],
            [("env_id","UUID")],
            [("name","TEXT"),("type","TEXT"),("config","JSONB"),("secret_ref","TEXT"),("payload_encryption_mode","TEXT"),("payload_decrypt_key_ref","TEXT"),("payload_encrypt_key_ref","TEXT"),("status","TEXT"),("created_at","TIMESTAMP"),("updated_at","TIMESTAMP"),("created_by","TEXT")]),
        ("streaming_pipelines",
            [("pipeline_id","UUID PK/FK")],
            [("source_connector_id","UUID")],
            []),
        ("streaming_pipeline_sinks",
            [("sink_id","UUID")],
            [("pipeline_id","UUID"),("connector_id","UUID")],
            [("sink_type","TEXT"),("enabled","BOOL"),("order_index","INT")]),
        ("streaming_transforms",
            [("transform_id","UUID")],
            [],
            [("name","TEXT"),("type","TEXT"),("config","JSONB"),("created_at","TIMESTAMP"),("created_by","TEXT")]),
    ]

    # Column 2 — streaming 1:1 extension tables + telemetry
    col2 = [
        ("streaming_pipeline_policy",
            [("pipeline_id","UUID PK/FK")],
            [],
            [("event_id_path","TEXT"),("dedupe_id_path","TEXT"),("event_time_path","TEXT"),("dedupe_window_seconds","INT"),("generate_event_id","BOOL"),("event_id_strategy","TEXT")]),
        ("streaming_pipeline_schedule",
            [("pipeline_id","UUID PK/FK")],
            [],
            [("schedule_minutes","INT"),("phase_a_seconds","INT"),("function_timeout_seconds","INT"),("phase_c_seconds","INT"),("overlap_grace_seconds","INT"),("event_log_retention_days","INT"),("event_log_archive_enabled","BOOL"),("updated_at","TIMESTAMP"),("updated_by","TEXT")]),
        ("streaming_pipeline_scaling_policy",
            [("pipeline_id","UUID PK/FK")],
            [],
            [("enable_pubsub","BOOL"),("enable_dataflow","BOOL"),("backlog_threshold","INT"),("lag_seconds_threshold","INT"),("error_rate_threshold","DOUBLE"),("throughput_threshold_eps","INT"),("evaluation_window_seconds","INT"),("updated_at","TIMESTAMP"),("updated_by","TEXT")]),
        ("streaming_pipeline_runtime",
            [("pipeline_id","UUID PK/FK")],
            [],
            [("pubsub_topic","TEXT"),("pubsub_subscription","TEXT"),("dataflow_template_gcs_path","TEXT"),("dataflow_job_id","TEXT"),("service_account_email","TEXT"),("dlq_topic","TEXT"),("last_deployed_at","TIMESTAMP")]),
        ("streaming_event_log",
            [("event_id","TEXT"),("pipeline_id","UUID FK")],
            [],
            [("dedupe_id","TEXT"),("source_message_id","TEXT"),("status","TEXT"),("payload_hash","TEXT"),("payload_ref","TEXT"),("payload","TEXT"),("sink_status_pubsub","TEXT"),("sink_status_bq","TEXT"),("dlq_status","TEXT"),("last_error","TEXT"),("created_at","TIMESTAMP"),("updated_at","TIMESTAMP")]),
        ("streaming_instance_registry",
            [("instance_id","TEXT")],
            [("pipeline_id","UUID")],
            [("runtime_type","TEXT"),("status","TEXT"),("events_processed","INT"),("failures","INT"),("log_path","TEXT"),("cpu_seconds","DOUBLE"),("memory_gb_seconds","DOUBLE"),("egress_bytes","BIGINT"),("api_calls","JSONB"),("estimated_cost_usd","DOUBLE"),("started_at","TIMESTAMP"),("ended_at","TIMESTAMP"),("duration_seconds","INT"),("triggered_by","TEXT")]),
    ]

    # Column 3 — batch config
    col3 = [
        ("batch_connection",
            [("connection_id","UUID")],
            [("env_id","UUID")],
            [("name","TEXT"),("db_type","TEXT"),("jdbc_url","TEXT"),("driver_class","TEXT"),("driver_jar_gcs","TEXT"),("username","TEXT"),("secret_ref","TEXT"),("kms_key_ref","TEXT"),("status","TEXT"),("created_at","TIMESTAMP"),("updated_at","TIMESTAMP"),("created_by","TEXT")]),
        ("batch_job",
            [("job_id","UUID PK/FK")],
            [("env_id","UUID")],
            [("load_type","TEXT"),("schedule","TEXT"),("service_account","TEXT"),("dataflow_region","TEXT"),("temp_bucket","TEXT"),("subnetwork","TEXT"),("machine_type","TEXT"),("num_workers","INT"),("max_workers","INT"),("dataflow_template_gcs_path","TEXT"),("derived_dag_id_prefix","TEXT"),("table_count","INT"),("active","BOOLEAN")]),
        ("batch_table_config",
            [("table_config_id","UUID")],
            [("job_id","UUID"),("connection_id","UUID")],
            [("source_schema","TEXT"),("source_table","TEXT"),("source_query_override","TEXT"),("bq_project","TEXT"),("bq_dataset","TEXT"),("bq_table","TEXT"),("bq_staging_dataset","TEXT"),("bq_staging_table","TEXT"),("load_type","TEXT"),("scd_type","TEXT"),("merge_key","TEXT"),("incremental_column","TEXT"),("incremental_bq_aggr","TEXT"),("incremental_default","TEXT"),("scd2_effective_from_col","TEXT"),("scd2_effective_to_col","TEXT"),("scd2_is_current_col","TEXT"),("scd2_is_active_col","TEXT"),("active","BOOLEAN"),("created_at","TIMESTAMP"),("updated_at","TIMESTAMP"),("created_by","TEXT")]),
    ]

    # Column 4 — batch detail + type map
    col4 = [
        ("batch_column_config",
            [("column_config_id","UUID")],
            [("table_config_id","UUID")],
            [("column_name","TEXT"),("target_data_type","TEXT"),("is_primary_key","BOOLEAN"),("is_nullable","BOOLEAN"),("is_incremental_col","BOOLEAN"),("include","BOOLEAN"),("source_cast_expr","TEXT"),("column_order","INT"),("created_at","TIMESTAMP"),("updated_at","TIMESTAMP")]),
        ("batch_type_map",
            [("type_map_id","SERIAL")],
            [],
            [("source_db_type","TEXT"),("source_data_type","TEXT"),("bq_data_type","TEXT"),("snowflake_data_type","TEXT"),("redshift_data_type","TEXT"),("notes","TEXT")]),
    ]

    # Telemetry — batch run log (data plane, same amber colour as streaming telemetry)
    col4_telemetry = [
        ("batch_run_log",
            [("run_log_id","UUID")],
            [("table_config_id","UUID")],
            [("dag_id","TEXT"),("task_id","TEXT"),("dag_run_id","TEXT"),("start_time","TIMESTAMP"),("end_time","TIMESTAMP"),("duration_seconds","INT"),("status","TEXT"),("rows_extracted","BIGINT"),("rows_upserted","BIGINT"),("watermark_used","TEXT"),("error_message","TEXT"),("created_at","TIMESTAMP")]),
    ]

    # col2: streaming extension tables first, then telemetry in amber
    col2_streaming  = col2[:4]   # policy, schedule, scaling_policy, runtime
    col2_telemetry  = col2[4:]   # streaming_event_log, streaming_instance_registry

    place_col(0, col0, SH_F, SH_K)
    place_col(1, col1, S_F,  S_K)
    y2 = place_col(2, col2_streaming, S_F, S_K)
    place_col(2, col2_telemetry, T_F, T_K, start_y=y2)
    place_col(3, col3, B_F,  B_K)
    y4 = place_col(4, col4, B_F, B_K)
    place_col(4, col4_telemetry, T_F, T_K, start_y=y4)

    # ── relationships ──────────────────────────────────────────────────────
    rels = [
        # environments → children
        ("environments",                    "pipelines",                         "env_id"),
        ("environments",                    "streaming_connectors",              "env_id"),
        ("environments",                    "batch_connection",                  "env_id"),
        ("environments",                    "batch_job",                         "env_id (denorm)"),
        ("environments",                    "audit_log",                         "env_id"),
        # pipelines → type-specific children (1:1)
        ("pipelines",                       "streaming_pipelines",               "1:1 extends"),
        ("pipelines",                       "batch_job",                         "1:1 extends"),
        ("pipelines",                       "deployments",                       "deployed via"),
        # streaming connectors → pipeline + sinks
        ("streaming_connectors",            "streaming_pipelines",               "source_connector_id"),
        ("streaming_connectors",            "streaming_pipeline_sinks",          "connector_id (sink)"),
        # streaming pipeline 1:1 extensions
        ("streaming_pipelines",             "streaming_pipeline_policy",         "governed by"),
        ("streaming_pipelines",             "streaming_pipeline_schedule",       "scheduled by"),
        ("streaming_pipelines",             "streaming_pipeline_scaling_policy", "scaled by"),
        ("streaming_pipelines",             "streaming_pipeline_sinks",          "delivers to"),
        ("streaming_pipelines",             "streaming_pipeline_runtime",        "runtime"),
        ("streaming_pipelines",             "streaming_event_log",               "writes to"),
        ("streaming_pipelines",             "streaming_instance_registry",       "registers in"),
        # deployments → audit
        ("deployments",                     "audit_log",                         "deployment_id"),
        # batch
        ("batch_connection",                "batch_table_config",                "source for"),
        ("batch_job",                       "batch_table_config",                "groups"),
        ("batch_table_config",              "batch_column_config",               "has columns"),
        ("batch_table_config",              "batch_run_log",                     "logged in"),
    ]
    for src, tgt, lbl in rels:
        if src in ids and tgt in ids:
            xml += _er_rel(ids[src], ids[tgt], lbl)

    return _wrap("Control Plane & Data Plane — Tables", xml)


# ══════════════════════════════════════════════════════════════════════════════
# 2.  ui-flow.drawio  (overview)
# ══════════════════════════════════════════════════════════════════════════════

LANE_FILLS = {
    "User":               "#EBF5FB",
    "Shared Frontend":    "#D6EAF8",
    "Shared Backend API": "#D6EAF8",
    "Streaming Frontend": "#E8F8F5",
    "Streaming Backend":  "#A9DFBF",
    "Batch Frontend":     "#FEF9E7",
    "Batch Backend":      "#FAD7A0",
}

def _act(label, parent, x, y, fill="#dae8fc", stroke="#6c8ebf", w=STEP_W, h=STEP_H):
    cid = _id()
    style = STEP_STYLE + f"fillColor={fill};strokeColor={stroke};"
    return cid, _vertex(cid, label, style, parent=parent, x=x, y=y, w=w, h=h)

def _dec(label, parent, x, y, fill="#fff2cc", stroke="#d6b656", w=DEC_W, h=DEC_H):
    cid = _id()
    style = DEC_STYLE + f"fillColor={fill};strokeColor={stroke};"
    return cid, _vertex(cid, label, style, parent=parent, x=x, y=y, w=w, h=h)

def _arr(src, tgt, label=""):
    return _edge(_id(), label, src, tgt)

def build_ui_flow():
    xml = ""
    PW = 2800
    PH = 5500
    POOL = _id()
    xml += _swimlane_container(POOL, "Control Plane UI — Overview Flow", 20, 20, PW, PH,
                               fill="#FFFFFF", stroke="#333333")

    # Lanes (vertical, horizontal=0 means vertical lanes)
    lanes = [
        ("User",                  "#FFFFFF", "#1565C0"),
        ("Shared Frontend",       "#E3F0FB", "#1565C0"),
        ("Shared Backend API",    "#C8E6FA", "#1565C0"),
        ("Streaming — Frontend",  "#E0F5EC", "#1B6B2E"),
        ("Streaming — Backend",   "#C8F0D4", "#1B6B2E"),
        ("Batch — Frontend",      "#FFF3E0", "#B36A00"),
        ("Batch — Backend",       "#FFE0A0", "#B36A00"),
    ]
    LW = PW // len(lanes)
    lane_ids = {}
    for i, (name, fill, stroke) in enumerate(lanes):
        lid = _id()
        lane_ids[name] = lid
        xml += _lane(lid, name, POOL, i * LW, 25, LW, PH - 25, fill=fill, stroke=stroke)

    # helper: place a step in a lane at y offset
    def step(lane_name, label, y, fill=None, stroke=None, w=STEP_W, h=STEP_H):
        default_fill = {"User":"#C8E6FA","Shared Frontend":"#C8E6FA","Shared Backend API":"#90CAF9",
                        "Streaming — Frontend":"#A5D6A7","Streaming — Backend":"#66BB6A",
                        "Batch — Frontend":"#FFE082","Batch — Backend":"#FFB300"}.get(lane_name, "#dae8fc")
        f = fill or default_fill
        s = stroke or "#666666"
        cid, sx = _act(label, lane_ids[lane_name], 20, y, fill=f, stroke=s, w=LW-40, h=h)
        return cid, sx

    def dec(lane_name, label, y):
        cid, dx = _dec(label, lane_ids[lane_name], (LW - DEC_W)//2, y)
        return cid, dx

    # ── SECTION 1: Auth ──────────────────────────────────────────────────────
    y = 60
    n_url,      x = step("User",               "Open frontend URL", y)            ; xml += x; y += STEP_H + GAP_Y
    n_land,     x = step("Shared Frontend",    "Render landing screen\n(Login / Sign Up)", y); xml += x
    n_choose,   x = step("User",               "Choose action", y)                ; xml += x; y += STEP_H + GAP_Y

    n_d_action, x = dec("User",                "Sign Up or Log In?", y)           ; xml += x; y += DEC_H + GAP_Y
    n_google_su,x = step("Shared Backend API", "POST /auth/oauth/google\n(Sign Up)", y); xml += x
    n_email_su, x = step("Shared Backend API", "POST /auth/signup\n(Email + Password)", y+STEP_H+GAP_Y); xml += x
    n_google_li,x = step("Shared Backend API", "POST /auth/oauth/google\n(Log In)", y); xml += x
    n_email_li, x = step("Shared Backend API", "POST /auth/login\n(Email + Password)", y+STEP_H+GAP_Y); xml += x
    n_jwt,      x = step("Shared Backend API", "Return JWT (24h)", y+2*(STEP_H+GAP_Y)); xml += x; y += 3*(STEP_H+GAP_Y)

    # ── SECTION 2: Home ──────────────────────────────────────────────────────
    n_home,     x = step("Shared Frontend",    "Render Home screen\n(Create Streaming | Create Batch | Dashboard)", y); xml += x; y += STEP_H + GAP_Y
    n_d_home,   x = dec("User",                "Action?", y)                      ; xml += x; y += DEC_H + GAP_Y

    # Dashboard branch
    n_dash_list,x = step("Shared Backend API", "GET /api/v1/pipelines\nList all pipelines", y); xml += x; y += STEP_H + GAP_Y
    n_dash_det, x = step("Shared Backend API", "GET /api/v1/pipelines/{id}\nFetch detail + run log", y); xml += x; y += STEP_H + GAP_Y
    n_d_action2,x = dec("User",                "Pipeline action?", y)             ; xml += x; y += DEC_H + GAP_Y
    n_edit,     x = step("Shared Frontend",    "Edit — re-open wizard", y)        ; xml += x
    n_rollback, x = step("Shared Backend API", "POST /deployments/{id}/rollback", y + STEP_H + GAP_Y); xml += x
    n_pause,    x = step("Shared Backend API", "PATCH /pipelines/{id}/schedule\n(Pause/Resume)", y + 2*(STEP_H+GAP_Y)); xml += x
    n_dq_edit,  x = step("Shared Backend API", "GET /dq/rules\nGET /dq/mappings\nPOST|PUT|DELETE /dq/mappings\n(Edit DQ Rules)", y + 3*(STEP_H+GAP_Y)); xml += x
    n_destroy,  x = step("Shared Backend API", "POST /pipelines/{id}/destroy", y + 4*(STEP_H+GAP_Y)); xml += x
    y += 5*(STEP_H+GAP_Y)

    # Streaming branch
    n_sw, x = step("Streaming — Frontend",
                   "[S1] POST /validate/source/sqs\n[S2] POST /validate/sinks\n     POST /storage/buckets/ensure\n"
                   "[S3] Schedule\n[S4] GET /dq/rules  POST /dq/mappings\n"
                   "[S5] POST /deployments  GET /deployments/{id} (poll)",
                   y, h=STEP_H*4)
    xml += x

    # Batch branch
    n_bw, x = step("Batch — Frontend",
                   "[B1] POST /validate/source/db  POST /batch/connections\n"
                   "[B2] GET /batch/connections/{id}/tables  POST …/conflicts\n"
                   "[B3] GET /batch/jobs/{id}  POST /batch/jobs\n"
                   "[B4] GET …/columns  POST /batch/columns/parse-ddl  POST /batch/bq/tables/ensure\n"
                   "[B5] GET /dq/rules  POST /dq/mappings\n"
                   "[B6] POST /batch/table-configs  POST …/{id}/columns  POST /batch/jobs/{id}/finalize\n"
                   "[B7] POST /batch/dags/generate (deploy=true)",
                   y, h=STEP_H*5)
    xml += x
    y += STEP_H*5 + GAP_Y

    n_return, x = step("Shared Frontend", "Return to Home screen", y)             ; xml += x

    # ── ARROWS ───────────────────────────────────────────────────────────────
    for src, tgt, lbl in [
        (n_url,      n_land,      ""),
        (n_land,     n_choose,    ""),
        (n_choose,   n_d_action,  ""),
        (n_d_action, n_google_su, "Sign Up (Google)"),
        (n_d_action, n_email_su,  "Sign Up (Email)"),
        (n_d_action, n_google_li, "Log In (Google)"),
        (n_d_action, n_email_li,  "Log In (Email)"),
        (n_google_su,n_jwt,       ""),
        (n_email_su, n_jwt,       ""),
        (n_google_li,n_jwt,       ""),
        (n_email_li, n_jwt,       ""),
        (n_jwt,      n_home,      ""),
        (n_home,     n_d_home,    ""),
        (n_d_home,   n_dash_list, "Dashboard"),
        (n_d_home,   n_sw,        "Create Streaming"),
        (n_d_home,   n_bw,        "Create Batch"),
        (n_dash_list,n_dash_det,  ""),
        (n_dash_det, n_d_action2, ""),
        (n_d_action2,n_edit,      "Edit"),
        (n_d_action2,n_rollback,  "Rollback"),
        (n_d_action2,n_pause,     "Pause/Resume"),
        (n_d_action2,n_dq_edit,   "Edit DQ Rules"),
        (n_d_action2,n_destroy,   "Destroy"),
        (n_sw,       n_return,    ""),
        (n_bw,       n_return,    ""),
    ]:
        xml += _arr(src, tgt, lbl)

    return _wrap("UI Flow — Overview", xml)


# ══════════════════════════════════════════════════════════════════════════════
# 3.  ui-streaming.drawio
# ══════════════════════════════════════════════════════════════════════════════
def build_ui_streaming():
    xml = ""
    PW = 1600; PH = 5000
    POOL = _id()
    xml += _swimlane_container(POOL, "Streaming Pipeline — Create / Deploy Wizard",
                               20, 20, PW, PH, fill="#FFFFFF", stroke="#1B6B2E")
    lanes = [
        ("User",                "#FFFFFF", "#1565C0"),
        ("Streaming — Frontend","#E0F5EC", "#1B6B2E"),
        ("Streaming — Backend", "#C8F0D4", "#1B6B2E"),
        ("Infrastructure",      "#A5D6A7", "#1B5E20"),
    ]
    LW = PW // len(lanes)
    lane_ids = {}
    for i, (name, fill, stroke) in enumerate(lanes):
        lid = _id()
        lane_ids[name] = lid
        xml += _lane(lid, name, POOL, i * LW, 25, LW, PH - 25, fill=fill, stroke=stroke)

    def s(lane, label, y, h=STEP_H):
        cid = _id()
        fill = {"User":"#C8E6FA","Streaming — Frontend":"#A5D6A7",
                "Streaming — Backend":"#66BB6A","Infrastructure":"#388E3C"}.get(lane,"#dae8fc")
        stroke = "#1B6B2E" if lane != "User" else "#1565C0"
        style = STEP_STYLE + f"fillColor={fill};strokeColor={stroke};"
        return cid, _vertex(cid, label, style, parent=lane_ids[lane], x=20, y=y, w=LW-40, h=h)

    def d(lane, label, y):
        cid = _id()
        style = DEC_STYLE + "fillColor=#fff2cc;strokeColor=#d6b656;"
        return cid, _vertex(cid, label, style, parent=lane_ids[lane],
                            x=(LW-DEC_W)//2, y=y, w=DEC_W, h=DEC_H)

    y = 60
    n_start, x = s("User", "Click Create Streaming Pipeline", y)   ; xml += x; y += STEP_H + GAP_Y

    # S1 Source
    n_s1_form,  x = s("Streaming — Frontend", "Show Source Config form\n(AWS region, SQS URL, credentials, GCP project)", y, h=60); xml += x
    n_s1_enter, x = s("User", "Enter / correct credentials", y)    ; xml += x; y += 60 + GAP_Y
    n_s1_api,   x = s("Streaming — Backend", "POST /api/v1/validate/source/sqs\nVerify queue reachable, check IAM permissions", y, h=60); xml += x
    n_s1_d,     x = d("Streaming — Frontend", "SQS valid?", y + 70); xml += x; y += 60 + DEC_H + GAP_Y*2

    # S2 Sinks
    n_s2_form,  x = s("Streaming — Frontend", "Show Sink Config form\n(Pub/Sub topic, BigQuery table)", y, h=60)  ; xml += x
    n_s2_enter, x = s("User", "Enter / correct sink details", y)   ; xml += x; y += 60 + GAP_Y
    n_s2_api,   x = s("Streaming — Backend", "POST /api/v1/validate/sinks\nVerify Pub/Sub + BQ write permissions", y, h=60); xml += x
    n_s2_d,     x = d("Streaming — Frontend", "Sinks valid?", y + 70); xml += x
    n_s2_bkt,   x = s("Streaming — Backend", "POST /api/v1/storage/buckets/ensure\nCreate GCS bucket for Function zip", y, h=60); xml += x; y += 60 + DEC_H + GAP_Y*2

    # S3 Schedule
    n_s3_form,  x = s("Streaming — Frontend", "Show Schedule form\n(cron expression, timezone)", y); xml += x
    n_s3_enter, x = s("User", "Enter schedule", y)                 ; xml += x; y += STEP_H + GAP_Y

    # S4 DQ
    n_s4_cat,   x = s("Streaming — Backend", "GET /api/v1/dq/rules?job_type=streaming\nLoad rule catalog", y); xml += x
    n_s4_form,  x = s("Streaming — Frontend", "Show DQ Rules form\n(field selector, rule picker, config fields)", y, h=60); xml += x
    n_s4_user,  x = s("User", "Add rule mappings (optional)", y)   ; xml += x; y += 60 + GAP_Y
    n_s4_api,   x = s("Streaming — Backend", "POST /api/v1/dq/mappings\nInsert into dq_rule_mapping", y); xml += x; y += STEP_H + GAP_Y

    # S5 Deploy
    n_s5_rev,   x = s("Streaming — Frontend", "Show Review & Confirm page\n(all config, estimated cost)", y, h=60); xml += x
    n_s5_user,  x = s("User", "Click Deploy", y)                   ; xml += x; y += 60 + GAP_Y
    n_s5_dep,   x = s("Streaming — Backend",
                       "POST /api/v1/deployments\nInsert pipelines + streaming_pipelines + sinks + schedule + policy\nSpawn async Terraform task", y, h=80); xml += x; y += 80 + GAP_Y
    n_s5_tf,    x = s("Infrastructure",
                       "terraform init\nterraform plan\nterraform apply\n(Cloud Function, Scheduler, Pub/Sub, BQ, IAM)", y, h=80); xml += x; y += 80 + GAP_Y
    n_s5_ins,   x = s("Streaming — Backend",
                       "POST /api/v1/deployments/insert\nPersist Terraform outputs", y); xml += x; y += STEP_H + GAP_Y

    # S6 Poll
    n_s6_poll,  x = s("Streaming — Frontend",
                       "GET /api/v1/deployments/{id}\nPoll every 3s — show progress bar", y); xml += x
    n_s6_d,     x = d("Streaming — Frontend", "Succeeded?", y + STEP_H + GAP_Y); xml += x; y += STEP_H + DEC_H + 2*GAP_Y
    n_s6_ok,    x = s("Streaming — Frontend", "Show success:\nCloud Function URL, BQ table, Pub/Sub topic", y, h=60); xml += x
    n_s6_err,   x = s("Streaming — Frontend", "Show error logs\nOffer Retry / Rollback", y, h=60); xml += x; y += 60 + GAP_Y
    n_done,     x = s("Streaming — Frontend", "Return to Home screen", y)       ; xml += x

    for src, tgt, lbl in [
        (n_start,   n_s1_form,  ""),
        (n_start,   n_s1_enter, ""),
        (n_s1_enter,n_s1_api,   ""),
        (n_s1_api,  n_s1_d,     ""),
        (n_s1_d,    n_s2_form,  "valid"),
        (n_s1_d,    n_s1_enter, "invalid — retry"),
        (n_s2_form, n_s2_enter, ""),
        (n_s2_enter,n_s2_api,   ""),
        (n_s2_api,  n_s2_d,     ""),
        (n_s2_d,    n_s2_bkt,   "valid"),
        (n_s2_d,    n_s2_enter, "invalid — retry"),
        (n_s2_bkt,  n_s3_form,  ""),
        (n_s3_enter,n_s4_cat,   ""),
        (n_s4_cat,  n_s4_form,  ""),
        (n_s4_form, n_s4_user,  ""),
        (n_s4_user, n_s4_api,   ""),
        (n_s4_api,  n_s5_rev,   ""),
        (n_s5_user, n_s5_dep,   ""),
        (n_s5_dep,  n_s5_tf,    ""),
        (n_s5_tf,   n_s5_ins,   ""),
        (n_s5_ins,  n_s6_poll,  ""),
        (n_s6_poll, n_s6_d,     ""),
        (n_s6_d,    n_s6_ok,    "yes"),
        (n_s6_d,    n_s6_err,   "no"),
        (n_s6_ok,   n_done,     ""),
        (n_s6_err,  n_done,     ""),
    ]:
        xml += _arr(src, tgt, lbl)

    return _wrap("Streaming Wizard", xml)


# ══════════════════════════════════════════════════════════════════════════════
# 4.  ui-batch.drawio
# ══════════════════════════════════════════════════════════════════════════════
def build_ui_batch():
    xml = ""
    PW = 1600; PH = 7000
    POOL = _id()
    xml += _swimlane_container(POOL, "Batch Pipeline — Create / Configure Wizard",
                               20, 20, PW, PH, fill="#FFFFFF", stroke="#B36A00")
    lanes = [
        ("User",               "#FFFFFF", "#1565C0"),
        ("Batch — Frontend",   "#FFF3E0", "#B36A00"),
        ("Batch — Backend",    "#FFE082", "#B36A00"),
        ("Infrastructure",     "#FFB300", "#7A4500"),
    ]
    LW = PW // len(lanes)
    lane_ids = {}
    for i, (name, fill, stroke) in enumerate(lanes):
        lid = _id()
        lane_ids[name] = lid
        xml += _lane(lid, name, POOL, i * LW, 25, LW, PH - 25, fill=fill, stroke=stroke)

    def s(lane, label, y, h=STEP_H):
        cid = _id()
        fill = {"User":"#C8E6FA","Batch — Frontend":"#FFE082",
                "Batch — Backend":"#FFB300","Infrastructure":"#F57F17"}.get(lane,"#FFE082")
        stroke = "#B36A00" if lane != "User" else "#1565C0"
        style = STEP_STYLE + f"fillColor={fill};strokeColor={stroke};"
        return cid, _vertex(cid, label, style, parent=lane_ids[lane], x=20, y=y, w=LW-40, h=h)

    def d(lane, label, y):
        cid = _id()
        style = DEC_STYLE + "fillColor=#fff2cc;strokeColor=#d6b656;"
        return cid, _vertex(cid, label, style, parent=lane_ids[lane],
                            x=(LW-DEC_W)//2, y=y, w=DEC_W, h=DEC_H)

    y = 60
    n_start, x = s("User","Click Create Batch Pipeline", y)   ; xml += x; y += STEP_H + GAP_Y

    # B1 Connection
    n_b1_form,  x = s("Batch — Frontend","Show Source Connection form\n(DB type, JDBC URL, driver, GCS JAR, Secret ref)", y, h=60); xml += x
    n_b1_user,  x = s("User","Enter / correct connection details", y); xml += x; y += 60 + GAP_Y
    n_b1_test,  x = s("Batch — Backend","POST /api/v1/validate/source/db\nOpen JDBC, SELECT 1, verify privilege", y, h=60); xml += x
    n_b1_d,     x = d("Batch — Frontend","Connection valid?", y+70)  ; xml += x; y += 60 + DEC_H + 2*GAP_Y
    n_b1_save,  x = s("Batch — Backend","POST /api/v1/batch/connections\nINSERT INTO batch_connection", y); xml += x; y += STEP_H + GAP_Y

    # B2 Tables
    n_b2_list,  x = s("Batch — Backend","GET /api/v1/batch/connections/{id}/tables\nQuery INFORMATION_SCHEMA.TABLES on RDS", y, h=60); xml += x
    n_b2_pick,  x = s("Batch — Frontend","Show table multi-select\n(schema grouping, search)", y, h=60); xml += x
    n_b2_user,  x = s("User","Check/uncheck tables", y)             ; xml += x; y += 60 + GAP_Y
    n_b2_conf,  x = s("Batch — Backend","POST /api/v1/batch/connections/{id}/tables/conflicts\nCheck global unique index", y, h=60); xml += x
    n_b2_d,     x = d("Batch — Frontend","Conflicts?", y+70)        ; xml += x; y += 60 + DEC_H + GAP_Y
    n_b2_res,   x = s("User","Resolve each conflict\n(Keep / Update / Move)", y); xml += x; y += STEP_H + GAP_Y

    # B3 Job Settings
    n_b3_form,  x = s("Batch — Frontend","Show Batch Job Settings form\n(load_type, schedule, scd_type, BQ dataset,\nservice account, Dataflow region, temp bucket)", y, h=80); xml += x
    n_b3_user,  x = s("User","Enter job settings", y)               ; xml += x; y += 80 + GAP_Y
    n_b3_get,   x = s("Batch — Backend","GET /api/v1/batch/jobs/{job_id}\nLook up existing job by deterministic UUID-v5", y, h=60); xml += x
    n_b3_d,     x = d("Batch — Frontend","Job exists?", y+70)       ; xml += x; y += 60 + DEC_H + GAP_Y
    n_b3_info,  x = s("Batch — Frontend","Show: Tables will join existing DAG\n(dag_id_prefix, current table count)", y, h=60); xml += x
    n_b3_new,   x = s("Batch — Backend","POST /api/v1/batch/jobs\nINSERT INTO batch_job (UUID-v5)", y, h=60)  ; xml += x; y += 60 + GAP_Y

    # B4 Columns
    n_b4_rds,   x = s("Batch — Backend","GET /api/v1/batch/connections/{id}/tables/{t}/columns\nQuery INFORMATION_SCHEMA.COLUMNS, map types", y, h=80); xml += x
    n_b4_d,     x = d("Batch — Backend","RDS discovery\nsucceeded?", y+90)      ; xml += x; y += 80 + DEC_H + GAP_Y
    n_b4_ddl_f, x = s("Batch — Frontend","Show DDL upload form\n(paste CREATE TABLE statement)", y, h=60); xml += x
    n_b4_ddl_u, x = s("User","Paste / upload DDL", y)               ; xml += x; y += 60 + GAP_Y
    n_b4_ddl_p, x = s("Batch — Backend","POST /api/v1/batch/columns/parse-ddl\nParse DDL → map to BQ types", y, h=60); xml += x
    n_b4_bq,    x = s("Batch — Backend","BQ tables.get (if BQ table exists)\nFetch existing schema for diff", y, h=60); xml += x; y += 60 + GAP_Y
    n_b4_diff,  x = s("Batch — Frontend","Show side-by-side column diff\n✓ agree  ⚠ mismatch  + new  - dropped\n(diff only if BQ table already exists)", y, h=80); xml += x
    n_b4_mark,  x = s("User","Mark PK columns, watermark column,\nreview / override BQ types", y, h=60)     ; xml += x; y += 80 + GAP_Y
    n_b4_val,   x = s("Batch — Backend","POST /api/v1/validate/batch/table-config\nCheck PK, watermark, type compatibility", y, h=60); xml += x
    n_b4_vd,    x = d("Batch — Frontend","Config valid?", y+70)     ; xml += x; y += 60 + DEC_H + GAP_Y
    n_b4_ens,   x = s("Batch — Backend","POST /api/v1/batch/bq/tables/ensure\nCreate destination + staging BQ tables if absent\n(SCD2 adds eff_from/eff_to/is_current/is_active)", y, h=80); xml += x; y += 80 + GAP_Y

    # B5 DQ
    n_b5_cat,   x = s("Batch — Backend","GET /api/v1/dq/rules?job_type=batch\nLoad rule catalog + inherited dataset-level mappings", y, h=60); xml += x
    n_b5_form,  x = s("Batch — Frontend","Show DQ Rules form\n(inherited rules read-only, column selector,\nrule picker, config fields from config_schema)", y, h=80); xml += x
    n_b5_user,  x = s("User","Add rule mappings per column (optional)", y); xml += x; y += 80 + GAP_Y
    n_b5_api,   x = s("Batch — Backend","POST /api/v1/dq/mappings\nINSERT INTO dq_rule_mapping", y, h=60)  ; xml += x; y += 60 + GAP_Y

    # B6 Save (3 steps)
    n_b6_prev,  x = s("Batch — Frontend","Show preview\nTable → DAG chunk mapping", y, h=60); xml += x
    n_b6_user,  x = s("User","Confirm", y)                          ; xml += x; y += 60 + GAP_Y
    n_b6_tc,    x = s("Batch — Backend","[1/3] POST /api/v1/batch/table-configs\nINSERT INTO batch_table_config\n→ returns table_config_id per table", y, h=80); xml += x; y += 80 + GAP_Y
    n_b6_cc,    x = s("Batch — Backend","[2/3] POST /api/v1/batch/table-configs/{id}/columns\nINSERT INTO batch_column_config (one per table)", y, h=80); xml += x; y += 80 + GAP_Y
    n_b6_fin,   x = s("Batch — Backend","[3/3] POST /api/v1/batch/jobs/{job_id}/finalize\nUPDATE batch_job.table_count\n→ returns DAG preview", y, h=80); xml += x; y += 80 + GAP_Y

    # B7 DAG Generate + Deploy
    n_b7_gen,   x = s("Infrastructure","POST /api/v1/batch/dags/generate\nRun generate_dags.py, produce DAG .py chunk files,\nand deploy to Composer when deploy=true", y, h=80); xml += x; y += 80 + GAP_Y
    n_done,     x = s("Batch — Frontend","Show success:\nComposer DAG name(s), BQ dataset, schedule", y, h=60); xml += x; y += 60 + GAP_Y
    n_home,     x = s("Batch — Frontend","Return to Home screen", y); xml += x

    for src, tgt, lbl in [
        (n_start,   n_b1_form,  ""),
        (n_start,   n_b1_user,  ""),
        (n_b1_user, n_b1_test,  ""),
        (n_b1_test, n_b1_d,     ""),
        (n_b1_d,    n_b1_save,  "valid"),
        (n_b1_d,    n_b1_user,  "invalid — retry"),
        (n_b1_save, n_b2_list,  ""),
        (n_b2_list, n_b2_pick,  ""),
        (n_b2_pick, n_b2_user,  ""),
        (n_b2_user, n_b2_conf,  ""),
        (n_b2_conf, n_b2_d,     ""),
        (n_b2_d,    n_b3_form,  "no conflicts"),
        (n_b2_d,    n_b2_res,   "conflicts"),
        (n_b2_res,  n_b3_form,  ""),
        (n_b3_user, n_b3_get,   ""),
        (n_b3_get,  n_b3_d,     ""),
        (n_b3_d,    n_b3_info,  "yes"),
        (n_b3_d,    n_b3_new,   "no — create"),
        (n_b3_info, n_b4_rds,   ""),
        (n_b3_new,  n_b4_rds,   ""),
        (n_b4_rds,  n_b4_d,     ""),
        (n_b4_d,    n_b4_bq,    "yes"),
        (n_b4_d,    n_b4_ddl_f, "no — fallback"),
        (n_b4_ddl_u,n_b4_ddl_p, ""),
        (n_b4_ddl_p,n_b4_diff,  ""),
        (n_b4_bq,   n_b4_diff,  ""),
        (n_b4_diff, n_b4_mark,  ""),
        (n_b4_mark, n_b4_val,   ""),
        (n_b4_val,  n_b4_vd,    ""),
        (n_b4_vd,   n_b4_ens,   "valid"),
        (n_b4_vd,   n_b4_mark,  "invalid — correct"),
        (n_b4_ens,  n_b5_cat,   ""),
        (n_b5_cat,  n_b5_form,  ""),
        (n_b5_form, n_b5_user,  ""),
        (n_b5_user, n_b5_api,   ""),
        (n_b5_api,  n_b6_prev,  ""),
        (n_b6_user, n_b6_tc,    ""),
        (n_b6_tc,   n_b6_cc,    ""),
        (n_b6_cc,   n_b6_fin,   ""),
        (n_b6_fin,  n_b7_gen,   ""),
        (n_b7_gen,  n_done,     ""),
        (n_done,    n_home,     ""),
    ]:
        xml += _arr(src, tgt, lbl)

    return _wrap("Batch Wizard", xml)


# ══════════════════════════════════════════════════════════════════════════════
# 5.  architecture-overview.drawio
# ══════════════════════════════════════════════════════════════════════════════
def build_architecture_overview():
    """Bird's-eye, technology-free overview of the overall data flow."""
    xml = ""

    def _sty(fill, stroke, bold=False, fc="#000000", font_size=13):
        return (f"rounded=1;whiteSpace=wrap;html=1;fontSize={font_size};"
                f"fontStyle={'1' if bold else '0'};"
                f"fillColor={fill};strokeColor={stroke};fontColor={fc};")

    # ── Palette ───────────────────────────────────────────────────────────────
    S_USER = _sty("#1565C0", "#0D47A1", bold=True, fc="#FFFFFF", font_size=14)
    S_CP   = _sty("#BBDEFB", "#1565C0", bold=True, font_size=14)   # control plane
    S_SRC  = _sty("#FFE0B2", "#E65100", font_size=13)               # external sources
    S_ING  = _sty("#C8E6C9", "#2E7D32", font_size=13)               # ingestion layer
    S_WH   = _sty("#EDE7F6", "#4527A0", bold=True, font_size=14)    # data warehouse
    S_DQ   = _sty("#FFF9C4", "#F9A825", font_size=13)               # data quality
    S_AL   = _sty("#FCE4EC", "#880E4F", font_size=13)               # alerting

    def bx(label, style, x, y, w, h):
        cid = _id()
        return cid, _vertex(cid, label, style, x=x, y=y, w=w, h=h)

    def down(src, tgt, lbl="", color="#555555", font_size=12):
        s = (f"edgeStyle=orthogonalEdgeStyle;html=1;fontSize={font_size};"
             f"strokeColor={color};"
             f"exitX=0.5;exitY=1;exitDx=0;exitDy=0;"
             f"entryX=0.5;entryY=0;entryDx=0;entryDy=0;")
        return _edge(_id(), lbl, src, tgt, style=s)

    def diag(src, tgt, lbl="", color="#555555", ex=0.5, ey=1.0, nx=0.5, ny=0.0):
        s = (f"edgeStyle=orthogonalEdgeStyle;html=1;fontSize=12;"
             f"strokeColor={color};"
             f"exitX={ex};exitY={ey};exitDx=0;exitDy=0;"
             f"entryX={nx};entryY={ny};entryDx=0;entryDy=0;")
        return _edge(_id(), lbl, src, tgt, style=s)

    def dash(src, tgt, lbl="", color="#9E9E9E"):
        s = (f"edgeStyle=orthogonalEdgeStyle;html=1;fontSize=11;"
             f"dashed=1;dashPattern=6 3;strokeColor={color};")
        return _edge(_id(), lbl, src, tgt, style=s)

    # ── Layout constants ──────────────────────────────────────────────────────
    CX  = 760   # horizontal centre of the page
    LX  = 120   # left column x (streaming source)
    RX  = 1260  # right column x (batch source)
    BW  = 300   # standard box width
    BH  = 65    # standard box height

    # ── Row 1 — Users ─────────────────────────────────────────────────────────
    id_u, b = bx("Users & Data Engineers", S_USER, CX, 30, BW, BH); xml += b

    # ── Row 2 — Control Plane ─────────────────────────────────────────────────
    id_cp, b = bx("Pipeline Management\n& Control Plane",
                  S_CP, CX, 160, BW, BH); xml += b

    xml += down(id_u, id_cp, "configure & deploy pipelines",
                color="#1565C0", font_size=11)

    # ── Row 3 — Source group labels (italic text only) ────────────────────────
    xml += _vertex(_id(), "Real-Time Event Streams",
                   "text;html=1;strokeColor=none;fillColor=none;"
                   "align=center;fontSize=12;fontStyle=2;",
                   x=LX, y=298, w=BW, h=24)
    xml += _vertex(_id(), "Operational Databases",
                   "text;html=1;strokeColor=none;fillColor=none;"
                   "align=center;fontSize=12;fontStyle=2;",
                   x=RX, y=298, w=BW, h=24)

    # ── Row 3 — Sources ───────────────────────────────────────────────────────
    id_ev,  b = bx("Event Sources\n(application events, CDC)", S_SRC, LX, 330, BW, BH); xml += b
    id_db,  b = bx("Relational Databases\n(operational systems)",  S_SRC, RX, 330, BW, BH); xml += b

    # Control plane manages both ingestion paths (dashed)
    xml += dash(id_cp, id_ev, "manages", color="#1565C0")
    xml += dash(id_cp, id_db, "manages", color="#1565C0")

    # ── Row 4 — Ingestion ─────────────────────────────────────────────────────
    id_si, b = bx("Streaming Ingestion\n(real-time, continuous)", S_ING, LX, 470, BW, BH); xml += b
    id_bi, b = bx("Batch Ingestion\n(scheduled, incremental)",    S_ING, RX, 470, BW, BH); xml += b

    xml += down(id_ev, id_si, "continuous event stream")
    xml += down(id_db, id_bi, "scheduled extract")

    # ── Row 5 — Data Warehouse ────────────────────────────────────────────────
    id_wh, b = bx("Data Warehouse", S_WH, CX, 620, BW, BH); xml += b

    xml += diag(id_si, id_wh, "validated & deduplicated",
                color="#2E7D32", ex=1, ey=0.5, nx=0, ny=0.5)
    xml += diag(id_bi, id_wh, "merged & historised",
                color="#2E7D32", ex=0, ey=0.5, nx=1, ny=0.5)

    # ── Row 6 — Data Quality ──────────────────────────────────────────────────
    id_dq, b = bx("Data Quality Monitoring", S_DQ, CX, 760, BW, BH); xml += b
    xml += down(id_wh, id_dq, "continuous quality checks", color="#F9A825")

    # ── Row 7 — Alerting ──────────────────────────────────────────────────────
    id_al, b = bx("Alerting & Notifications", S_AL, CX, 900, BW, BH); xml += b
    xml += down(id_dq, id_al, "failures & anomalies", color="#880E4F")

    # DQ also feeds back to Control Plane (observability loop, dashed)
    xml += dash(id_al, id_cp, "operational feedback", color="#880E4F")

    return _wrap("Architecture Overview", xml)


# ─── write files ──────────────────────────────────────────────────────────────
if __name__ == "__main__":
    out_dir = os.path.dirname(os.path.abspath(__file__))
    files = {
        "control-data-plane-tables.drawio": build_er(),
        "ui-flow.drawio":                   build_ui_flow(),
        "ui-streaming.drawio":              build_ui_streaming(),
        "ui-batch.drawio":                  build_ui_batch(),
        "architecture-overview.drawio":     build_architecture_overview(),
    }
    for fname, content in files.items():
        path = os.path.join(out_dir, fname)
        with open(path, "w", encoding="utf-8") as f:
            f.write(content)
        print(f"  wrote {path}  ({len(content):,} bytes)")
    print("Done.")
