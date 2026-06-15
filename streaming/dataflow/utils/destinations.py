"""Load enabled destination connectors for a pipeline from DB."""
import logging
from .db import get_db_connection

logger = logging.getLogger(__name__)

def load_bq_destinations(pipeline_id: str) -> list[dict]:
    """
    Returns list of dicts:
    [{"table_ref": "project.dataset.table", "pipeline_connector_id": "..."}]
    """
    conn = get_db_connection()
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT 
                sc.config,
                spc.pipeline_connector_id,
                spc.transformations                             -- NEW
            FROM streaming_pipeline_connectors spc
            JOIN streaming_connectors sc 
                ON sc.connector_id = spc.connector_id
            WHERE spc.pipeline_id = %s
              AND spc.enabled = TRUE
              AND sc.type = 'gcp_bigquery'
            ORDER BY spc.order_index
            """,
            (pipeline_id,),
        )
        rows = cur.fetchall()

    destinations = []
    for config, pipeline_connector_id, transformations in rows:  # ← unpack transformations(new)
        project = config.get("project_id", "")
        dataset = config.get("dataset_id", "")
        table   = config.get("table_id", "")
        if project and dataset and table:
            t = transformations or {}              # ← use transformations from DB NEW
            destinations.append({
                "table_ref": f"{project}.{dataset}.{table}",
                "pipeline_connector_id": str(pipeline_connector_id),
                "routing_field" :          str(t.get("routing_field") or "").strip(),  # ← NEW
                "routing_value":          str(t.get("routing_value") or "").strip(),    # ← NEW
                "apply_flattening":       bool(t.get("apply_flattening", True)),        # ← NEW
                "transformations":        t ,                                           # ← NEW
            })
            logger.info("Loaded BQ destination: %s routing_field=%r routing_value=%r", 
                f"{project}.{dataset}.{table}",t.get("routing_field"),t.get("routing_value")) #new
    return destinations