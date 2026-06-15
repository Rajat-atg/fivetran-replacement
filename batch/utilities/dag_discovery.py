"""
dag_discovery.py — Source RDS schema discovery utilities.

Used by the UI backend (via Airflow REST API trigger or direct import) to
auto-populate batch_table_config and batch_column_config rows without
requiring users to type column metadata manually.

This module connects directly to the AWS RDS instance using the same JDBC
credentials stored in batch_connection.  It does NOT require a separate
Cloud Function — Airflow workers already have network access to RDS because
they need it for Dataflow JDBC extraction.

Supported source DB types
--------------------------
  mysql     — connects via PyMySQL
  postgres  — connects via psycopg2
  mssql     — connects via pymssql

Usage (from Airflow task or backend API handler)
------------------------------------------------
    from batch.utilities.dag_discovery import discover_tables, discover_columns

    tables = discover_tables(
        db_type="mysql",
        host="my-rds.us-east-1.rds.amazonaws.com",
        port=3306,
        database="mydb",
        username="reader",
        password="secret",
    )
    # returns: [{"table_name": "orders"}, {"table_name": "customers"}, ...]

    columns = discover_columns(
        db_type="mysql",
        host=..., port=..., database=..., username=..., password=...,
        table_name="orders",
    )
    # returns list of ColumnMeta dicts — see discover_columns docstring
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


# ---------------------------------------------------------------------------
# Data structures
# ---------------------------------------------------------------------------

@dataclass
class TableMeta:
    table_name: str
    row_count: int | None = None
    estimated_source_bytes: int | None = None


@dataclass
class ColumnMeta:
    column_name: str
    source_data_type: str          # raw DB type string
    target_data_type: str              # mapped BQ type (from batch_type_map)
    is_nullable: bool
    is_primary_key: bool
    column_order: int
    source_cast_expr: str | None   # e.g. "DATE_FORMAT(%s,'%%Y-%%m-%%d %%H:%%i:%%s')"
    char_max_length: int | None = None


# ---------------------------------------------------------------------------
# Type mapping (mirrors batch_type_map seed data in the SQL schema)
# ---------------------------------------------------------------------------

# Maps (db_type, source_data_type_upper) → (target_data_type, source_cast_expr | None)
_TYPE_MAP: dict[tuple[str, str], tuple[str, str | None]] = {
    # MySQL
    ("mysql", "VARCHAR"):     ("STRING",  None),
    ("mysql", "CHAR"):        ("STRING",  None),
    ("mysql", "TEXT"):        ("STRING",  None),
    ("mysql", "MEDIUMTEXT"):  ("STRING",  None),
    ("mysql", "LONGTEXT"):    ("STRING",  None),
    ("mysql", "TINYINT"):     ("INT64",   None),
    ("mysql", "SMALLINT"):    ("INT64",   None),
    ("mysql", "INT"):         ("INT64",   None),
    ("mysql", "MEDIUMINT"):   ("INT64",   None),
    ("mysql", "BIGINT"):      ("INT64",   None),
    ("mysql", "DECIMAL"):     ("NUMERIC", None),
    ("mysql", "NUMERIC"):     ("NUMERIC", None),
    ("mysql", "FLOAT"):       ("FLOAT64", None),
    ("mysql", "DOUBLE"):      ("FLOAT64", None),
    ("mysql", "DATE"):        ("DATE",      "DATE_FORMAT(%s,'%%Y-%%m-%%d')"),
    ("mysql", "DATETIME"):    ("DATETIME",  "DATE_FORMAT(%s,'%%Y-%%m-%%d %%H:%%i:%%s')"),
    ("mysql", "TIMESTAMP"):   ("TIMESTAMP", "DATE_FORMAT(%s,'%%Y-%%m-%%d %%H:%%i:%%s')"),
    ("mysql", "BOOLEAN"):     ("BOOL",    None),
    ("mysql", "JSON"):        ("STRING",  None),
    ("mysql", "BLOB"):        ("BYTES",   None),
    # PostgreSQL
    ("postgres", "VARCHAR"):           ("STRING",  None),
    ("postgres", "CHARACTER VARYING"): ("STRING",  None),
    ("postgres", "CHAR"):              ("STRING",  None),
    ("postgres", "TEXT"):              ("STRING",  None),
    ("postgres", "SMALLINT"):          ("INT64",   None),
    ("postgres", "INTEGER"):           ("INT64",   None),
    ("postgres", "BIGINT"):            ("INT64",   None),
    ("postgres", "NUMERIC"):           ("NUMERIC", None),
    ("postgres", "DECIMAL"):           ("NUMERIC", None),
    ("postgres", "REAL"):              ("FLOAT64", None),
    ("postgres", "DOUBLE PRECISION"):  ("FLOAT64", None),
    ("postgres", "DATE"):              ("DATE",      "TO_CHAR(%s,'YYYY-MM-DD')"),
    ("postgres", "TIMESTAMP"):         ("DATETIME",  "TO_CHAR(%s,'YYYY-MM-DD HH24:MI:SS')"),
    ("postgres", "TIMESTAMP WITHOUT TIME ZONE"): ("DATETIME", "TO_CHAR(%s,'YYYY-MM-DD HH24:MI:SS')"),
    ("postgres", "TIMESTAMPTZ"):       ("TIMESTAMP", "TO_CHAR(%s AT TIME ZONE 'UTC','YYYY-MM-DD HH24:MI:SS')"),
    ("postgres", "BOOLEAN"):           ("BOOL",    None),
    ("postgres", "JSON"):              ("STRING",  None),
    ("postgres", "JSONB"):             ("STRING",  None),
    ("postgres", "BYTEA"):             ("BYTES",   None),
    ("postgres", "UUID"):              ("STRING",  None),
    # MSSQL
    ("mssql", "VARCHAR"):          ("STRING",  None),
    ("mssql", "NVARCHAR"):         ("STRING",  None),
    ("mssql", "CHAR"):             ("STRING",  None),
    ("mssql", "NCHAR"):            ("STRING",  None),
    ("mssql", "TEXT"):             ("STRING",  None),
    ("mssql", "NTEXT"):            ("STRING",  None),
    ("mssql", "TINYINT"):          ("INT64",   None),
    ("mssql", "SMALLINT"):         ("INT64",   None),
    ("mssql", "INT"):              ("INT64",   None),
    ("mssql", "BIGINT"):           ("INT64",   None),
    ("mssql", "DECIMAL"):          ("NUMERIC", None),
    ("mssql", "NUMERIC"):          ("NUMERIC", None),
    ("mssql", "FLOAT"):            ("FLOAT64", None),
    ("mssql", "REAL"):             ("FLOAT64", None),
    ("mssql", "DATE"):             ("DATE",      "CONVERT(varchar,{col},23)"),
    ("mssql", "DATETIME"):         ("DATETIME",  "CONVERT(varchar,{col},120)"),
    ("mssql", "DATETIME2"):        ("DATETIME",  "CONVERT(varchar,{col},120)"),
    ("mssql", "SMALLDATETIME"):    ("DATETIME",  "CONVERT(varchar,{col},120)"),
    ("mssql", "DATETIMEOFFSET"):   ("TIMESTAMP", "CONVERT(varchar,{col},127)"),
    ("mssql", "BIT"):              ("BOOL",    None),
    ("mssql", "VARBINARY"):        ("BYTES",   None),
    ("mssql", "UNIQUEIDENTIFIER"): ("STRING",  None),
}


def _map_type(db_type: str, source_data_type: str) -> tuple[str, str | None]:
    """
    Return (target_data_type, source_cast_expr) for a given source column type.
    Falls back to STRING / None for unmapped types.
    """
    key = (db_type.lower(), source_data_type.upper())
    return _TYPE_MAP.get(key, ("STRING", None))


# ---------------------------------------------------------------------------
# Connection helpers
# ---------------------------------------------------------------------------

def _connect(db_type: str, host: str, port: int, database: str,
             username: str, password: str) -> Any:
    """Return a DB-API 2.0 connection for the given source DB type."""
    dt = db_type.lower()
    if dt == "mysql":
        import pymysql
        return pymysql.connect(
            host=host, port=port, database=database,
            user=username, password=password,
            connect_timeout=10,
        )
    if dt == "postgres":
        import psycopg2
        return psycopg2.connect(
            host=host, port=port, dbname=database,
            user=username, password=password,
            connect_timeout=10,
        )
    if dt == "mssql":
        import pymssql
        return pymssql.connect(
            server=host, port=port, database=database,
            user=username, password=password,
            login_timeout=10,
        )
    raise ValueError(f"Unsupported db_type: {db_type!r}. Must be mysql | postgres | mssql.")


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------

def discover_tables(
    db_type: str,
    host: str,
    port: int,
    database: str,
    username: str,
    password: str,
    schema: str | None = None,
) -> list[TableMeta]:
    """
    List all user tables in the source schema.

    Args:
        db_type:   mysql | postgres | mssql
        host:      RDS endpoint hostname
        port:      TCP port (3306 / 5432 / 1433)
        database:  Database / catalog name
        username / password: credentials (prefer fetching from Secret Manager)
        schema:    Schema name (defaults to `database` for MySQL,
                   'public' for PostgreSQL, 'dbo' for MSSQL)

    Returns:
        List of TableMeta objects sorted by table_name.
    """
    dt = db_type.lower()
    schema = schema or _default_schema(dt, database)
    conn = _connect(dt, host, port, database, username, password)
    try:
        cursor = conn.cursor()
        if dt == "mysql":
            cursor.execute(
                "SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES "
                "WHERE TABLE_SCHEMA = %s AND TABLE_TYPE = 'BASE TABLE' "
                "ORDER BY TABLE_NAME",
                (schema,),
            )
        elif dt == "postgres":
            cursor.execute(
                "SELECT table_name FROM information_schema.tables "
                "WHERE table_schema = %s AND table_type = 'BASE TABLE' "
                "ORDER BY table_name",
                (schema,),
            )
        elif dt == "mssql":
            cursor.execute(
                "SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES "
                "WHERE TABLE_SCHEMA = %s AND TABLE_TYPE = 'BASE TABLE' "
                "ORDER BY TABLE_NAME",
                (schema,),
            )
        rows = cursor.fetchall()
        tables = [TableMeta(table_name=row[0]) for row in rows]

        # Populate row_count and estimated_source_bytes from DB stats.
        size_map = _fetch_table_sizes(conn, dt, schema)
        for t in tables:
            stats = size_map.get(t.table_name, {})
            t.row_count = stats.get("row_count")
            t.estimated_source_bytes = stats.get("total_bytes")

        return tables
    finally:
        conn.close()


def discover_columns(
    db_type: str,
    host: str,
    port: int,
    database: str,
    username: str,
    password: str,
    table_name: str,
    schema: str | None = None,
) -> list[ColumnMeta]:
    """
    Discover column metadata for a single source table.

    Queries INFORMATION_SCHEMA.COLUMNS and maps source types to BQ types
    using the same mapping as the batch_type_map seed data.

    Returns:
        List of ColumnMeta objects ordered by ORDINAL_POSITION.
        is_primary_key is populated for MySQL (COLUMN_KEY = 'PRI') and
        PostgreSQL / MSSQL (via constraint queries).
    """
    dt = db_type.lower()
    schema = schema or _default_schema(dt, database)
    conn = _connect(dt, host, port, database, username, password)
    try:
        pk_set = _fetch_primary_keys(conn, dt, schema, table_name)
        raw_cols = _fetch_columns(conn, dt, schema, table_name)

        results: list[ColumnMeta] = []
        for order, col_name, data_type, is_nullable, char_len in raw_cols:
            bq_type, cast_expr = _map_type(dt, data_type)
            # For MSSQL cast expressions use {col} placeholder; replace with %s for consistency
            if cast_expr and "{col}" in cast_expr:
                cast_expr = cast_expr.replace("{col}", "%s")
            results.append(
                ColumnMeta(
                    column_name=col_name,
                    source_data_type=data_type,
                    target_data_type=bq_type,
                    is_nullable=is_nullable,
                    is_primary_key=col_name.upper() in pk_set,
                    column_order=order,
                    source_cast_expr=cast_expr,
                    char_max_length=char_len,
                )
            )
        return results
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Internal helpers
# ---------------------------------------------------------------------------

def _default_schema(db_type: str, database: str) -> str:
    if db_type == "mysql":
        return database
    if db_type == "postgres":
        return "public"
    if db_type == "mssql":
        return "dbo"
    return database


def _fetch_columns(
    conn: Any, db_type: str, schema: str, table_name: str
) -> list[tuple[int, str, str, bool, int | None]]:
    """
    Returns list of (ordinal_position, column_name, data_type, is_nullable, char_max_length).
    """
    cursor = conn.cursor()
    if db_type in ("mysql", "mssql"):
        cursor.execute(
            "SELECT ORDINAL_POSITION, COLUMN_NAME, DATA_TYPE, "
            "       IS_NULLABLE, CHARACTER_MAXIMUM_LENGTH "
            "FROM INFORMATION_SCHEMA.COLUMNS "
            "WHERE TABLE_SCHEMA = %s AND TABLE_NAME = %s "
            "ORDER BY ORDINAL_POSITION",
            (schema, table_name),
        )
    else:  # postgres
        cursor.execute(
            "SELECT ordinal_position, column_name, data_type, "
            "       is_nullable, character_maximum_length "
            "FROM information_schema.columns "
            "WHERE table_schema = %s AND table_name = %s "
            "ORDER BY ordinal_position",
            (schema, table_name),
        )
    rows = cursor.fetchall()
    return [
        (int(r[0]), r[1], r[2], r[3].upper() == "YES", r[4])
        for r in rows
    ]


def _fetch_primary_keys(conn: Any, db_type: str, schema: str, table_name: str) -> set[str]:
    """Return a set of upper-cased primary-key column names."""
    cursor = conn.cursor()
    if db_type == "mysql":
        cursor.execute(
            "SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS "
            "WHERE TABLE_SCHEMA = %s AND TABLE_NAME = %s AND COLUMN_KEY = 'PRI'",
            (schema, table_name),
        )
    elif db_type == "postgres":
        cursor.execute(
            """
            SELECT kcu.column_name
            FROM information_schema.table_constraints tc
            JOIN information_schema.key_column_usage kcu
              ON tc.constraint_name = kcu.constraint_name
             AND tc.table_schema    = kcu.table_schema
            WHERE tc.constraint_type = 'PRIMARY KEY'
              AND tc.table_schema = %s
              AND tc.table_name   = %s
            """,
            (schema, table_name),
        )
    elif db_type == "mssql":
        cursor.execute(
            """
            SELECT kcu.COLUMN_NAME
            FROM INFORMATION_SCHEMA.TABLE_CONSTRAINTS tc
            JOIN INFORMATION_SCHEMA.KEY_COLUMN_USAGE kcu
              ON tc.CONSTRAINT_NAME = kcu.CONSTRAINT_NAME
             AND tc.TABLE_SCHEMA    = kcu.TABLE_SCHEMA
            WHERE tc.CONSTRAINT_TYPE = 'PRIMARY KEY'
              AND tc.TABLE_SCHEMA = %s
              AND tc.TABLE_NAME   = %s
            """,
            (schema, table_name),
        )
    else:
        return set()
    return {row[0].upper() for row in cursor.fetchall()}


def _fetch_table_sizes(
    conn: Any, db_type: str, schema: str
) -> dict[str, dict[str, int | None]]:
    """
    Return a dict of table_name → {"row_count": int|None, "total_bytes": int|None}
    for all tables in the schema.  Best-effort: returns {} on any error.
    """
    cursor = conn.cursor()
    result: dict[str, dict[str, int | None]] = {}
    try:
        if db_type == "postgres":
            cursor.execute(
                """
                SELECT
                    c.relname                       AS table_name,
                    s.n_live_tup                    AS row_count,
                    pg_total_relation_size(c.oid)   AS total_bytes
                FROM pg_stat_user_tables s
                JOIN pg_class c ON c.relname = s.relname
                JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = %s
                """,
                (schema,),
            )
            for row in cursor.fetchall():
                result[row[0]] = {"row_count": row[1], "total_bytes": row[2]}

        elif db_type == "mysql":
            cursor.execute(
                """
                SELECT table_name,
                       table_rows                    AS row_count,
                       data_length + index_length    AS total_bytes
                FROM information_schema.tables
                WHERE table_schema = %s AND table_type = 'BASE TABLE'
                """,
                (schema,),
            )
            for row in cursor.fetchall():
                result[row[0]] = {
                    "row_count": int(row[1]) if row[1] is not None else None,
                    "total_bytes": int(row[2]) if row[2] is not None else None,
                }

        elif db_type == "mssql":
            cursor.execute(
                """
                SELECT
                    t.name                          AS table_name,
                    SUM(p.rows)                     AS row_count,
                    SUM(a.total_pages) * 8192       AS total_bytes
                FROM sys.tables t
                JOIN sys.indexes i
                  ON i.object_id = t.object_id AND i.index_id IN (0, 1)
                JOIN sys.partitions p
                  ON p.object_id = t.object_id AND p.index_id = i.index_id
                JOIN sys.allocation_units a
                  ON a.container_id = p.partition_id
                WHERE SCHEMA_NAME(t.schema_id) = %s
                GROUP BY t.name
                """,
                (schema,),
            )
            for row in cursor.fetchall():
                result[row[0]] = {
                    "row_count": int(row[1]) if row[1] is not None else None,
                    "total_bytes": int(row[2]) if row[2] is not None else None,
                }
    except Exception:
        pass  # Non-fatal — discovery still works without size stats
    return result


# ---------------------------------------------------------------------------
# FK discovery (for ERD export)
# ---------------------------------------------------------------------------

@dataclass
class FKRelationship:
    source_table: str
    source_column: str
    target_table: str
    target_column: str


def discover_fks(
    db_type: str,
    host: str,
    port: int,
    database: str,
    username: str,
    password: str,
    schema: str | None = None,
) -> list[FKRelationship]:
    """
    Discover foreign-key relationships in the source schema.

    Returns a list of FKRelationship objects (one per FK column pair).
    Returns [] on any error — ERD still renders without FK edges.
    """
    dt = db_type.lower()
    schema = schema or _default_schema(dt, database)
    conn = _connect(dt, host, port, database, username, password)
    try:
        return _fetch_fks(conn, dt, schema)
    except Exception:
        return []
    finally:
        conn.close()


def _fetch_fks(conn: Any, db_type: str, schema: str) -> list[FKRelationship]:
    cursor = conn.cursor()
    rows: list[tuple[str, str, str, str]] = []

    if db_type == "postgres":
        cursor.execute(
            """
            SELECT
                kcu.table_name      AS source_table,
                kcu.column_name     AS source_column,
                ccu.table_name      AS target_table,
                ccu.column_name     AS target_column
            FROM information_schema.table_constraints AS tc
            JOIN information_schema.key_column_usage AS kcu
              ON tc.constraint_name = kcu.constraint_name
             AND tc.table_schema    = kcu.table_schema
            JOIN information_schema.constraint_column_usage AS ccu
              ON ccu.constraint_name = tc.constraint_name
             AND ccu.table_schema   = tc.table_schema
            WHERE tc.constraint_type = 'FOREIGN KEY'
              AND tc.table_schema = %s
            ORDER BY kcu.table_name, kcu.column_name
            """,
            (schema,),
        )
        rows = cursor.fetchall()

    elif db_type == "mysql":
        cursor.execute(
            """
            SELECT
                kcu.TABLE_NAME          AS source_table,
                kcu.COLUMN_NAME         AS source_column,
                kcu.REFERENCED_TABLE_NAME  AS target_table,
                kcu.REFERENCED_COLUMN_NAME AS target_column
            FROM information_schema.KEY_COLUMN_USAGE kcu
            JOIN information_schema.TABLE_CONSTRAINTS tc
              ON tc.CONSTRAINT_NAME = kcu.CONSTRAINT_NAME
             AND tc.TABLE_SCHEMA    = kcu.TABLE_SCHEMA
            WHERE tc.CONSTRAINT_TYPE = 'FOREIGN KEY'
              AND kcu.TABLE_SCHEMA = %s
              AND kcu.REFERENCED_TABLE_NAME IS NOT NULL
            ORDER BY kcu.TABLE_NAME, kcu.COLUMN_NAME
            """,
            (schema,),
        )
        rows = cursor.fetchall()

    elif db_type == "mssql":
        cursor.execute(
            """
            SELECT
                tp.name     AS source_table,
                cp.name     AS source_column,
                tr.name     AS target_table,
                cr.name     AS target_column
            FROM sys.foreign_key_columns fkc
            JOIN sys.tables  tp ON tp.object_id = fkc.parent_object_id
            JOIN sys.columns cp ON cp.object_id = fkc.parent_object_id
                                AND cp.column_id = fkc.parent_column_id
            JOIN sys.tables  tr ON tr.object_id = fkc.referenced_object_id
            JOIN sys.columns cr ON cr.object_id = fkc.referenced_object_id
                                AND cr.column_id = fkc.referenced_column_id
            WHERE SCHEMA_NAME(tp.schema_id) = %s
            ORDER BY tp.name, cp.name
            """,
            (schema,),
        )
        rows = cursor.fetchall()

    return [
        FKRelationship(
            source_table=r[0],
            source_column=r[1],
            target_table=r[2],
            target_column=r[3],
        )
        for r in rows
        if all(r)
    ]
