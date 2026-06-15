#!/usr/bin/env python3
"""
Generate large deterministic RDS source SQL for batch pipeline testing.

Outputs:
  - batch/tests/source_data/rds_postgres_source_day1_large.sql
  - batch/tests/source_data/rds_postgres_source_day2_large.sql

Day 1 creates a baseline state for all full-load and incremental tables.
Day 2 appends or upserts only the incremental tables to simulate a later load.
"""

from __future__ import annotations

import argparse
import random
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from pathlib import Path


CHUNK_SIZE = 1000


COUNTS = {
    "customers": 20000,
    "products": 120000,
    "inventory": 18000,
    "reference_data": 500,
    "config_settings": 300,
    "orders_day1": 80000,
    "orders_day2_new": 15000,
    "orders_day2_updates": 8000,
    "audit_events_day1": 100000,
    "audit_events_day2_new": 40000,
    "user_sessions_day1": 50000,
    "user_sessions_day2_new": 12000,
    "user_sessions_day2_updates": 9000,
    "transactions_day1": 85000,
    "transactions_day2_new": 18000,
    "transactions_day2_updates": 10000,
    "employee_history_day1": 25000,
    "employee_history_day2_new": 3000,
    "employee_history_day2_updates": 7000,
    "contract_history_day1": 25000,
    "contract_history_day2_new": 3000,
    "contract_history_day2_updates": 7000,
}


COUNTRIES = [
    "US", "CA", "UK", "AU", "DE", "FR", "IN", "SG", "JP", "BR",
    "ZA", "NG", "AE", "ES", "IT",
]
PRODUCT_CATEGORIES = [
    "Electronics", "Accessories", "Furniture", "Audio", "Storage", "Networking",
]
ORDER_STATUSES_DAY1 = ["PENDING", "SHIPPED", "DELIVERED", "CANCELLED"]
ORDER_STATUSES_DAY2 = ["SHIPPED", "DELIVERED"]
AUDIT_ACTIONS = [
    ("LOGIN", "session"),
    ("LOGOUT", "session"),
    ("VIEW_PRODUCT", "product"),
    ("ADD_TO_CART", "order"),
    ("PLACE_ORDER", "order"),
    ("UPDATE_PROFILE", "customer"),
    ("CANCEL_ORDER", "order"),
    ("DOWNLOAD_INVOICE", "order"),
]
DEPARTMENTS = ["Engineering", "Data", "Sales", "HR", "Finance", "Support", "Security"]
JOB_TITLES = {
    "Engineering": ["Software Engineer I", "Software Engineer II", "Senior Engineer", "Staff Engineer"],
    "Data": ["Data Analyst", "Senior Data Analyst", "Analytics Engineer", "Data Engineer"],
    "Sales": ["Account Executive", "Senior Account Executive", "Regional Manager"],
    "HR": ["HR Associate", "HR Business Partner", "HR Manager"],
    "Finance": ["Financial Analyst", "Senior Financial Analyst", "Finance Manager"],
    "Support": ["Support Associate", "Support Engineer", "Support Manager"],
    "Security": ["Security Analyst", "Senior Security Analyst", "Security Engineer"],
}
CONTRACT_TYPES = ["CONTRACT", "PERMANENT"]

FIRST_NAMES = [
    "Aarav", "Aisha", "Alice", "Amelia", "Arjun", "Ava", "Benjamin", "Carlos",
    "Charlotte", "Chloe", "David", "Ethan", "Eva", "Fatima", "Grace", "Hannah",
    "Isabella", "James", "John", "Liam", "Luis", "Mia", "Nina", "Noah", "Olivia",
    "Priya", "Rohan", "Sarah", "Sophia", "Tom", "William", "Zara",
]
LAST_NAMES = [
    "Blake", "Bradley", "Chen", "Connor", "Davis", "Dupont", "Fernandez", "Garcia",
    "Gupta", "Johnson", "Kim", "Martin", "Miller", "Nguyen", "Obi", "Patel",
    "Rossi", "Sharma", "Singh", "Smith", "Taylor", "Thomas", "Wilson", "Wong",
]


@dataclass(frozen=True)
class GeneratedRow:
    values: tuple[object, ...]


def sql_quote(value: object) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, (int, float)):
        return str(value)
    text = str(value).replace("'", "''")
    return f"'{text}'"


def format_rows(rows: list[GeneratedRow]) -> list[str]:
    return ["(" + ", ".join(sql_quote(v) for v in row.values) + ")" for row in rows]


def write_insert_blocks(
    lines: list[str],
    table_name: str,
    columns: tuple[str, ...],
    rows: list[GeneratedRow],
    *,
    on_conflict: str | None = None,
    chunk_size: int = CHUNK_SIZE,
) -> None:
    for start in range(0, len(rows), chunk_size):
        chunk = rows[start:start + chunk_size]
        lines.append(f"INSERT INTO {table_name} ({', '.join(columns)}) VALUES")
        row_sql = format_rows(chunk)
        lines.extend(f"    {value}{',' if index < len(row_sql) - 1 else ''}" for index, value in enumerate(row_sql))
        if on_conflict:
            lines.append(on_conflict)
        lines.append(";")
        lines.append("")


def dt(day: date, hour: int, minute: int, second: int = 0) -> datetime:
    return datetime.combine(day, time(hour=hour, minute=minute, second=second))


def fmt_dt(value: datetime) -> str:
    return value.strftime("%Y-%m-%d %H:%M:%S")


def fmt_date(value: date) -> str:
    return value.strftime("%Y-%m-%d")


def person_name(index: int) -> str:
    first = FIRST_NAMES[index % len(FIRST_NAMES)]
    last = LAST_NAMES[(index * 3) % len(LAST_NAMES)]
    return f"{first} {last}"


def email_from_name(name: str, index: int) -> str:
    slug = name.lower().replace(" ", ".")
    return f"{slug}.{index}@example.com"


def make_customers(day1: date) -> list[GeneratedRow]:
    rows: list[GeneratedRow] = []
    start = day1 - timedelta(days=700)
    for i in range(1, COUNTS["customers"] + 1):
        created = start + timedelta(days=i % 540, minutes=(i * 13) % 1440)
        name = person_name(i)
        rows.append(
            GeneratedRow(
                (
                    i,
                    name,
                    email_from_name(name, i),
                    COUNTRIES[i % len(COUNTRIES)],
                    fmt_dt(created),
                )
            )
        )
    return rows


def make_products(day1: date) -> list[GeneratedRow]:
    rows: list[GeneratedRow] = []
    start = day1 - timedelta(days=900)
    for i in range(1, COUNTS["products"] + 1):
        created = start + timedelta(days=i % 720, minutes=(i * 7) % 1440)
        category = PRODUCT_CATEGORIES[i % len(PRODUCT_CATEGORIES)]
        price = round(12.5 + (i % 500) * 2.35, 2)
        rows.append(
            GeneratedRow(
                (
                    100000 + i,
                    f"{category} Item {i:06d}",
                    price,
                    category,
                    fmt_dt(created),
                )
            )
        )
    return rows


def make_inventory(day1: date) -> list[GeneratedRow]:
    rows: list[GeneratedRow] = []
    for i in range(1, COUNTS["inventory"] + 1):
        updated = dt(day1 - timedelta(days=(i % 12) + 2), 6 + (i % 10), i % 60)
        rows.append(
            GeneratedRow(
                (
                    f"SKU-{i:06d}",
                    (i % 8) + 1,
                    25 + ((i * 11) % 9000),
                    fmt_dt(updated),
                )
            )
        )
    return rows


def make_reference_data() -> list[GeneratedRow]:
    rows: list[GeneratedRow] = []
    categories = ["order_status", "region", "currency", "feature_flag", "channel"]
    for i in range(1, COUNTS["reference_data"] + 1):
        category = categories[i % len(categories)]
        rows.append(
            GeneratedRow(
                (
                    f"CODE_{i:04d}",
                    f"Reference description {i:04d} for {category}",
                    category,
                    i % 11 != 0,
                )
            )
        )
    return rows


def make_config_settings(day1: date) -> list[GeneratedRow]:
    rows: list[GeneratedRow] = []
    for i in range(1, COUNTS["config_settings"] + 1):
        updated = dt(day1 - timedelta(days=i % 45), (i % 20), (i * 3) % 60)
        rows.append(
            GeneratedRow(
                (
                    f"SETTING_{i:04d}",
                    f"value_{i:04d}",
                    f"Generated config setting {i:04d}",
                    fmt_dt(updated),
                )
            )
        )
    return rows


def make_orders_day1(day1: date) -> list[GeneratedRow]:
    rows: list[GeneratedRow] = []
    start = day1 - timedelta(days=18)
    for i in range(1, COUNTS["orders_day1"] + 1):
        order_day = start + timedelta(days=i % 16)
        updated = dt(order_day, 8 + (i % 10), (i * 5) % 60)
        rows.append(
            GeneratedRow(
                (
                    200000 + i,
                    ((i - 1) % COUNTS["customers"]) + 1,
                    ORDER_STATUSES_DAY1[i % len(ORDER_STATUSES_DAY1)],
                    round(20 + ((i * 17) % 25000) / 10, 2),
                    fmt_date(order_day),
                    fmt_dt(updated),
                )
            )
        )
    return rows


def make_orders_day2(day2: date) -> tuple[list[GeneratedRow], list[GeneratedRow]]:
    new_rows: list[GeneratedRow] = []
    update_rows: list[GeneratedRow] = []
    for i in range(1, COUNTS["orders_day2_new"] + 1):
        order_id = 200000 + COUNTS["orders_day1"] + i
        order_day = day2 - timedelta(days=i % 2)
        updated = dt(day2, 9 + (i % 8), (i * 7) % 60)
        new_rows.append(
            GeneratedRow(
                (
                    order_id,
                    ((order_id - 1) % COUNTS["customers"]) + 1,
                    ORDER_STATUSES_DAY2[i % len(ORDER_STATUSES_DAY2)],
                    round(30 + ((i * 21) % 32000) / 10, 2),
                    fmt_date(order_day),
                    fmt_dt(updated),
                )
            )
        )
    for i in range(1, COUNTS["orders_day2_updates"] + 1):
        order_id = 200000 + i * 3
        order_day = day2 - timedelta(days=(i % 6) + 1)
        updated = dt(day2, 14 + (i % 5), (i * 9) % 60)
        update_rows.append(
            GeneratedRow(
                (
                    order_id,
                    ((order_id - 200000 - 1) % COUNTS["customers"]) + 1,
                    "DELIVERED",
                    round(45 + ((i * 27) % 28000) / 10, 2),
                    fmt_date(order_day),
                    fmt_dt(updated),
                )
            )
        )
    return new_rows, update_rows


def make_audit_events_day1(day1: date) -> list[GeneratedRow]:
    rows: list[GeneratedRow] = []
    for i in range(1, COUNTS["audit_events_day1"] + 1):
        action, entity = AUDIT_ACTIONS[i % len(AUDIT_ACTIONS)]
        event_time = dt(day1, i % 24, (i * 3) % 60, i % 60)
        rows.append(GeneratedRow((300000 + i, (i % 25000) + 1, action, entity, fmt_dt(event_time))))
    return rows


def make_audit_events_day2(day2: date) -> list[GeneratedRow]:
    rows: list[GeneratedRow] = []
    for i in range(1, COUNTS["audit_events_day2_new"] + 1):
        action, entity = AUDIT_ACTIONS[(i + 2) % len(AUDIT_ACTIONS)]
        event_time = dt(day2, i % 24, (i * 5) % 60, i % 60)
        rows.append(GeneratedRow((400000 + i, (i % 25000) + 1, action, entity, fmt_dt(event_time))))
    return rows


def make_user_sessions_day1(day1: date) -> list[GeneratedRow]:
    rows: list[GeneratedRow] = []
    for i in range(1, COUNTS["user_sessions_day1"] + 1):
        last_active = dt(day1, i % 24, (i * 11) % 60, i % 60)
        rows.append(
            GeneratedRow(
                (
                    f"sess-{i:08d}",
                    (i % 25000) + 1,
                    f"10.{(i // 255) % 255}.{i % 255}.{(i * 7) % 255}",
                    fmt_dt(last_active),
                )
            )
        )
    return rows


def make_user_sessions_day2(day2: date) -> tuple[list[GeneratedRow], list[GeneratedRow]]:
    new_rows: list[GeneratedRow] = []
    update_rows: list[GeneratedRow] = []
    for i in range(1, COUNTS["user_sessions_day2_new"] + 1):
        last_active = dt(day2, i % 24, (i * 13) % 60, i % 60)
        row_id = COUNTS["user_sessions_day1"] + i
        new_rows.append(
            GeneratedRow(
                (
                    f"sess-{row_id:08d}",
                    (row_id % 25000) + 1,
                    f"10.{(row_id // 255) % 255}.{row_id % 255}.{(row_id * 7) % 255}",
                    fmt_dt(last_active),
                )
            )
        )
    for i in range(1, COUNTS["user_sessions_day2_updates"] + 1):
        last_active = dt(day2, 12 + (i % 12), (i * 17) % 60, i % 60)
        row_id = i * 4
        update_rows.append(
            GeneratedRow(
                (
                    f"sess-{row_id:08d}",
                    (row_id % 25000) + 1,
                    f"10.{(row_id // 255) % 255}.{row_id % 255}.{(row_id * 7) % 255}",
                    fmt_dt(last_active),
                )
            )
        )
    return new_rows, update_rows


def make_transactions_day1(day1: date) -> list[GeneratedRow]:
    rows: list[GeneratedRow] = []
    statuses = ["PENDING", "SETTLED", "REFUNDED"]
    for i in range(1, COUNTS["transactions_day1"] + 1):
        txn_day = day1 - timedelta(days=(i % 12) + 1)
        updated = dt(txn_day, 7 + (i % 10), (i * 7) % 60)
        rows.append(
            GeneratedRow(
                (
                    500000 + i,
                    200000 + ((i - 1) % COUNTS["orders_day1"]) + 1,
                    round(25 + ((i * 29) % 35000) / 10, 2),
                    statuses[i % len(statuses)],
                    fmt_date(txn_day),
                    fmt_dt(updated),
                )
            )
        )
    return rows


def make_transactions_day2(day2: date) -> tuple[list[GeneratedRow], list[GeneratedRow]]:
    new_rows: list[GeneratedRow] = []
    update_rows: list[GeneratedRow] = []
    for i in range(1, COUNTS["transactions_day2_new"] + 1):
        txn_day = day2 - timedelta(days=i % 2)
        updated = dt(day2, 9 + (i % 8), (i * 5) % 60)
        order_id = 200000 + COUNTS["orders_day1"] + min(i, COUNTS["orders_day2_new"])
        new_rows.append(
            GeneratedRow(
                (
                    500000 + COUNTS["transactions_day1"] + i,
                    order_id,
                    round(30 + ((i * 19) % 31000) / 10, 2),
                    "PENDING",
                    fmt_date(txn_day),
                    fmt_dt(updated),
                )
            )
        )
    for i in range(1, COUNTS["transactions_day2_updates"] + 1):
        txn_id = 500000 + i * 5
        order_id = 200000 + ((i * 5 - 1) % COUNTS["orders_day1"]) + 1
        txn_day = day2 - timedelta(days=(i % 7) + 1)
        updated = dt(day2, 15 + (i % 4), (i * 3) % 60)
        update_rows.append(
            GeneratedRow(
                (
                    txn_id,
                    order_id,
                    round(35 + ((i * 31) % 33000) / 10, 2),
                    "SETTLED",
                    fmt_date(txn_day),
                    fmt_dt(updated),
                )
            )
        )
    return new_rows, update_rows


def make_employee_history_day1(day1: date) -> list[GeneratedRow]:
    rows: list[GeneratedRow] = []
    for i in range(1, COUNTS["employee_history_day1"] + 1):
        employee_id = 700000 + i
        department = DEPARTMENTS[i % len(DEPARTMENTS)]
        updated = dt(day1 - timedelta(days=320 - (i % 240)), 9, i % 60)
        rows.append(
            GeneratedRow(
                (
                    employee_id,
                    person_name(employee_id),
                    department,
                    JOB_TITLES[department][i % len(JOB_TITLES[department])],
                    fmt_dt(updated),
                )
            )
        )
    return rows


def make_employee_history_day2(day2: date) -> tuple[list[GeneratedRow], list[GeneratedRow]]:
    new_rows: list[GeneratedRow] = []
    update_rows: list[GeneratedRow] = []
    for i in range(1, COUNTS["employee_history_day2_new"] + 1):
        employee_id = 700000 + COUNTS["employee_history_day1"] + i
        department = DEPARTMENTS[(i + 2) % len(DEPARTMENTS)]
        new_rows.append(
            GeneratedRow(
                (
                    employee_id,
                    person_name(employee_id),
                    department,
                    JOB_TITLES[department][0],
                    fmt_dt(dt(day2, 9 + (i % 7), (i * 2) % 60)),
                )
            )
        )
    for i in range(1, COUNTS["employee_history_day2_updates"] + 1):
        employee_id = 700000 + i * 3
        department = DEPARTMENTS[(i + 1) % len(DEPARTMENTS)]
        update_rows.append(
            GeneratedRow(
                (
                    employee_id,
                    person_name(employee_id),
                    department,
                    JOB_TITLES[department][-1],
                    fmt_dt(dt(day2, 11 + (i % 6), (i * 4) % 60)),
                )
            )
        )
    return new_rows, update_rows


def make_contract_history_day1(day1: date) -> list[GeneratedRow]:
    rows: list[GeneratedRow] = []
    for i in range(1, COUNTS["contract_history_day1"] + 1):
        contract_id = 900000 + i
        employee_id = 700000 + i
        start_day = day1 - timedelta(days=400 - (i % 300))
        modified = dt(start_day, 10, (i * 3) % 60)
        rows.append(
            GeneratedRow(
                (
                    contract_id,
                    employee_id,
                    CONTRACT_TYPES[i % len(CONTRACT_TYPES)],
                    fmt_date(start_day),
                    fmt_dt(modified),
                )
            )
        )
    return rows


def make_contract_history_day2(day2: date) -> tuple[list[GeneratedRow], list[GeneratedRow]]:
    new_rows: list[GeneratedRow] = []
    update_rows: list[GeneratedRow] = []
    for i in range(1, COUNTS["contract_history_day2_new"] + 1):
        contract_id = 900000 + COUNTS["contract_history_day1"] + i
        employee_id = 700000 + COUNTS["employee_history_day1"] + i
        start_day = day2 - timedelta(days=i % 3)
        new_rows.append(
            GeneratedRow(
                (
                    contract_id,
                    employee_id,
                    CONTRACT_TYPES[(i + 1) % len(CONTRACT_TYPES)],
                    fmt_date(start_day),
                    fmt_dt(dt(day2, 10 + (i % 7), (i * 6) % 60)),
                )
            )
        )
    for i in range(1, COUNTS["contract_history_day2_updates"] + 1):
        contract_id = 900000 + i * 3
        employee_id = 700000 + i * 3
        start_day = day2 - timedelta(days=(i % 12) + 4)
        update_rows.append(
            GeneratedRow(
                (
                    contract_id,
                    employee_id,
                    "PERMANENT",
                    fmt_date(start_day),
                    fmt_dt(dt(day2, 13 + (i % 5), (i * 5) % 60)),
                )
            )
        )
    return new_rows, update_rows


def header(title: str, day: date | None = None) -> list[str]:
    lines = [
        "-- =============================================================================",
        f"-- {title}",
    ]
    if day:
        lines.append(f"-- Load date: {day.isoformat()}")
    lines.extend(
        [
            "-- Auto-generated by scripts/generate_rds_batch_source_data.py",
            "-- =============================================================================",
            "",
        ]
    )
    return lines


def generate_day1_sql(day1: date) -> str:
    lines = header("RDS PostgreSQL Day 1 baseline load", day1)
    lines.extend(
        [
            "\\set ON_ERROR_STOP on",
            "",
            "CREATE SCHEMA IF NOT EXISTS app_db;",
            "CREATE SCHEMA IF NOT EXISTS dbo;",
            "",
            "-- Apply the DDL once before seeding if tables do not exist.",
            "",
            "TRUNCATE app_db.customers, public.products, dbo.inventory, public.reference_data,",
            "         dbo.config_settings, app_db.orders, public.audit_events,",
            "         app_db.user_sessions, app_db.transactions, public.employee_history,",
            "         dbo.contract_history;",
            "",
        ]
    )

    write_insert_blocks(lines, "app_db.customers", ("customer_id", "name", "email", "country", "created_at"), make_customers(day1))
    write_insert_blocks(lines, "public.products", ("product_id", "name", "price", "category", "created_at"), make_products(day1))
    write_insert_blocks(lines, "dbo.inventory", ("sku", "warehouse_id", "qty_on_hand", "updated_at"), make_inventory(day1))
    write_insert_blocks(lines, "public.reference_data", ("code", "description", "category", "active"), make_reference_data())
    write_insert_blocks(lines, "dbo.config_settings", ("setting_key", "setting_value", "description", "updated_at"), make_config_settings(day1))
    write_insert_blocks(lines, "app_db.orders", ("order_id", "customer_id", "status", "total_amount", "order_date", "updated_at"), make_orders_day1(day1))
    write_insert_blocks(lines, "public.audit_events", ("event_id", "user_id", "action", "entity_type", "event_time"), make_audit_events_day1(day1))
    write_insert_blocks(lines, "app_db.user_sessions", ("session_id", "user_id", "ip_address", "last_active_at"), make_user_sessions_day1(day1))
    write_insert_blocks(lines, "app_db.transactions", ("txn_id", "order_id", "amount", "status", "txn_date", "updated_at"), make_transactions_day1(day1))
    write_insert_blocks(lines, "public.employee_history", ("employee_id", "full_name", "department", "job_title", "updated_at"), make_employee_history_day1(day1))
    write_insert_blocks(lines, "dbo.contract_history", ("contract_id", "employee_id", "contract_type", "start_date", "modified_date"), make_contract_history_day1(day1))

    lines.extend(
        [
            "-- Verification",
            "SELECT 'app_db.customers' AS table_name, COUNT(*) AS row_count FROM app_db.customers",
            "UNION ALL SELECT 'public.products', COUNT(*) FROM public.products",
            "UNION ALL SELECT 'dbo.inventory', COUNT(*) FROM dbo.inventory",
            "UNION ALL SELECT 'public.reference_data', COUNT(*) FROM public.reference_data",
            "UNION ALL SELECT 'dbo.config_settings', COUNT(*) FROM dbo.config_settings",
            "UNION ALL SELECT 'app_db.orders', COUNT(*) FROM app_db.orders",
            "UNION ALL SELECT 'public.audit_events', COUNT(*) FROM public.audit_events",
            "UNION ALL SELECT 'app_db.user_sessions', COUNT(*) FROM app_db.user_sessions",
            "UNION ALL SELECT 'app_db.transactions', COUNT(*) FROM app_db.transactions",
            "UNION ALL SELECT 'public.employee_history', COUNT(*) FROM public.employee_history",
            "UNION ALL SELECT 'dbo.contract_history', COUNT(*) FROM dbo.contract_history;",
            "",
        ]
    )
    return "\n".join(lines)


def generate_day2_sql(day2: date) -> str:
    lines = header("RDS PostgreSQL Day 2 incremental load", day2)
    lines.extend(["\\set ON_ERROR_STOP on", ""])

    orders_new, orders_updates = make_orders_day2(day2)
    sessions_new, sessions_updates = make_user_sessions_day2(day2)
    txn_new, txn_updates = make_transactions_day2(day2)
    employees_new, employees_updates = make_employee_history_day2(day2)
    contracts_new, contracts_updates = make_contract_history_day2(day2)

    write_insert_blocks(
        lines,
        "app_db.orders",
        ("order_id", "customer_id", "status", "total_amount", "order_date", "updated_at"),
        orders_new + orders_updates,
        on_conflict=(
            "ON CONFLICT (order_id) DO UPDATE SET "
            "customer_id = EXCLUDED.customer_id, status = EXCLUDED.status, "
            "total_amount = EXCLUDED.total_amount, order_date = EXCLUDED.order_date, "
            "updated_at = EXCLUDED.updated_at"
        ),
    )
    write_insert_blocks(
        lines,
        "public.audit_events",
        ("event_id", "user_id", "action", "entity_type", "event_time"),
        make_audit_events_day2(day2),
        on_conflict="ON CONFLICT (event_id) DO NOTHING",
    )
    write_insert_blocks(
        lines,
        "app_db.user_sessions",
        ("session_id", "user_id", "ip_address", "last_active_at"),
        sessions_new + sessions_updates,
        on_conflict=(
            "ON CONFLICT (session_id) DO UPDATE SET "
            "user_id = EXCLUDED.user_id, ip_address = EXCLUDED.ip_address, "
            "last_active_at = EXCLUDED.last_active_at"
        ),
    )
    write_insert_blocks(
        lines,
        "app_db.transactions",
        ("txn_id", "order_id", "amount", "status", "txn_date", "updated_at"),
        txn_new + txn_updates,
        on_conflict=(
            "ON CONFLICT (txn_id) DO UPDATE SET "
            "order_id = EXCLUDED.order_id, amount = EXCLUDED.amount, "
            "status = EXCLUDED.status, txn_date = EXCLUDED.txn_date, "
            "updated_at = EXCLUDED.updated_at"
        ),
    )
    write_insert_blocks(
        lines,
        "public.employee_history",
        ("employee_id", "full_name", "department", "job_title", "updated_at"),
        employees_new + employees_updates,
        on_conflict=(
            "ON CONFLICT (employee_id) DO UPDATE SET "
            "full_name = EXCLUDED.full_name, department = EXCLUDED.department, "
            "job_title = EXCLUDED.job_title, updated_at = EXCLUDED.updated_at"
        ),
    )
    write_insert_blocks(
        lines,
        "dbo.contract_history",
        ("contract_id", "employee_id", "contract_type", "start_date", "modified_date"),
        contracts_new + contracts_updates,
        on_conflict=(
            "ON CONFLICT (contract_id) DO UPDATE SET "
            "employee_id = EXCLUDED.employee_id, contract_type = EXCLUDED.contract_type, "
            "start_date = EXCLUDED.start_date, modified_date = EXCLUDED.modified_date"
        ),
    )

    lines.extend(
        [
            "-- Verification after day 2",
            "SELECT 'app_db.orders' AS table_name, COUNT(*) AS row_count FROM app_db.orders",
            "UNION ALL SELECT 'public.audit_events', COUNT(*) FROM public.audit_events",
            "UNION ALL SELECT 'app_db.user_sessions', COUNT(*) FROM app_db.user_sessions",
            "UNION ALL SELECT 'app_db.transactions', COUNT(*) FROM app_db.transactions",
            "UNION ALL SELECT 'public.employee_history', COUNT(*) FROM public.employee_history",
            "UNION ALL SELECT 'dbo.contract_history', COUNT(*) FROM dbo.contract_history;",
            "",
        ]
    )
    return "\n".join(lines)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--output-dir",
        default="batch/tests/source_data",
        help="Directory where the generated SQL files will be written.",
    )
    parser.add_argument(
        "--day1",
        default="2024-03-01",
        help="Baseline load date in YYYY-MM-DD format.",
    )
    parser.add_argument(
        "--day2",
        default="2024-03-02",
        help="Incremental load date in YYYY-MM-DD format.",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    day1 = date.fromisoformat(args.day1)
    day2 = date.fromisoformat(args.day2)
    if day2 <= day1:
        raise SystemExit("--day2 must be later than --day1")

    output_dir = Path(args.output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    day1_path = output_dir / "rds_postgres_source_day1_large.sql"
    day2_path = output_dir / "rds_postgres_source_day2_large.sql"

    random.seed(42)
    day1_path.write_text(generate_day1_sql(day1) + "\n", encoding="utf-8")
    day2_path.write_text(generate_day2_sql(day2) + "\n", encoding="utf-8")

    print(f"Wrote {day1_path}")
    print(f"Wrote {day2_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
