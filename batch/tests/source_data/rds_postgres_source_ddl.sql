-- =============================================================================
-- RDS PostgreSQL source DDL for batch pipeline test data
--
-- Purpose:
--   Creates the PostgreSQL schemas and source tables expected by the seeded
--   batch metadata in the control-plane DB.
--
-- Notes:
--   - app_db mirrors the MySQL source schema used in metadata
--   - public mirrors the PostgreSQL source schema
--   - dbo mirrors the MSSQL source schema used in metadata
--   - Full-load and incremental source tables contain only business columns
--   - SCD2 bookkeeping columns are added in BigQuery, not in the source RDS DB
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS app_db;
CREATE SCHEMA IF NOT EXISTS dbo;

CREATE TABLE IF NOT EXISTS app_db.customers (
    customer_id  BIGINT       PRIMARY KEY,
    name         VARCHAR(200) NOT NULL,
    email        VARCHAR(255),
    country      VARCHAR(100),
    created_at   TIMESTAMP    NOT NULL
);

CREATE TABLE IF NOT EXISTS public.products (
    product_id  BIGINT         PRIMARY KEY,
    name        VARCHAR(300)   NOT NULL,
    price       NUMERIC(10, 2) NOT NULL,
    category    VARCHAR(100),
    created_at  TIMESTAMP      NOT NULL
);

CREATE TABLE IF NOT EXISTS dbo.inventory (
    sku          VARCHAR(50) PRIMARY KEY,
    warehouse_id BIGINT      NOT NULL,
    qty_on_hand  BIGINT      NOT NULL,
    updated_at   TIMESTAMP   NOT NULL
);

CREATE TABLE IF NOT EXISTS public.reference_data (
    code        VARCHAR(50)  PRIMARY KEY,
    description VARCHAR(500),
    category    VARCHAR(100),
    active      BOOLEAN      NOT NULL
);

CREATE TABLE IF NOT EXISTS dbo.config_settings (
    setting_key   VARCHAR(100) PRIMARY KEY,
    setting_value VARCHAR(500),
    description   VARCHAR(500),
    updated_at    TIMESTAMP    NOT NULL
);

CREATE TABLE IF NOT EXISTS app_db.orders (
    order_id     BIGINT         PRIMARY KEY,
    customer_id  BIGINT         NOT NULL,
    status       VARCHAR(50)    NOT NULL,
    total_amount NUMERIC(10, 2) NOT NULL,
    order_date   DATE           NOT NULL,
    updated_at   TIMESTAMP      NOT NULL
);

CREATE TABLE IF NOT EXISTS public.audit_events (
    event_id    BIGINT       PRIMARY KEY,
    user_id     BIGINT       NOT NULL,
    action      VARCHAR(100) NOT NULL,
    entity_type VARCHAR(100),
    event_time  TIMESTAMP    NOT NULL
);

CREATE TABLE IF NOT EXISTS app_db.user_sessions (
    session_id     VARCHAR(64) PRIMARY KEY,
    user_id        BIGINT      NOT NULL,
    ip_address     VARCHAR(45),
    last_active_at TIMESTAMP   NOT NULL
);

CREATE TABLE IF NOT EXISTS app_db.transactions (
    txn_id     BIGINT         PRIMARY KEY,
    order_id   BIGINT         NOT NULL,
    amount     NUMERIC(10, 2) NOT NULL,
    status     VARCHAR(50)    NOT NULL,
    txn_date   DATE           NOT NULL,
    updated_at TIMESTAMP      NOT NULL
);

CREATE TABLE IF NOT EXISTS public.employee_history (
    employee_id BIGINT       PRIMARY KEY,
    full_name   VARCHAR(200) NOT NULL,
    department  VARCHAR(100),
    job_title   VARCHAR(100),
    updated_at  TIMESTAMP    NOT NULL
);

CREATE TABLE IF NOT EXISTS dbo.contract_history (
    contract_id   BIGINT      PRIMARY KEY,
    employee_id   BIGINT      NOT NULL,
    contract_type VARCHAR(50) NOT NULL,
    start_date    DATE        NOT NULL,
    modified_date TIMESTAMP   NOT NULL
);
