-- =============================================================================
-- Batch A — Source seed for AWS RDS PostgreSQL
--
-- PURPOSE
--   Establishes the "before" state in all source tables.
--   Run this first before triggering any incremental DAG run.
--
-- WHAT THIS INSERTS
--   • FULL_LOAD tables   → all rows (these have no A/B split; every full-load
--                          run reads the whole table regardless)
--   • INCREMENTAL tables → Batch A rows only
--                          These have older timestamps so the incremental
--                          watermark starts past them.  A DAG run with a
--                          watermark of '1970-01-01' will land these rows
--                          into BigQuery as the initial baseline.
--
-- NEXT STEP
--   Run rds_postgres_source_seed_batch_b.sql to add the new/changed rows,
--   then trigger the incremental DAGs again — those rows will be picked up
--   by the watermark and used to test SCD1 merges and SCD2 history creation.
--
-- NOTE: Every table is TRUNCATED before insert so this file is safe to re-run.
-- =============================================================================

-- ---------------------------------------------------------------------------
-- Schemas (idempotent)
-- ---------------------------------------------------------------------------
CREATE SCHEMA IF NOT EXISTS app_db;  -- mirrors MySQL "app_db" database
CREATE SCHEMA IF NOT EXISTS dbo;     -- mirrors MSSQL "dbo" schema
-- public schema already exists (PostgreSQL default)

-- =============================================================================
-- FULL_LOAD tables — all rows inserted (no Batch A/B concept for full loads)
-- =============================================================================

-- ---------------------------------------------------------------------------
-- app_db.customers  (FULL_LOAD small → CF path)
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS app_db.customers (
    customer_id  BIGINT       PRIMARY KEY,
    name         VARCHAR(200) NOT NULL,
    email        VARCHAR(255),
    country      VARCHAR(100),
    created_at   TIMESTAMP    NOT NULL
);

TRUNCATE app_db.customers;

INSERT INTO app_db.customers (customer_id, name, email, country, created_at) VALUES
    (1,  'Alice Martin',    'alice@example.com',    'US', '2023-01-10 08:00:00'),
    (2,  'Bob Nguyen',      'bob@example.com',      'CA', '2023-02-14 09:30:00'),
    (3,  'Carol Smith',     'carol@example.com',    'UK', '2023-03-01 11:00:00'),
    (4,  'David Kim',       'david@example.com',    'AU', '2023-04-20 14:00:00'),
    (5,  'Eva Rossi',       'eva@example.com',      'IT', '2023-05-05 16:00:00'),
    (6,  'Frank Müller',    'frank@example.com',    'DE', '2023-06-15 10:00:00'),
    (7,  'Grace Chen',      'grace@example.com',    'SG', '2023-07-22 13:00:00'),
    (8,  'Henry Obi',       'henry@example.com',    'NG', '2023-08-30 09:00:00'),
    (9,  'Isabelle Dupont', 'isabelle@example.com', 'FR', '2023-09-12 17:00:00'),
    (10, 'James Wilson',    'james@example.com',    'US', '2023-10-03 08:45:00');

-- ---------------------------------------------------------------------------
-- public.products  (FULL_LOAD large → Dataflow path)
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS public.products (
    product_id  BIGINT         PRIMARY KEY,
    name        VARCHAR(300)   NOT NULL,
    price       NUMERIC(10, 2) NOT NULL,
    category    VARCHAR(100),
    created_at  TIMESTAMP      NOT NULL
);

TRUNCATE public.products;

INSERT INTO public.products (product_id, name, price, category, created_at) VALUES
    (101, 'Laptop Pro 15',               1299.99, 'Electronics', '2023-01-05 07:00:00'),
    (102, 'Wireless Mouse',                29.99, 'Accessories', '2023-01-06 07:30:00'),
    (103, 'USB-C Hub 7-port',              49.95, 'Accessories', '2023-02-10 08:00:00'),
    (104, 'Mechanical Keyboard',          119.00, 'Accessories', '2023-03-15 09:00:00'),
    (105, 'Monitor 27" 4K',              599.00, 'Electronics', '2023-04-01 10:00:00'),
    (106, 'Webcam HD',                    79.99, 'Electronics', '2023-05-20 11:00:00'),
    (107, 'Standing Desk',               349.00, 'Furniture',   '2023-06-11 12:00:00'),
    (108, 'Ergonomic Chair',             499.00, 'Furniture',   '2023-07-07 13:00:00'),
    (109, 'Noise Cancelling Headphones', 249.99, 'Audio',       '2023-08-18 14:00:00'),
    (110, 'Portable SSD 1TB',            109.99, 'Storage',     '2023-09-25 15:00:00'),
    (111, 'Smart Desk Lamp',              39.99, 'Accessories', '2023-10-30 16:00:00'),
    (112, 'Docking Station',             199.00, 'Accessories', '2023-11-12 17:00:00');

-- ---------------------------------------------------------------------------
-- dbo.inventory  (FULL_LOAD small → CF path)
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dbo.inventory (
    sku          VARCHAR(50) PRIMARY KEY,
    warehouse_id BIGINT      NOT NULL,
    qty_on_hand  BIGINT      NOT NULL,
    updated_at   TIMESTAMP   NOT NULL
);

TRUNCATE dbo.inventory;

INSERT INTO dbo.inventory (sku, warehouse_id, qty_on_hand, updated_at) VALUES
    ('SKU-A001', 1,  250, '2024-01-01 06:00:00'),
    ('SKU-A002', 1,   80, '2024-01-01 06:00:00'),
    ('SKU-B001', 2,  500, '2024-01-02 06:00:00'),
    ('SKU-B002', 2,  120, '2024-01-02 06:00:00'),
    ('SKU-C001', 3,   45, '2024-01-03 06:00:00'),
    ('SKU-C002', 3, 1000, '2024-01-03 06:00:00'),
    ('SKU-D001', 1,   15, '2024-01-04 06:00:00'),
    ('SKU-D002', 2,  320, '2024-01-04 06:00:00');

-- ---------------------------------------------------------------------------
-- public.reference_data  (FULL_LOAD small → CF path)
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS public.reference_data (
    code        VARCHAR(50)  PRIMARY KEY,
    description VARCHAR(500),
    category    VARCHAR(100),
    active      BOOLEAN      NOT NULL
);

TRUNCATE public.reference_data;

INSERT INTO public.reference_data (code, description, category, active) VALUES
    ('STATUS_PENDING',   'Order is pending fulfilment',  'order_status', TRUE),
    ('STATUS_SHIPPED',   'Order has been shipped',        'order_status', TRUE),
    ('STATUS_DELIVERED', 'Order delivered to customer',   'order_status', TRUE),
    ('STATUS_CANCELLED', 'Order cancelled',               'order_status', TRUE),
    ('REGION_US',        'United States region',          'region',       TRUE),
    ('REGION_EU',        'European Union region',         'region',       TRUE),
    ('REGION_APAC',      'Asia Pacific region',           'region',       TRUE),
    ('CURRENCY_USD',     'US Dollar',                     'currency',     TRUE),
    ('CURRENCY_EUR',     'Euro',                          'currency',     TRUE),
    ('CURRENCY_GBP',     'British Pound',                 'currency',     FALSE);

-- ---------------------------------------------------------------------------
-- dbo.config_settings  (FULL_LOAD small → CF path)
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dbo.config_settings (
    setting_key   VARCHAR(100) PRIMARY KEY,
    setting_value VARCHAR(500),
    description   VARCHAR(500),
    updated_at    TIMESTAMP    NOT NULL
);

TRUNCATE dbo.config_settings;

INSERT INTO dbo.config_settings (setting_key, setting_value, description, updated_at) VALUES
    ('MAX_RETRY_COUNT',       '3',     'Maximum number of retry attempts',        '2024-01-01 00:00:00'),
    ('BATCH_SIZE',            '500',   'Default batch processing size',            '2024-01-01 00:00:00'),
    ('TIMEOUT_SECONDS',       '300',   'Default operation timeout in seconds',     '2024-01-15 00:00:00'),
    ('ENABLE_NOTIFICATIONS',  'true',  'Enable email notifications for failures',  '2024-02-01 00:00:00'),
    ('LOG_LEVEL',             'INFO',  'Application log level',                    '2024-02-15 00:00:00'),
    ('DATA_RETENTION_DAYS',   '365',   'Number of days to retain raw event data',  '2024-03-01 00:00:00'),
    ('FEATURE_FLAG_DARK_MODE','false', 'Enable dark mode in UI',                   '2024-03-05 00:00:00');

-- =============================================================================
-- INCREMENTAL tables — Batch A rows only
-- Watermark after first DAG run: 2024-03-01 00:00:00
-- Batch B rows (updated_at > 2024-03-01) will be picked up on the next run.
-- =============================================================================

-- ---------------------------------------------------------------------------
-- app_db.orders  (INCREMENTAL SCD1 small → CF path)
-- merge_key: order_id   incremental_column: updated_at
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS app_db.orders (
    order_id     BIGINT         PRIMARY KEY,
    customer_id  BIGINT         NOT NULL,
    status       VARCHAR(50)    NOT NULL,
    total_amount NUMERIC(10, 2) NOT NULL,
    order_date   DATE           NOT NULL,
    updated_at   TIMESTAMP      NOT NULL
);

TRUNCATE app_db.orders;

-- Batch A: watermark will sit at 2024-03-01 after these are loaded
INSERT INTO app_db.orders (order_id, customer_id, status, total_amount, order_date, updated_at) VALUES
    (1001, 1, 'DELIVERED', 129.99, '2024-01-10', '2024-01-12 10:00:00'),
    (1002, 2, 'DELIVERED', 249.50, '2024-01-15', '2024-01-17 11:00:00'),
    (1003, 3, 'CANCELLED',  59.99, '2024-02-01', '2024-02-03 09:00:00'),
    (1004, 4, 'DELIVERED', 399.00, '2024-02-14', '2024-02-16 14:00:00'),
    (1005, 5, 'SHIPPED',   199.99, '2024-02-28', '2024-03-01 08:00:00');

-- ---------------------------------------------------------------------------
-- public.audit_events  (INCREMENTAL SCD1 small → CF path)
-- merge_key: event_id   incremental_column: event_time
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS public.audit_events (
    event_id    BIGINT       PRIMARY KEY,
    user_id     BIGINT       NOT NULL,
    action      VARCHAR(100) NOT NULL,
    entity_type VARCHAR(100),
    event_time  TIMESTAMP    NOT NULL
);

TRUNCATE public.audit_events;

-- Batch A: watermark will sit at 2024-03-01 after these are loaded
INSERT INTO public.audit_events (event_id, user_id, action, entity_type, event_time) VALUES
    (1, 10, 'LOGIN',          'session',  '2024-03-01 08:01:00'),
    (2, 11, 'VIEW_PRODUCT',   'product',  '2024-03-01 08:05:00'),
    (3, 12, 'PLACE_ORDER',    'order',    '2024-03-01 09:10:00'),
    (4, 10, 'LOGOUT',         'session',  '2024-03-01 09:30:00'),
    (5, 13, 'UPDATE_PROFILE', 'customer', '2024-03-01 10:00:00');

-- ---------------------------------------------------------------------------
-- app_db.user_sessions  (INCREMENTAL SCD1 small → CF path)
-- merge_key: session_id   incremental_column: last_active_at
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS app_db.user_sessions (
    session_id     VARCHAR(64) PRIMARY KEY,
    user_id        BIGINT      NOT NULL,
    ip_address     VARCHAR(45),
    last_active_at TIMESTAMP   NOT NULL
);

TRUNCATE app_db.user_sessions;

-- Batch A: watermark will sit at 2024-03-01 after these are loaded
INSERT INTO app_db.user_sessions (session_id, user_id, ip_address, last_active_at) VALUES
    ('sess-aaa-001', 10, '203.0.113.10', '2024-03-01 09:30:00'),
    ('sess-bbb-002', 11, '198.51.100.5', '2024-03-01 08:06:00'),
    ('sess-ccc-003', 12, '192.0.2.22',   '2024-03-01 09:15:00'),
    ('sess-ddd-004', 13, '10.0.0.1',     '2024-03-01 10:05:00');

-- ---------------------------------------------------------------------------
-- app_db.transactions  (INCREMENTAL SCD2 large → Dataflow path)
-- merge_key: txn_id   incremental_column: updated_at
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS app_db.transactions (
    txn_id     BIGINT         PRIMARY KEY,
    order_id   BIGINT         NOT NULL,
    amount     NUMERIC(10, 2) NOT NULL,
    status     VARCHAR(50)    NOT NULL,
    txn_date   DATE           NOT NULL,
    updated_at TIMESTAMP      NOT NULL
);

TRUNCATE app_db.transactions;

-- Batch A: initial state — BQ will have these as the current version
INSERT INTO app_db.transactions (txn_id, order_id, amount, status, txn_date, updated_at) VALUES
    (5001, 1001, 129.99, 'SETTLED',  '2024-01-12', '2024-01-12 12:00:00'),
    (5002, 1002, 249.50, 'SETTLED',  '2024-01-17', '2024-01-17 12:00:00'),
    (5003, 1003,  59.99, 'REFUNDED', '2024-02-03', '2024-02-05 09:00:00'),
    (5004, 1004, 399.00, 'SETTLED',  '2024-02-16', '2024-02-16 12:00:00'),
    (5005, 1005, 199.99, 'PENDING',  '2024-03-01', '2024-03-01 10:00:00');

-- ---------------------------------------------------------------------------
-- public.employee_history  (INCREMENTAL SCD2 large → Dataflow path)
-- merge_key: employee_id   incremental_column: updated_at
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS public.employee_history (
    employee_id BIGINT       PRIMARY KEY,
    full_name   VARCHAR(200) NOT NULL,
    department  VARCHAR(100),
    job_title   VARCHAR(100),
    updated_at  TIMESTAMP    NOT NULL
);

TRUNCATE public.employee_history;

-- Batch A: initial state — these are the current BQ versions before promotions
INSERT INTO public.employee_history (employee_id, full_name, department, job_title, updated_at) VALUES
    (201, 'Sarah Connor',   'Engineering', 'Software Engineer II', '2023-06-01 09:00:00'),
    (202, 'John Blake',     'Engineering', 'Senior Engineer',      '2023-07-15 09:00:00'),
    (203, 'Priya Sharma',   'Data',        'Data Analyst',         '2023-08-01 09:00:00'),
    (204, 'Tom Bradley',    'Sales',       'Account Executive',    '2023-09-10 09:00:00'),
    (205, 'Aisha Okafor',   'HR',          'HR Business Partner',  '2023-10-01 09:00:00'),
    (206, 'Luis Fernandez', 'Finance',     'Financial Analyst',    '2023-11-15 09:00:00');

-- ---------------------------------------------------------------------------
-- dbo.contract_history  (INCREMENTAL SCD2 large → Dataflow path)
-- merge_key: contract_id   incremental_column: modified_date
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dbo.contract_history (
    contract_id   BIGINT      PRIMARY KEY,
    employee_id   BIGINT      NOT NULL,
    contract_type VARCHAR(50) NOT NULL,
    start_date    DATE        NOT NULL,
    modified_date TIMESTAMP   NOT NULL
);

TRUNCATE dbo.contract_history;

-- Batch A: initial contracts — these are the current BQ versions before changes
INSERT INTO dbo.contract_history (contract_id, employee_id, contract_type, start_date, modified_date) VALUES
    (3001, 201, 'PERMANENT', '2022-01-10', '2023-06-01 10:00:00'),
    (3002, 202, 'PERMANENT', '2021-03-15', '2023-07-15 10:00:00'),
    (3003, 203, 'CONTRACT',  '2023-08-01', '2023-08-01 10:00:00'),
    (3004, 204, 'PERMANENT', '2020-09-10', '2023-09-10 10:00:00'),
    (3005, 205, 'PERMANENT', '2019-10-01', '2023-10-01 10:00:00');

-- =============================================================================
-- Verification — uncomment to confirm row counts
-- =============================================================================
-- SELECT 'app_db.customers'        AS tbl, COUNT(*) AS rows FROM app_db.customers
-- UNION ALL SELECT 'public.products',        COUNT(*) FROM public.products
-- UNION ALL SELECT 'dbo.inventory',          COUNT(*) FROM dbo.inventory
-- UNION ALL SELECT 'public.reference_data',  COUNT(*) FROM public.reference_data
-- UNION ALL SELECT 'dbo.config_settings',    COUNT(*) FROM dbo.config_settings
-- UNION ALL SELECT 'app_db.orders',          COUNT(*) FROM app_db.orders
-- UNION ALL SELECT 'public.audit_events',    COUNT(*) FROM public.audit_events
-- UNION ALL SELECT 'app_db.user_sessions',   COUNT(*) FROM app_db.user_sessions
-- UNION ALL SELECT 'app_db.transactions',    COUNT(*) FROM app_db.transactions
-- UNION ALL SELECT 'public.employee_history',COUNT(*) FROM public.employee_history
-- UNION ALL SELECT 'dbo.contract_history',   COUNT(*) FROM dbo.contract_history;
-- Expected: 10, 12, 8, 10, 7, 5, 5, 4, 5, 6, 5
