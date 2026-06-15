-- =============================================================================
-- Source data seed for AWS RDS PostgreSQL
--
-- Run this against your RDS instance ONCE before triggering any DAG.
-- PostgreSQL schemas are used to mirror the source_schema values configured
-- in batch_table_config so the JDBC queries resolve without any changes:
--
--   MySQL tables  → schema: app_db  (customers, orders, transactions, user_sessions)
--   PG tables     → schema: public  (products, audit_events, employee_history, reference_data)
--   MSSQL tables  → schema: dbo     (inventory, contract_history, config_settings)
--
-- After running this script, update batch_connection in the control-plane DB
-- to point all three connection rows at this RDS instance:
--
--   UPDATE batch_connection
--   SET jdbc_url = 'jdbc:postgresql://<your-rds-host>:5432/app_db'
--   WHERE env_id = 'a0000000-0000-0000-0000-000000000001';
--
-- The JDBC connection string connects to database "app_db"; the schema
-- qualifier on each table (app_db.customers, public.products, dbo.inventory)
-- maps to PostgreSQL schemas created below.
-- =============================================================================

-- ---------------------------------------------------------------------------
-- Schemas
-- ---------------------------------------------------------------------------
CREATE SCHEMA IF NOT EXISTS app_db;  -- replaces MySQL "app_db" database
CREATE SCHEMA IF NOT EXISTS dbo;     -- replaces MSSQL "dbo" schema

-- public schema already exists (PG default)

-- =============================================================================
-- FULL_LOAD tables
-- =============================================================================

-- ---------------------------------------------------------------------------
-- app_db.customers  (FULL_LOAD  small → CF path)
-- Columns: customer_id, name, email, country, created_at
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
    (1,  'Alice Martin',    'alice@example.com',   'US',  '2023-01-10 08:00:00'),
    (2,  'Bob Nguyen',      'bob@example.com',     'CA',  '2023-02-14 09:30:00'),
    (3,  'Carol Smith',     'carol@example.com',   'UK',  '2023-03-01 11:00:00'),
    (4,  'David Kim',       'david@example.com',   'AU',  '2023-04-20 14:00:00'),
    (5,  'Eva Rossi',       'eva@example.com',     'IT',  '2023-05-05 16:00:00'),
    (6,  'Frank Müller',    'frank@example.com',   'DE',  '2023-06-15 10:00:00'),
    (7,  'Grace Chen',      'grace@example.com',   'SG',  '2023-07-22 13:00:00'),
    (8,  'Henry Obi',       'henry@example.com',   'NG',  '2023-08-30 09:00:00'),
    (9,  'Isabelle Dupont', 'isabelle@example.com','FR',  '2023-09-12 17:00:00'),
    (10, 'James Wilson',    'james@example.com',   'US',  '2023-10-03 08:45:00');

-- ---------------------------------------------------------------------------
-- public.products  (FULL_LOAD  large → Dataflow path)
-- Columns: product_id, name, price, category, created_at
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
    (101, 'Laptop Pro 15',      1299.99, 'Electronics',  '2023-01-05 07:00:00'),
    (102, 'Wireless Mouse',       29.99, 'Accessories',  '2023-01-06 07:30:00'),
    (103, 'USB-C Hub 7-port',     49.95, 'Accessories',  '2023-02-10 08:00:00'),
    (104, 'Mechanical Keyboard', 119.00, 'Accessories',  '2023-03-15 09:00:00'),
    (105, 'Monitor 27" 4K',      599.00, 'Electronics',  '2023-04-01 10:00:00'),
    (106, 'Webcam HD',            79.99, 'Electronics',  '2023-05-20 11:00:00'),
    (107, 'Standing Desk',       349.00, 'Furniture',    '2023-06-11 12:00:00'),
    (108, 'Ergonomic Chair',     499.00, 'Furniture',    '2023-07-07 13:00:00'),
    (109, 'Noise Cancelling Headphones', 249.99, 'Audio','2023-08-18 14:00:00'),
    (110, 'Portable SSD 1TB',    109.99, 'Storage',      '2023-09-25 15:00:00'),
    (111, 'Smart Desk Lamp',      39.99, 'Accessories',  '2023-10-30 16:00:00'),
    (112, 'Docking Station',     199.00, 'Accessories',  '2023-11-12 17:00:00');

-- ---------------------------------------------------------------------------
-- dbo.inventory  (FULL_LOAD  small → CF path)
-- Columns: sku, warehouse_id, qty_on_hand, updated_at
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
-- public.reference_data  (FULL_LOAD  small → CF path)
-- Columns: code, description, category, active
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS public.reference_data (
    code        VARCHAR(50)  PRIMARY KEY,
    description VARCHAR(500),
    category    VARCHAR(100),
    active      BOOLEAN      NOT NULL
);

TRUNCATE public.reference_data;

INSERT INTO public.reference_data (code, description, category, active) VALUES
    ('STATUS_PENDING',   'Order is pending fulfilment',  'order_status',  TRUE),
    ('STATUS_SHIPPED',   'Order has been shipped',        'order_status',  TRUE),
    ('STATUS_DELIVERED', 'Order delivered to customer',   'order_status',  TRUE),
    ('STATUS_CANCELLED', 'Order cancelled',               'order_status',  TRUE),
    ('REGION_US',        'United States region',          'region',        TRUE),
    ('REGION_EU',        'European Union region',         'region',        TRUE),
    ('REGION_APAC',      'Asia Pacific region',           'region',        TRUE),
    ('CURRENCY_USD',     'US Dollar',                     'currency',      TRUE),
    ('CURRENCY_EUR',     'Euro',                          'currency',      TRUE),
    ('CURRENCY_GBP',     'British Pound',                 'currency',      FALSE);

-- =============================================================================
-- INCREMENTAL + SCD1 tables
-- Rows are split into two groups:
--   • Batch A (older updated_at) — simulates data already in BQ
--   • Batch B (recent updated_at) — simulates new/changed rows Dataflow will pick up
-- =============================================================================

-- ---------------------------------------------------------------------------
-- app_db.orders  (INCREMENTAL SCD1  small → CF path)
-- merge_key: order_id   incremental_column: updated_at
-- Columns: order_id, customer_id, status, total_amount, order_date, updated_at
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

-- Batch A — already-landed rows (watermark will be 2024-03-01 00:00:00 after first run)
INSERT INTO app_db.orders (order_id, customer_id, status, total_amount, order_date, updated_at) VALUES
    (1001, 1, 'DELIVERED', 129.99, '2024-01-10', '2024-01-12 10:00:00'),
    (1002, 2, 'DELIVERED', 249.50, '2024-01-15', '2024-01-17 11:00:00'),
    (1003, 3, 'CANCELLED', 59.99,  '2024-02-01', '2024-02-03 09:00:00'),
    (1004, 4, 'DELIVERED', 399.00, '2024-02-14', '2024-02-16 14:00:00'),
    (1005, 5, 'SHIPPED',   199.99, '2024-02-28', '2024-03-01 08:00:00');

-- Batch B — new + updated rows (incremental extract will pick these up)
INSERT INTO app_db.orders (order_id, customer_id, status, total_amount, order_date, updated_at) VALUES
    (1006, 6, 'PENDING',   89.00,  '2024-03-05', '2024-03-05 09:00:00'),  -- new
    (1007, 7, 'SHIPPED',   499.00, '2024-03-06', '2024-03-06 10:00:00'),  -- new
    (1008, 1, 'DELIVERED', 149.00, '2024-03-07', '2024-03-08 11:00:00'),  -- new
    (1005, 5, 'DELIVERED', 199.99, '2024-02-28', '2024-03-10 15:00:00')   -- updated: SHIPPED→DELIVERED
ON CONFLICT (order_id) DO UPDATE SET
    status       = EXCLUDED.status,
    total_amount = EXCLUDED.total_amount,
    updated_at   = EXCLUDED.updated_at;

-- ---------------------------------------------------------------------------
-- public.audit_events  (INCREMENTAL SCD1  small → CF path)
-- merge_key: event_id   incremental_column: event_time
-- Columns: event_id, user_id, action, entity_type, event_time
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS public.audit_events (
    event_id    BIGINT       PRIMARY KEY,
    user_id     BIGINT       NOT NULL,
    action      VARCHAR(100) NOT NULL,
    entity_type VARCHAR(100),
    event_time  TIMESTAMP    NOT NULL
);

TRUNCATE public.audit_events;

-- Batch A
INSERT INTO public.audit_events (event_id, user_id, action, entity_type, event_time) VALUES
    (1, 10, 'LOGIN',          'session',  '2024-03-01 08:01:00'),
    (2, 11, 'VIEW_PRODUCT',   'product',  '2024-03-01 08:05:00'),
    (3, 12, 'PLACE_ORDER',    'order',    '2024-03-01 09:10:00'),
    (4, 10, 'LOGOUT',         'session',  '2024-03-01 09:30:00'),
    (5, 13, 'UPDATE_PROFILE', 'customer', '2024-03-01 10:00:00');

-- Batch B — new events (incremental extract picks up event_time > watermark)
INSERT INTO public.audit_events (event_id, user_id, action, entity_type, event_time) VALUES
    (6,  14, 'LOGIN',          'session',  '2024-03-02 08:00:00'),
    (7,  14, 'ADD_TO_CART',    'order',    '2024-03-02 08:15:00'),
    (8,  15, 'PLACE_ORDER',    'order',    '2024-03-02 09:00:00'),
    (9,  10, 'LOGIN',          'session',  '2024-03-02 10:00:00'),
    (10, 11, 'CANCEL_ORDER',   'order',    '2024-03-02 11:30:00');

-- ---------------------------------------------------------------------------
-- app_db.user_sessions  (INCREMENTAL SCD1  small → CF path)
-- merge_key: session_id   incremental_column: last_active_at
-- Columns: session_id, user_id, ip_address, last_active_at
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS app_db.user_sessions (
    session_id    VARCHAR(64) PRIMARY KEY,
    user_id       BIGINT      NOT NULL,
    ip_address    VARCHAR(45),
    last_active_at TIMESTAMP  NOT NULL
);

TRUNCATE app_db.user_sessions;

-- Batch A
INSERT INTO app_db.user_sessions (session_id, user_id, ip_address, last_active_at) VALUES
    ('sess-aaa-001', 10, '203.0.113.10',  '2024-03-01 09:30:00'),
    ('sess-bbb-002', 11, '198.51.100.5',  '2024-03-01 08:06:00'),
    ('sess-ccc-003', 12, '192.0.2.22',    '2024-03-01 09:15:00'),
    ('sess-ddd-004', 13, '10.0.0.1',      '2024-03-01 10:05:00');

-- Batch B — new sessions + updated last_active_at for existing sessions
INSERT INTO app_db.user_sessions (session_id, user_id, ip_address, last_active_at) VALUES
    ('sess-eee-005', 14, '203.0.113.20',  '2024-03-02 08:20:00'),  -- new
    ('sess-fff-006', 15, '198.51.100.99', '2024-03-02 09:05:00'),  -- new
    ('sess-aaa-001', 10, '203.0.113.10',  '2024-03-02 10:10:00'),  -- updated: still active
    ('sess-ccc-003', 12, '192.0.2.22',    '2024-03-02 09:45:00')   -- updated: still active
ON CONFLICT (session_id) DO UPDATE SET
    last_active_at = EXCLUDED.last_active_at;

-- =============================================================================
-- INCREMENTAL + SCD2 tables
-- NOTE: source tables contain only the business columns — no SCD2 bookkeeping
-- columns (effective_from, effective_to, is_current, is_active).
-- Those are computed by big_query_scd2_merge_function in BQ.
--
-- Test design: Batch A has the "before" state, Batch B has changed rows.
-- The SCD2 merge will expire the old BQ row and insert a new current version.
-- =============================================================================

-- ---------------------------------------------------------------------------
-- app_db.transactions  (INCREMENTAL SCD2  large → Dataflow path)
-- merge_key: txn_id   incremental_column: updated_at
-- Columns: txn_id, order_id, amount, status, txn_date, updated_at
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

-- Batch A (initial state)
INSERT INTO app_db.transactions (txn_id, order_id, amount, status, txn_date, updated_at) VALUES
    (5001, 1001, 129.99, 'SETTLED',  '2024-01-12', '2024-01-12 12:00:00'),
    (5002, 1002, 249.50, 'SETTLED',  '2024-01-17', '2024-01-17 12:00:00'),
    (5003, 1003,  59.99, 'REFUNDED', '2024-02-03', '2024-02-05 09:00:00'),
    (5004, 1004, 399.00, 'SETTLED',  '2024-02-16', '2024-02-16 12:00:00'),
    (5005, 1005, 199.99, 'PENDING',  '2024-03-01', '2024-03-01 10:00:00');

-- Batch B — status transitions trigger SCD2 new version
INSERT INTO app_db.transactions (txn_id, order_id, amount, status, txn_date, updated_at) VALUES
    (5006, 1006,  89.00, 'PENDING',  '2024-03-05', '2024-03-05 11:00:00'),   -- new
    (5007, 1007, 499.00, 'PENDING',  '2024-03-06', '2024-03-06 12:00:00'),   -- new
    (5005, 1005, 199.99, 'SETTLED',  '2024-03-01', '2024-03-10 16:00:00')    -- updated: PENDING→SETTLED (SCD2 creates new version)
ON CONFLICT (txn_id) DO UPDATE SET
    status     = EXCLUDED.status,
    updated_at = EXCLUDED.updated_at;

-- ---------------------------------------------------------------------------
-- public.employee_history  (INCREMENTAL SCD2  large → Dataflow path)
-- merge_key: employee_id   incremental_column: updated_at
-- Columns: employee_id, full_name, department, job_title, updated_at
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS public.employee_history (
    employee_id BIGINT       PRIMARY KEY,
    full_name   VARCHAR(200) NOT NULL,
    department  VARCHAR(100),
    job_title   VARCHAR(100),
    updated_at  TIMESTAMP    NOT NULL
);

TRUNCATE public.employee_history;

-- Batch A (initial state)
INSERT INTO public.employee_history (employee_id, full_name, department, job_title, updated_at) VALUES
    (201, 'Sarah Connor',   'Engineering',  'Software Engineer II',  '2023-06-01 09:00:00'),
    (202, 'John Blake',     'Engineering',  'Senior Engineer',        '2023-07-15 09:00:00'),
    (203, 'Priya Sharma',   'Data',         'Data Analyst',           '2023-08-01 09:00:00'),
    (204, 'Tom Bradley',    'Sales',        'Account Executive',      '2023-09-10 09:00:00'),
    (205, 'Aisha Okafor',   'HR',           'HR Business Partner',    '2023-10-01 09:00:00'),
    (206, 'Luis Fernandez', 'Finance',      'Financial Analyst',      '2023-11-15 09:00:00');

-- Batch B — promotions and department changes (SCD2 history preserved)
INSERT INTO public.employee_history (employee_id, full_name, department, job_title, updated_at) VALUES
    (201, 'Sarah Connor',   'Engineering',  'Staff Engineer',         '2024-03-01 09:00:00'),  -- promoted
    (203, 'Priya Sharma',   'Data',         'Senior Data Analyst',    '2024-03-05 09:00:00'),  -- promoted
    (207, 'Nina Patel',     'Engineering',  'Software Engineer I',    '2024-03-08 09:00:00')   -- new hire
ON CONFLICT (employee_id) DO UPDATE SET
    job_title  = EXCLUDED.job_title,
    updated_at = EXCLUDED.updated_at;

-- ---------------------------------------------------------------------------
-- dbo.contract_history  (INCREMENTAL SCD2  large → Dataflow path)
-- merge_key: contract_id   incremental_column: modified_date
-- Columns: contract_id, employee_id, contract_type, start_date, modified_date
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dbo.contract_history (
    contract_id   BIGINT      PRIMARY KEY,
    employee_id   BIGINT      NOT NULL,
    contract_type VARCHAR(50) NOT NULL,
    start_date    DATE        NOT NULL,
    modified_date TIMESTAMP   NOT NULL
);

TRUNCATE dbo.contract_history;

-- Batch A (initial state)
INSERT INTO dbo.contract_history (contract_id, employee_id, contract_type, start_date, modified_date) VALUES
    (3001, 201, 'PERMANENT',  '2022-01-10', '2023-06-01 10:00:00'),
    (3002, 202, 'PERMANENT',  '2021-03-15', '2023-07-15 10:00:00'),
    (3003, 203, 'CONTRACT',   '2023-08-01', '2023-08-01 10:00:00'),
    (3004, 204, 'PERMANENT',  '2020-09-10', '2023-09-10 10:00:00'),
    (3005, 205, 'PERMANENT',  '2019-10-01', '2023-10-01 10:00:00');

-- Batch B — contract type changes + new contracts (SCD2 new versions)
INSERT INTO dbo.contract_history (contract_id, employee_id, contract_type, start_date, modified_date) VALUES
    (3003, 203, 'PERMANENT',  '2024-03-01', '2024-03-01 10:00:00'),   -- converted to permanent
    (3006, 206, 'PERMANENT',  '2023-11-15', '2024-03-05 10:00:00'),   -- new contract
    (3007, 207, 'CONTRACT',   '2024-03-08', '2024-03-08 10:00:00')    -- new hire contract
ON CONFLICT (contract_id) DO UPDATE SET
    contract_type = EXCLUDED.contract_type,
    start_date    = EXCLUDED.start_date,
    modified_date = EXCLUDED.modified_date;

-- =============================================================================
-- FULL_LOAD  (second batch — Job 4)
-- =============================================================================

-- ---------------------------------------------------------------------------
-- dbo.config_settings  (FULL_LOAD  small → CF path)
-- Columns: setting_key, setting_value, description, updated_at
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dbo.config_settings (
    setting_key   VARCHAR(100) PRIMARY KEY,
    setting_value VARCHAR(500),
    description   VARCHAR(500),
    updated_at    TIMESTAMP    NOT NULL
);

TRUNCATE dbo.config_settings;

INSERT INTO dbo.config_settings (setting_key, setting_value, description, updated_at) VALUES
    ('MAX_RETRY_COUNT',      '3',          'Maximum number of retry attempts',           '2024-01-01 00:00:00'),
    ('BATCH_SIZE',           '500',        'Default batch processing size',              '2024-01-01 00:00:00'),
    ('TIMEOUT_SECONDS',      '300',        'Default operation timeout in seconds',       '2024-01-15 00:00:00'),
    ('ENABLE_NOTIFICATIONS', 'true',       'Enable email notifications for failures',    '2024-02-01 00:00:00'),
    ('LOG_LEVEL',            'INFO',       'Application log level',                      '2024-02-15 00:00:00'),
    ('DATA_RETENTION_DAYS',  '365',        'Number of days to retain raw event data',    '2024-03-01 00:00:00'),
    ('FEATURE_FLAG_DARK_MODE','false',     'Enable dark mode in UI',                     '2024-03-05 00:00:00');

-- =============================================================================
-- Verification queries — run these to confirm the seed is correct
-- =============================================================================
-- SELECT 'app_db.customers'      AS tbl, COUNT(*) AS rows FROM app_db.customers
-- UNION ALL
-- SELECT 'public.products',               COUNT(*) FROM public.products
-- UNION ALL
-- SELECT 'dbo.inventory',                 COUNT(*) FROM dbo.inventory
-- UNION ALL
-- SELECT 'public.reference_data',         COUNT(*) FROM public.reference_data
-- UNION ALL
-- SELECT 'app_db.orders',                 COUNT(*) FROM app_db.orders
-- UNION ALL
-- SELECT 'public.audit_events',           COUNT(*) FROM public.audit_events
-- UNION ALL
-- SELECT 'app_db.user_sessions',          COUNT(*) FROM app_db.user_sessions
-- UNION ALL
-- SELECT 'app_db.transactions',           COUNT(*) FROM app_db.transactions
-- UNION ALL
-- SELECT 'public.employee_history',       COUNT(*) FROM public.employee_history
-- UNION ALL
-- SELECT 'dbo.contract_history',          COUNT(*) FROM dbo.contract_history
-- UNION ALL
-- SELECT 'dbo.config_settings',           COUNT(*) FROM dbo.config_settings;
