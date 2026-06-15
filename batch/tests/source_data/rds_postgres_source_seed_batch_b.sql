-- =============================================================================
-- Batch B — Incremental source rows for AWS RDS PostgreSQL
--
-- PURPOSE
--   Simulates the source system having new and updated rows since Batch A
--   was loaded.  Run this AFTER rds_postgres_source_seed_batch_a.sql and
--   AFTER the first incremental DAG run has landed Batch A into BigQuery.
--
-- WHAT THIS INSERTS
--   • FULL_LOAD tables   → not touched (full loads always read the whole table;
--                          modify those rows directly in the DB if needed)
--   • INCREMENTAL tables → Batch B rows only, using upsert so that:
--       - Rows with a new PK  → INSERT (new records in the source)
--       - Rows with existing PK → UPDATE in place (source record was changed)
--     This is how a real source DB looks: the DAG reads by watermark and sees
--     both brand-new rows and rows whose updated_at has advanced.
--
-- INCREMENTAL TESTING GUIDE
--   SCD1 tables (orders, audit_events, user_sessions):
--     After this runs, trigger the SCD1 DAG. The new rows are inserted into BQ
--     and the updated rows overwrite the existing BQ row in place.
--     Expected: no history preserved — latest values win.
--
--   SCD2 tables (transactions, employee_history, contract_history):
--     After this runs, trigger the SCD2 DAG. New rows are inserted as current
--     versions. Updated rows cause the existing BQ row to be expired
--     (effective_to set, is_current=false) and a new current row added.
--     Expected: both old and new versions visible in BQ history.
--
-- NO TRUNCATE — appends/updates on top of existing Batch A data.
-- =============================================================================

-- ---------------------------------------------------------------------------
-- app_db.orders  (INCREMENTAL SCD1)
-- New rows: 1006, 1007, 1008
-- Updated:  1005  SHIPPED → DELIVERED  (SCD1: BQ row overwrites in place)
-- ---------------------------------------------------------------------------
INSERT INTO app_db.orders (order_id, customer_id, status, total_amount, order_date, updated_at) VALUES
    (1006, 6, 'PENDING',   89.00,  '2024-03-05', '2024-03-05 09:00:00'),  -- new
    (1007, 7, 'SHIPPED',  499.00,  '2024-03-06', '2024-03-06 10:00:00'),  -- new
    (1008, 1, 'DELIVERED',149.00,  '2024-03-07', '2024-03-08 11:00:00'),  -- new
    (1005, 5, 'DELIVERED', 199.99, '2024-02-28', '2024-03-10 15:00:00')   -- updated: SHIPPED→DELIVERED
ON CONFLICT (order_id) DO UPDATE SET
    status       = EXCLUDED.status,
    total_amount = EXCLUDED.total_amount,
    updated_at   = EXCLUDED.updated_at;

-- ---------------------------------------------------------------------------
-- public.audit_events  (INCREMENTAL SCD1)
-- New rows only: 6–10  (no updates to existing events)
-- ---------------------------------------------------------------------------
INSERT INTO public.audit_events (event_id, user_id, action, entity_type, event_time) VALUES
    (6,  14, 'LOGIN',        'session', '2024-03-02 08:00:00'),  -- new
    (7,  14, 'ADD_TO_CART',  'order',   '2024-03-02 08:15:00'),  -- new
    (8,  15, 'PLACE_ORDER',  'order',   '2024-03-02 09:00:00'),  -- new
    (9,  10, 'LOGIN',        'session', '2024-03-02 10:00:00'),  -- new
    (10, 11, 'CANCEL_ORDER', 'order',   '2024-03-02 11:30:00')   -- new
ON CONFLICT (event_id) DO NOTHING;

-- ---------------------------------------------------------------------------
-- app_db.user_sessions  (INCREMENTAL SCD1)
-- New rows: sess-eee-005, sess-fff-006
-- Updated:  sess-aaa-001, sess-ccc-003  (still active — last_active_at advanced)
--           SCD1: BQ row is overwritten with new last_active_at
-- ---------------------------------------------------------------------------
INSERT INTO app_db.user_sessions (session_id, user_id, ip_address, last_active_at) VALUES
    ('sess-eee-005', 14, '203.0.113.20',  '2024-03-02 08:20:00'),  -- new
    ('sess-fff-006', 15, '198.51.100.99', '2024-03-02 09:05:00'),  -- new
    ('sess-aaa-001', 10, '203.0.113.10',  '2024-03-02 10:10:00'),  -- updated: still active
    ('sess-ccc-003', 12, '192.0.2.22',    '2024-03-02 09:45:00')   -- updated: still active
ON CONFLICT (session_id) DO UPDATE SET
    last_active_at = EXCLUDED.last_active_at;

-- ---------------------------------------------------------------------------
-- app_db.transactions  (INCREMENTAL SCD2)
-- New rows: 5006, 5007
-- Updated:  5005  PENDING → SETTLED
--           SCD2: BQ expires the old row and inserts a new current version
-- ---------------------------------------------------------------------------
INSERT INTO app_db.transactions (txn_id, order_id, amount, status, txn_date, updated_at) VALUES
    (5006, 1006,  89.00, 'PENDING', '2024-03-05', '2024-03-05 11:00:00'),   -- new
    (5007, 1007, 499.00, 'PENDING', '2024-03-06', '2024-03-06 12:00:00'),   -- new
    (5005, 1005, 199.99, 'SETTLED', '2024-03-01', '2024-03-10 16:00:00')    -- updated: PENDING→SETTLED
ON CONFLICT (txn_id) DO UPDATE SET
    status     = EXCLUDED.status,
    updated_at = EXCLUDED.updated_at;

-- ---------------------------------------------------------------------------
-- public.employee_history  (INCREMENTAL SCD2)
-- New rows: 207  (new hire)
-- Updated:  201  Software Engineer II → Staff Engineer   (promoted)
--           203  Data Analyst → Senior Data Analyst       (promoted)
--           SCD2: BQ expires old row and inserts new current version per employee
-- ---------------------------------------------------------------------------
INSERT INTO public.employee_history (employee_id, full_name, department, job_title, updated_at) VALUES
    (201, 'Sarah Connor', 'Engineering', 'Staff Engineer',       '2024-03-01 09:00:00'),  -- promoted
    (203, 'Priya Sharma', 'Data',        'Senior Data Analyst',  '2024-03-05 09:00:00'),  -- promoted
    (207, 'Nina Patel',   'Engineering', 'Software Engineer I',  '2024-03-08 09:00:00')   -- new hire
ON CONFLICT (employee_id) DO UPDATE SET
    job_title  = EXCLUDED.job_title,
    updated_at = EXCLUDED.updated_at;

-- ---------------------------------------------------------------------------
-- dbo.contract_history  (INCREMENTAL SCD2)
-- New rows: 3006  (new contract for Luis), 3007  (new hire Nina's contract)
-- Updated:  3003  CONTRACT → PERMANENT  (Priya converted to permanent)
--           SCD2: BQ expires old row and inserts new current version
-- ---------------------------------------------------------------------------
INSERT INTO dbo.contract_history (contract_id, employee_id, contract_type, start_date, modified_date) VALUES
    (3003, 203, 'PERMANENT', '2024-03-01', '2024-03-01 10:00:00'),  -- updated: CONTRACT→PERMANENT
    (3006, 206, 'PERMANENT', '2023-11-15', '2024-03-05 10:00:00'),  -- new
    (3007, 207, 'CONTRACT',  '2024-03-08', '2024-03-08 10:00:00')   -- new hire contract
ON CONFLICT (contract_id) DO UPDATE SET
    contract_type = EXCLUDED.contract_type,
    start_date    = EXCLUDED.start_date,
    modified_date = EXCLUDED.modified_date;

-- =============================================================================
-- Verification — uncomment to confirm row counts after Batch B
-- =============================================================================
-- SELECT 'app_db.orders'           AS tbl, COUNT(*) AS rows FROM app_db.orders
-- UNION ALL SELECT 'public.audit_events',    COUNT(*) FROM public.audit_events
-- UNION ALL SELECT 'app_db.user_sessions',   COUNT(*) FROM app_db.user_sessions
-- UNION ALL SELECT 'app_db.transactions',    COUNT(*) FROM app_db.transactions
-- UNION ALL SELECT 'public.employee_history',COUNT(*) FROM public.employee_history
-- UNION ALL SELECT 'dbo.contract_history',   COUNT(*) FROM dbo.contract_history;
-- Expected after A+B: 9, 10, 8, 8, 9, 8
-- (updates overwrite existing rows; new rows add to the count)
