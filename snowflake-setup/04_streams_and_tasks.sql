-- Snowflake Streams & Tasks — CDC-driven incremental processing
-- Streams capture changes on raw tables; Tasks execute transformation procedures.

USE DATABASE retail_prod;
USE SCHEMA raw;

-- ── STREAMS ───────────────────────────────────────────────────────────────────

-- Stream on raw orders table (Fivetran target)
CREATE OR REPLACE STREAM stm_orders
    ON TABLE raw.orders
    APPEND_ONLY = FALSE         -- capture INSERT, UPDATE, DELETE
    SHOW_INITIAL_ROWS = FALSE;

-- Stream on raw customers table
CREATE OR REPLACE STREAM stm_customers
    ON TABLE raw.customers
    APPEND_ONLY = FALSE
    SHOW_INITIAL_ROWS = FALSE;

-- Stream on raw inventory table (append-only — only new snapshots)
CREATE OR REPLACE STREAM stm_inventory_snapshots
    ON TABLE raw.inventory_snapshots
    APPEND_ONLY = TRUE;


-- ── TASKS ─────────────────────────────────────────────────────────────────────

-- Warehouse for task execution (use separate WH to isolate task compute cost)
CREATE WAREHOUSE IF NOT EXISTS task_wh
    WAREHOUSE_SIZE = 'XSMALL'
    AUTO_SUSPEND = 60
    AUTO_RESUME = TRUE
    COMMENT = 'Dedicated WH for Streams & Tasks — auto-suspends after 60s idle';


-- Root task: scheduled every 5 minutes, checks if stream has data before running
CREATE OR REPLACE TASK tsk_root_cdc_check
    WAREHOUSE = task_wh
    SCHEDULE = '5 MINUTE'
    COMMENT = 'Root task — checks streams and triggers child tasks'
AS
    SELECT SYSTEM$STREAM_HAS_DATA('raw.stm_orders')
        OR SYSTEM$STREAM_HAS_DATA('raw.stm_customers');


-- Child task: process order stream into staging when root succeeds AND stream has data
CREATE OR REPLACE TASK tsk_process_orders
    WAREHOUSE = task_wh
    AFTER tsk_root_cdc_check
    WHEN SYSTEM$STREAM_HAS_DATA('raw.stm_orders')
AS
CALL staging.sp_process_orders_stream();


-- Child task: process customer stream
CREATE OR REPLACE TASK tsk_process_customers
    WAREHOUSE = task_wh
    AFTER tsk_root_cdc_check
    WHEN SYSTEM$STREAM_HAS_DATA('raw.stm_customers')
AS
CALL staging.sp_process_customers_stream();


-- Child task: dbt run after both streams processed (depends on both children)
CREATE OR REPLACE TASK tsk_run_dbt_models
    WAREHOUSE = task_wh
    AFTER tsk_process_orders, tsk_process_customers
AS
$$
    -- Trigger dbt Cloud job via API or use Snowflake's dbt integration
    -- Alternatively call a stored proc that runs dbt Core via Snowpark
    CALL staging.sp_trigger_dbt_run('marts.finance,marts.marketing');
$$;


-- Resume tasks (created in suspended state by default)
ALTER TASK tsk_run_dbt_models     RESUME;
ALTER TASK tsk_process_customers  RESUME;
ALTER TASK tsk_process_orders     RESUME;
ALTER TASK tsk_root_cdc_check     RESUME;


-- ── DYNAMIC TABLES ────────────────────────────────────────────────────────────
-- Auto-refreshing alternative to Stream+Task for simpler aggregations

CREATE OR REPLACE DYNAMIC TABLE gold.dt_daily_order_summary
    TARGET_LAG = '10 minutes'
    WAREHOUSE = task_wh
    COMMENT = 'Continuously refreshed daily order summary — lag target 10 min'
AS
SELECT
    order_date,
    ship_to_country,
    source_channel,
    COUNT(order_id)             AS order_count,
    SUM(order_total_amount)     AS gross_revenue,
    SUM(net_revenue)            AS net_revenue,
    AVG(order_total_amount)     AS avg_order_value,
    COUNT(DISTINCT customer_id) AS unique_customers
FROM gold.fct_revenue
GROUP BY 1, 2, 3;


-- Monitor stream lag and task history
SELECT *
FROM TABLE(INFORMATION_SCHEMA.TASK_HISTORY(
    SCHEDULED_TIME_RANGE_START => DATEADD('hour', -24, CURRENT_TIMESTAMP()),
    RESULT_LIMIT => 100
))
ORDER BY scheduled_time DESC;
