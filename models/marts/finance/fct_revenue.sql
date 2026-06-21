-- fct_revenue.sql
-- Grain: one row per order per day
-- Joins orders with customer dimension and date dimension
-- Used by finance team for P&L reporting and executive dashboards

{{
    config(
        materialized  = 'incremental',
        unique_key    = ['order_id', 'order_date'],
        on_schema_change = 'sync_all_columns',
        cluster_by    = ['order_date', 'ship_to_country'],
        post_hook     = [
            "ALTER TABLE {{ this }} CLUSTER BY (order_date, ship_to_country)",
        ],
        tags          = ['finance', 'daily', 'tier1']
    )
}}

WITH orders AS (

    SELECT * FROM {{ ref('stg_shopify__orders') }}
    WHERE is_cancelled = FALSE
      AND financial_status IN ('paid', 'partially_refunded', 'refunded')

    {% if is_incremental() %}
    AND order_date >= (SELECT DATEADD(DAY, -3, MAX(order_date)) FROM {{ this }})
    {% endif %}

),

customers AS (

    SELECT * FROM {{ ref('dim_customer') }}
    WHERE is_current = TRUE

),

date_dim AS (

    SELECT * FROM {{ ref('dim_date') }}

),

returns AS (

    SELECT
        original_order_id,
        SUM(refund_amount) AS total_refunded
    FROM {{ ref('fct_returns') }}
    GROUP BY 1

),

joined AS (

    SELECT
        -- Keys
        {{ dbt_utils.generate_surrogate_key(['o.order_id', 'o.order_date']) }} AS revenue_key,
        o.order_id,
        o.customer_id,
        d.date_key,

        -- Dates
        o.order_date,
        d.fiscal_year,
        d.fiscal_quarter,
        d.fiscal_month,
        d.week_start_date,
        d.is_weekday,

        -- Customer attributes (from SCD2 dim, snapshot at order date)
        c.customer_segment,
        c.ship_to_country                   AS customer_country,

        -- Geography
        o.ship_to_country,
        o.ship_to_state,

        -- Amounts
        o.order_total_amount,
        o.subtotal_amount,
        o.tax_amount,
        o.discount_amount,
        o.shipping_amount,
        COALESCE(r.total_refunded, 0)       AS total_refunded_amount,

        -- Derived revenue metrics
        o.order_total_amount
            - COALESCE(r.total_refunded, 0) AS net_revenue,

        ROUND(
            o.discount_amount / NULLIF(o.subtotal_amount + o.discount_amount, 0) * 100,
            2
        )                                   AS discount_pct,

        -- Payment
        o.currency_code,
        o.payment_gateway,
        o.source_channel,
        o.financial_status,

        -- Metadata
        o._dbt_loaded_at

    FROM orders o
    LEFT JOIN customers c
        ON o.customer_id = c.customer_id
        AND o.order_date BETWEEN c.effective_start_date AND c.effective_end_date
    LEFT JOIN date_dim d
        ON o.order_date = d.full_date
    LEFT JOIN returns r
        ON o.order_id = r.original_order_id

)

SELECT * FROM joined
