-- stg_shopify__orders.sql
-- Staging model: Shopify orders loaded via Fivetran into RAW.SHOPIFY.ORDERS
-- Renames, casts, and applies lightweight cleaning only — no joins, no business logic

{{
    config(
        materialized = 'incremental',
        unique_key   = 'order_id',
        on_schema_change = 'sync_all_columns',
        tags         = ['shopify', 'staging', 'daily'],
        cluster_by   = ['order_date']
    )
}}

WITH source AS (

    SELECT * FROM {{ source('shopify', 'orders') }}

    {% if is_incremental() %}
    WHERE _fivetran_synced > (SELECT MAX(_fivetran_synced) FROM {{ this }})
    {% endif %}

),

renamed AS (

    SELECT
        -- Primary key
        CAST(id AS VARCHAR)                         AS order_id,

        -- Foreign keys
        CAST(customer_id AS VARCHAR)                AS customer_id,

        -- Timestamps (Shopify returns UTC ISO-8601)
        TRY_TO_TIMESTAMP_NTZ(created_at)            AS created_at_utc,
        TRY_TO_TIMESTAMP_NTZ(updated_at)            AS updated_at_utc,
        TRY_TO_TIMESTAMP_NTZ(processed_at)          AS processed_at_utc,
        TRY_TO_TIMESTAMP_NTZ(cancelled_at)          AS cancelled_at_utc,
        TRY_TO_TIMESTAMP_NTZ(closed_at)             AS closed_at_utc,
        TRY_TO_DATE(created_at)                     AS order_date,

        -- Amounts (Shopify stores as strings)
        TRY_TO_DECIMAL(total_price, 18, 4)          AS order_total_amount,
        TRY_TO_DECIMAL(subtotal_price, 18, 4)       AS subtotal_amount,
        TRY_TO_DECIMAL(total_tax, 18, 4)            AS tax_amount,
        TRY_TO_DECIMAL(total_discounts, 18, 4)      AS discount_amount,
        TRY_TO_DECIMAL(total_shipping_price_set:shop_money:amount::STRING, 18, 4) AS shipping_amount,
        UPPER(TRIM(currency))                       AS currency_code,

        -- Status fields
        LOWER(TRIM(financial_status))               AS financial_status,
        LOWER(TRIM(fulfillment_status))             AS fulfillment_status,
        LOWER(TRIM(cancel_reason))                  AS cancel_reason,

        -- Flags
        CASE WHEN cancelled_at IS NOT NULL THEN TRUE ELSE FALSE END AS is_cancelled,
        CASE WHEN test = TRUE THEN TRUE ELSE FALSE END              AS is_test_order,
        COALESCE(CAST(confirmed AS BOOLEAN), FALSE)                 AS is_confirmed,

        -- Source channel
        LOWER(TRIM(source_name))                    AS source_channel,
        LOWER(TRIM(gateway))                        AS payment_gateway,

        -- Line item count
        CAST(PARSE_JSON(line_items):size AS INT)    AS line_item_count,

        -- Shipping address
        UPPER(TRIM(shipping_address:country_code::STRING))  AS ship_to_country,
        UPPER(TRIM(shipping_address:province_code::STRING)) AS ship_to_state,

        -- Metadata
        _fivetran_synced                            AS _fivetran_synced,
        CURRENT_TIMESTAMP()                         AS _dbt_loaded_at

    FROM source
    WHERE id IS NOT NULL
      AND COALESCE(test, FALSE) = FALSE       -- exclude test orders
      AND financial_status != 'pending'       -- exclude pending-only draft orders

)

SELECT * FROM renamed
