-- scd_type2.sql
-- Generic SCD Type 2 macro for dimension tables.
-- Usage: {{ scd_type2(source_model, unique_key, updated_at_col, tracked_columns) }}

{% macro scd_type2(
    source_model,
    unique_key,
    updated_at_col,
    tracked_columns,
    end_date_col='effective_end_date',
    start_date_col='effective_start_date',
    current_flag_col='is_current',
    high_date='9999-12-31'
) %}

WITH source AS (

    SELECT * FROM {{ source_model }}

),

target AS (

    SELECT * FROM {{ this }}
    WHERE {{ current_flag_col }} = TRUE

),

-- Identify changed records by comparing hash of tracked columns
changes AS (

    SELECT
        s.*,
        t.{{ unique_key }} AS existing_key,
        MD5(CONCAT_WS('||',
            {%- for col in tracked_columns %}
            COALESCE(CAST(s.{{ col }} AS VARCHAR), '__null__')
            {%- if not loop.last %},{% endif %}
            {%- endfor %}
        )) AS source_hash,
        MD5(CONCAT_WS('||',
            {%- for col in tracked_columns %}
            COALESCE(CAST(t.{{ col }} AS VARCHAR), '__null__')
            {%- if not loop.last %},{% endif %}
            {%- endfor %}
        )) AS target_hash
    FROM source s
    LEFT JOIN target t ON s.{{ unique_key }} = t.{{ unique_key }}

),

new_records AS (

    SELECT
        *,
        CURRENT_DATE()              AS {{ start_date_col }},
        '{{ high_date }}'::DATE     AS {{ end_date_col }},
        TRUE                        AS {{ current_flag_col }},
        CURRENT_TIMESTAMP()         AS _dbt_loaded_at
    FROM changes
    WHERE existing_key IS NULL              -- brand new records
       OR source_hash <> target_hash        -- changed records

),

expired_records AS (

    -- Close out changed records from target
    SELECT
        t.*,
        CURRENT_DATE() - 1          AS {{ end_date_col }},
        FALSE                       AS {{ current_flag_col }},
        CURRENT_TIMESTAMP()         AS _dbt_loaded_at
    FROM target t
    INNER JOIN changes c
        ON t.{{ unique_key }} = c.{{ unique_key }}
        AND c.source_hash <> c.target_hash

),

final AS (

    -- Unchanged current records
    SELECT * FROM target
    WHERE {{ unique_key }} NOT IN (SELECT existing_key FROM changes WHERE source_hash <> target_hash AND existing_key IS NOT NULL)

    UNION ALL

    SELECT * FROM new_records

    UNION ALL

    SELECT * FROM expired_records

)

SELECT * FROM final

{% endmacro %}
