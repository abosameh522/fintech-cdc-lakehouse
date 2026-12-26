SELECT
    CAST(merchant_id AS VARCHAR)         AS merchant_id,
    CAST(merchant_name AS VARCHAR)       AS merchant_name,
    TRIM(CAST(mcc_code AS VARCHAR))      AS mcc_code,
    UPPER(TRIM(CAST(country_code AS VARCHAR))) AS country_code,
    UPPER(TRIM(CAST(risk_tier AS VARCHAR)))    AS risk_tier,
    CAST(created_at AS TIMESTAMP)        AS created_at,
    CAST(updated_at AS TIMESTAMP)        AS updated_at,
    CAST(cdc_op AS VARCHAR)              AS cdc_op,
    CAST(cdc_ts_ms AS BIGINT)            AS cdc_ts_ms,
    CAST(processed_at AS TIMESTAMP)      AS processed_at
FROM {{ source('iceberg_src', 'silver_merchants') }}
WHERE cdc_op <> 'd'
