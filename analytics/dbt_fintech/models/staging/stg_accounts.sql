SELECT
    CAST(account_id AS VARCHAR)          AS account_id,
    CAST(customer_id AS VARCHAR)         AS customer_id,
    CAST(account_number AS VARCHAR)      AS account_number,
    UPPER(TRIM(CAST(account_type AS VARCHAR))) AS account_type,
    UPPER(TRIM(CAST(currency AS VARCHAR)))     AS currency,
    UPPER(TRIM(CAST(status AS VARCHAR)))       AS status,
    CAST(credit_limit AS DECIMAL(18, 4)) AS credit_limit,
    CAST(created_at AS TIMESTAMP)        AS created_at,
    CAST(updated_at AS TIMESTAMP)        AS updated_at,
    CAST(cdc_op AS VARCHAR)              AS cdc_op,
    CAST(cdc_ts_ms AS BIGINT)            AS cdc_ts_ms,
    CAST(processed_at AS TIMESTAMP)      AS processed_at
FROM {{ source('iceberg_src', 'silver_accounts') }}
WHERE cdc_op <> 'd'
