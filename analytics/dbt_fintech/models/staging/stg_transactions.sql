SELECT
    CAST(transaction_id AS VARCHAR)            AS transaction_id,
    CAST(account_id AS VARCHAR)                AS account_id,
    CAST(merchant_id AS VARCHAR)               AS merchant_id,
    UPPER(TRIM(CAST(transaction_type AS VARCHAR))) AS transaction_type,
    UPPER(TRIM(CAST(status AS VARCHAR)))       AS status,
    CAST(amount AS DECIMAL(18, 4))             AS amount,
    CAST(fee_amount AS DECIMAL(18, 4))         AS fee_amount,
    UPPER(TRIM(CAST(currency AS VARCHAR)))     AS currency,
    CAST(event_time AS TIMESTAMP)              AS event_time,
    CAST(created_at AS TIMESTAMP)              AS created_at,
    CAST(updated_at AS TIMESTAMP)              AS updated_at,
    CAST(cdc_op AS VARCHAR)                    AS cdc_op,
    CAST(cdc_ts_ms AS BIGINT)                  AS cdc_ts_ms,
    CAST(processed_at AS TIMESTAMP)            AS processed_at
FROM {{ source('iceberg_src', 'silver_transactions') }}
WHERE cdc_op <> 'd'
