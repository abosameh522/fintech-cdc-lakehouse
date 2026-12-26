SELECT
    CAST(ledger_entry_id AS VARCHAR)       AS ledger_entry_id,
    CAST(transaction_id AS VARCHAR)        AS transaction_id,
    CAST(account_id AS VARCHAR)            AS account_id,
    UPPER(TRIM(CAST(entry_type AS VARCHAR))) AS entry_type,
    CAST(amount AS DECIMAL(18, 4))         AS amount,
    UPPER(TRIM(CAST(currency AS VARCHAR))) AS currency,
    CAST(event_time AS TIMESTAMP)          AS event_time,
    CAST(created_at AS TIMESTAMP)          AS created_at,
    CAST(cdc_op AS VARCHAR)                AS cdc_op,
    CAST(processed_at AS TIMESTAMP)        AS processed_at
FROM {{ source('iceberg_src', 'silver_ledger_entries') }}
WHERE cdc_op <> 'd'
