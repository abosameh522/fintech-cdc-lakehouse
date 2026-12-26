SELECT
    CAST(alert_id AS VARCHAR)                    AS alert_id,
    CAST(account_id AS VARCHAR)                  AS account_id,
    CAST(window_start AS TIMESTAMP)              AS window_start,
    CAST(window_end AS TIMESTAMP)                AS window_end,
    CAST(txn_count AS BIGINT)                    AS txn_count,
    CAST(window_total_amount AS DECIMAL(18, 4))  AS window_total_amount,
    CAST(max_single_amount AS DECIMAL(18, 4))    AS max_single_amount,
    UPPER(TRIM(CAST(alert_type AS VARCHAR)))     AS alert_type,
    UPPER(TRIM(CAST(severity AS VARCHAR)))       AS severity,
    CAST(detected_at AS TIMESTAMP)               AS detected_at
FROM {{ source('iceberg_src', 'silver_fraud_alerts') }}
