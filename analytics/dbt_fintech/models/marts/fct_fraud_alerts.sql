SELECT
    fa.alert_id,
    a.account_key,
    fa.account_id,
    fa.window_start,
    fa.window_end,
    CAST(fa.txn_count AS BIGINT)                      AS txn_count,
    CAST(fa.window_total_amount AS DECIMAL(18, 4))    AS window_total_amount,
    CAST(fa.max_single_amount AS DECIMAL(18, 4))      AS max_single_amount,
    fa.alert_type,
    fa.severity,
    fa.detected_at
FROM {{ ref('stg_fraud_alerts') }} fa
LEFT JOIN {{ ref('dim_account') }} a
    ON fa.account_id = a.account_id
