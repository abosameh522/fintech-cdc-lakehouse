SELECT
    t.transaction_id,
    a.account_key,
    m.merchant_key,
    CAST(STRFTIME(CAST(t.event_time AS DATE), '%Y%m%d') AS INTEGER) AS date_key,
    t.account_id,
    t.merchant_id,
    t.transaction_type,
    t.status,
    CAST(t.amount AS DECIMAL(18, 4))                                AS amount,
    CAST(t.fee_amount AS DECIMAL(18, 4))                            AS fee_amount,
    CAST(t.amount - t.fee_amount AS DECIMAL(18, 4))                 AS net_amount,
    t.currency,
    t.event_time,
    CAST(
        EXISTS (
            SELECT 1
            FROM {{ ref('stg_fraud_alerts') }} fa
            WHERE fa.account_id = t.account_id
              AND t.event_time >= fa.window_start
              AND t.event_time < fa.window_end
        ) AS BOOLEAN
    )                                                               AS is_fraud_flagged
FROM {{ ref('stg_transactions') }} t
LEFT JOIN {{ ref('dim_account') }} a
    ON t.account_id = a.account_id
LEFT JOIN {{ ref('dim_merchant') }} m
    ON t.merchant_id = m.merchant_id
