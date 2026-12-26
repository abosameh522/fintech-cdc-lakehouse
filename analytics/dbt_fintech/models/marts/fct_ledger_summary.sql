WITH aggregated AS (
    SELECT
        CAST(STRFTIME(CAST(l.event_time AS DATE), '%Y%m%d') AS INTEGER) AS date_key,
        a.account_key,
        l.account_id,
        l.currency,
        CAST(
            COALESCE(
                SUM(
                    CASE
                        WHEN l.entry_type = 'DEBIT' THEN l.amount
                        ELSE CAST(0 AS DECIMAL(18, 4))
                    END
                ),
                0
            ) AS DECIMAL(18, 4)
        ) AS total_debit,
        CAST(
            COALESCE(
                SUM(
                    CASE
                        WHEN l.entry_type = 'CREDIT' THEN l.amount
                        ELSE CAST(0 AS DECIMAL(18, 4))
                    END
                ),
                0
            ) AS DECIMAL(18, 4)
        ) AS total_credit,
        CAST(COUNT(*) AS BIGINT) AS entry_count
    FROM {{ ref('stg_ledger_entries') }} l
    LEFT JOIN {{ ref('dim_account') }} a
        ON l.account_id = a.account_id
    GROUP BY 1, 2, 3, 4
)
SELECT
    date_key,
    account_key,
    account_id,
    currency,
    total_debit,
    total_credit,
    CAST(total_debit - total_credit AS DECIMAL(18, 4)) AS net_ledger_delta,
    entry_count
FROM aggregated
