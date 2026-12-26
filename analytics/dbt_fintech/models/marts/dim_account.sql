SELECT
    CAST(MD5(account_id) AS VARCHAR)     AS account_key,
    account_id,
    customer_id,
    account_number,
    account_type,
    currency,
    status,
    CAST(credit_limit AS DECIMAL(18, 4)) AS credit_limit,
    created_at,
    updated_at
FROM {{ ref('stg_accounts') }}
