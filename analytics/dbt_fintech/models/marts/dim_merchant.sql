SELECT
    CAST(MD5(merchant_id) AS VARCHAR) AS merchant_key,
    merchant_id,
    merchant_name,
    mcc_code,
    country_code,
    risk_tier,
    created_at,
    updated_at
FROM {{ ref('stg_merchants') }}
