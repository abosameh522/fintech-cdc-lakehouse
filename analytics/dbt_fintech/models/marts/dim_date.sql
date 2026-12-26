WITH date_bounds AS (
    SELECT
        CAST(COALESCE(MIN(dt), CURRENT_DATE) - INTERVAL 7 DAY AS DATE) AS start_date,
        CAST(COALESCE(MAX(dt), CURRENT_DATE) + INTERVAL 7 DAY AS DATE) AS end_date
    FROM (
        SELECT CAST(event_time AS DATE) AS dt FROM {{ ref('stg_transactions') }}
        UNION ALL
        SELECT CAST(event_time AS DATE) AS dt FROM {{ ref('stg_ledger_entries') }}
        UNION ALL
        SELECT CAST(window_start AS DATE) AS dt FROM {{ ref('stg_fraud_alerts') }}
    ) all_dates
),
date_spine AS (
    SELECT
        CAST(UNNEST(GENERATE_SERIES(start_date, end_date, INTERVAL 1 DAY)) AS DATE) AS full_date
    FROM date_bounds
)
SELECT
    CAST(STRFTIME(full_date, '%Y%m%d') AS INTEGER)            AS date_key,
    full_date                                                 AS full_date,
    CAST(EXTRACT(YEAR FROM full_date) AS INTEGER)             AS year,
    CAST(EXTRACT(QUARTER FROM full_date) AS INTEGER)          AS quarter,
    CAST(EXTRACT(MONTH FROM full_date) AS INTEGER)            AS month,
    CAST(EXTRACT(DAY FROM full_date) AS INTEGER)              AS day,
    CAST(EXTRACT(ISODOW FROM full_date) AS INTEGER)           AS day_of_week,
    CAST(EXTRACT(ISODOW FROM full_date) IN (6, 7) AS BOOLEAN) AS is_weekend
FROM date_spine
ORDER BY full_date
