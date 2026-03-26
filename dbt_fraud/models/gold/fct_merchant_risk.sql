{{ config(materialized='table') }}

SELECT
    merchant_id,
    merchant_category_code,
    COUNT(*) AS txn_count,
    SUM(CASE WHEN is_fraud_suspected THEN 1 ELSE 0 END) AS suspected_fraud_count,
    AVG(fraud_probability) AS avg_fraud_probability,
    MAX(processed_at) AS latest_activity_at
FROM {{ ref('stg_transactions') }}
GROUP BY 1, 2
