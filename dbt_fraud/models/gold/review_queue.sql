{{ config(materialized='view') }}

SELECT
    transaction_id,
    card_number_token,
    amount,
    merchant_id,
    merchant_category_code,
    transaction_ts,
    anomaly_type,
    fraud_probability,
    latency_ms,
    model_api_latency_ms,
    processed_at
FROM {{ ref('stg_transactions') }}
WHERE is_fraud_suspected = TRUE
