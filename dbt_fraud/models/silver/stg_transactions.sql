{{
  config(
    materialized='incremental',
    unique_key='transaction_id',
    incremental_strategy='merge',
    on_schema_change='append_new_columns'
  )
}}

WITH src AS (
    SELECT
        payload
    FROM {{ source('raw', 'RAW_TXNS_VARIANT') }}
    {% if is_incremental() %}
      WHERE payload:processed_at::timestamp_ntz > (
        SELECT COALESCE(MAX(processed_at), '1970-01-01'::timestamp_ntz) FROM {{ this }}
      )
    {% endif %}
),
parsed AS (
    SELECT
        payload:transaction_id::string AS transaction_id,
        payload:card_number_token::string AS card_number_token,
        payload:amount::float AS amount,
        payload:merchant_id::string AS merchant_id,
        payload:merchant_category_code::string AS merchant_category_code,
        payload:latitude::float AS latitude,
        payload:longitude::float AS longitude,
        payload:timestamp::timestamp_ntz AS transaction_ts,
        payload:anomaly_type::string AS anomaly_type,
        payload:fraud_probability::float AS fraud_probability,
        payload:is_fraud_suspected::boolean AS is_fraud_suspected,
        payload:latency_ms::float AS latency_ms,
        payload:model_api_latency_ms::float AS model_api_latency_ms,
        payload:processed_at::timestamp_ntz AS processed_at
    FROM src
)
SELECT *
FROM parsed
WHERE transaction_id IS NOT NULL
