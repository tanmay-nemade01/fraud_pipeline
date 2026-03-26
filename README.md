# Real-Time Credit Card Fraud Detection Pipeline

Production-ready reference implementation for BFSI fraud detection with streaming ingestion, online feature computation, low-latency model inference, and warehouse analytics.

## Architecture

1. **Producer (`raw_transactions`)**
   - `src/producer/simulate_transactions.py`
   - Emits realistic JSON transactions (10-50 msg/s configurable), tokenized card IDs, and fraud-like anomalies.

2. **Model Training + API**
   - `src/ml/train.py` trains XGBoost with SMOTE and saves `artifacts/fraud_model.joblib`
   - `src/api/app.py` serves `/predict` over FastAPI and returns:
     - `fraud_probability`
     - `is_fraud_suspected`

3. **Streaming Inference (`enriched_transactions`)**
   - `src/stream/process_and_score.py`
   - Consumes raw topic, calculates rolling features (10-min card window), calls model API asynchronously, appends predictions and latency, republishes enriched events.

4. **Warehouse + dbt**
   - `warehouse/snowflake_setup.sql` sets stage, pipe, Bronze raw table
   - `dbt_fraud/models/silver/stg_transactions.sql` parses VARIANT into typed columns (incremental + merge + unique key)
   - Gold models:
     - `fct_merchant_risk`
     - `review_queue`

## Idempotency and Reliability

- Stream worker de-duplicates by `transaction_id` with a TTL in-memory index.
- Kafka consumer commits offsets **after** publish to enriched topic.
- dbt Silver model enforces `unique_key='transaction_id'` and `incremental_strategy='merge'`.
- Snowflake Bronze persists immutable raw payload for audit and replay.

## Latency Strategy

- Async HTTP scoring with pooled client (`httpx.AsyncClient`)
- Model preloaded at API startup (no per-request disk I/O)
- Lightweight feature engineering in memory
- End-to-end latency captured in `latency_ms`; model call in `model_api_latency_ms`

## Setup

1. Create and activate a Python environment.
2. Install dependencies from `fraud_pipeline/requirements.txt`.
3. Copy `fraud_pipeline/.env.example` to your `.env` and set values.
4. Start Redpanda (optional local stack): `docker compose -f fraud_pipeline/docker-compose.yml up -d`

## Run Order

1. Train model:
   - `python -m src.ml.train`
2. Start inference API:
   - `uvicorn src.api.app:app --host 0.0.0.0 --port 8000`
3. Start stream worker:
   - `python -m src.stream.process_and_score`
4. Start transaction simulator:
   - `python -m src.producer.simulate_transactions`

> Run commands from the `fraud_pipeline` directory so module imports resolve correctly.

## Snowflake and dbt

- Apply `warehouse/snowflake_setup.sql` in Snowflake (replace storage URL placeholders).
- Configure connector using `warehouse/snowflake_sink_connector.json`.
- Copy `dbt_fraud/profiles.yml.example` into your dbt profiles location.
- Execute dbt:
  - `dbt run --project-dir dbt_fraud`
  - `dbt test --project-dir dbt_fraud`

## Input/Output Contract

### Raw input (`raw_transactions`)

```json
{
  "transaction_id": "uuid",
  "card_number_token": "tokenized_hash",
  "amount": 152.75,
  "merchant_id": "m_1234",
  "merchant_category_code": "5411",
  "latitude": 40.7128,
  "longitude": -74.0060,
  "timestamp": "2026-03-26T10:00:00+00:00",
  "anomaly_type": "none"
}
```

### Enriched output (`enriched_transactions`)

Contains all raw fields plus:
- `fraud_probability`
- `is_fraud_suspected`
- `latency_ms`
- `model_api_latency_ms`
- `processed_at`

## Enterprise Notes

- Code includes docstrings and type hints.
- Tokenized card identifiers avoid plaintext PAN handling.
- Bronze storage preserves original payload and metadata for compliance/audit.
- Add mTLS, authN/authZ, and secrets manager integration for production hardening.
