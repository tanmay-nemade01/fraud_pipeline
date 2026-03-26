"""Configuration helpers for the fraud detection pipeline."""

from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class KafkaConfig:
    """Kafka configuration for producers and consumers."""

    bootstrap_servers: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    raw_topic: str = os.getenv("RAW_TOPIC", "raw_transactions")
    enriched_topic: str = os.getenv("ENRICHED_TOPIC", "enriched_transactions")


@dataclass(frozen=True)
class SimulatorConfig:
    """Data simulation runtime settings."""

    messages_per_second: int = int(os.getenv("SIMULATOR_MESSAGES_PER_SECOND", "20"))
    card_pool_size: int = int(os.getenv("SIMULATOR_CARD_POOL_SIZE", "500"))


@dataclass(frozen=True)
class InferenceConfig:
    """Inference service settings for stream worker."""

    predict_api_url: str = os.getenv("PREDICT_API_URL", "http://localhost:8000/predict")
    predict_timeout_ms: int = int(os.getenv("PREDICT_TIMEOUT_MS", "120"))


@dataclass(frozen=True)
class TrainingConfig:
    """Training settings for model building."""

    data_path: str = os.getenv("TRAINING_DATA_PATH", "data/creditcard.csv")
    model_output_path: str = os.getenv("MODEL_OUTPUT_PATH", "artifacts/fraud_model.joblib")
