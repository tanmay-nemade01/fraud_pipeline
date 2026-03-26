"""Shared data schemas for simulator, stream, and API layers."""

from __future__ import annotations

from datetime import datetime
from typing import Literal, Optional

from pydantic import BaseModel, ConfigDict, Field


class RawTransaction(BaseModel):
    """Incoming transaction shape emitted to Kafka raw topic."""

    model_config = ConfigDict(extra="forbid")

    transaction_id: str
    card_number_token: str
    amount: float = Field(ge=0)
    merchant_id: str
    merchant_category_code: str
    latitude: float
    longitude: float
    timestamp: datetime
    anomaly_type: Optional[Literal["none", "impossible_travel", "high_value_spike"]] = "none"


class PredictRequest(BaseModel):
    """Feature payload accepted by the fraud model API."""

    model_config = ConfigDict(extra="forbid")

    amount: float
    transaction_count_10m: int
    avg_amount_10m: float
    velocity_kmh: float
    seconds_since_last_txn: float
    merchant_risk_score: float


class PredictResponse(BaseModel):
    """Prediction payload returned by the fraud model API."""

    fraud_probability: float
    is_fraud_suspected: bool
