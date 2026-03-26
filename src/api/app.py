"""FastAPI microservice for low-latency fraud inference."""

from __future__ import annotations

import logging
import time
from pathlib import Path
from typing import Any

import joblib
import numpy as np
from fastapi import FastAPI, HTTPException

from src.common.config import TrainingConfig
from src.common.logging import configure_logging
from src.common.schemas import PredictRequest, PredictResponse

app = FastAPI(title="Fraud Scoring API", version="1.0.0")

MODEL_BUNDLE: dict[str, Any] | None = None


@app.on_event("startup")
def startup_event() -> None:
    """Load model artifact at startup to avoid per-request overhead."""
    global MODEL_BUNDLE
    configure_logging("api")
    log = logging.getLogger(__name__)

    cfg = TrainingConfig()
    model_path = Path(cfg.model_output_path)
    if not model_path.exists():
        raise RuntimeError(f"Model artifact not found at {model_path}. Run training first.")

    MODEL_BUNDLE = joblib.load(model_path)
    log.info("Loaded model from %s", model_path)


@app.get("/health")
def health() -> dict[str, str]:
    """Return service health status."""
    return {"status": "ok"}


@app.post("/predict", response_model=PredictResponse)
def predict(payload: PredictRequest) -> PredictResponse:
    """Predict fraud probability and binary suspicion flag."""
    if MODEL_BUNDLE is None:
        raise HTTPException(status_code=503, detail="Model is not loaded")

    model = MODEL_BUNDLE["model"]
    threshold = float(MODEL_BUNDLE.get("threshold", 0.5))

    request_started = time.perf_counter()

    feature_vector = np.array(
        [
            payload.amount,
            float(payload.transaction_count_10m),
            payload.avg_amount_10m,
            payload.velocity_kmh,
            payload.seconds_since_last_txn,
            payload.merchant_risk_score,
        ],
        dtype=np.float32,
    ).reshape(1, -1)

    try:
        fraud_probability = float(model.predict_proba(feature_vector)[0][1])
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(status_code=500, detail=f"Inference failure: {exc}") from exc

    elapsed_ms = (time.perf_counter() - request_started) * 1000.0
    logging.getLogger(__name__).debug("Inference latency_ms=%.2f", elapsed_ms)

    return PredictResponse(
        fraud_probability=fraud_probability,
        is_fraud_suspected=fraud_probability >= threshold,
    )
