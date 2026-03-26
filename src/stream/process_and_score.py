"""Streaming worker to enrich transactions with real-time fraud scoring."""

from __future__ import annotations

import asyncio
import json
import logging
import math
import time
from collections import defaultdict, deque
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

import httpx
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer

from src.common.config import InferenceConfig, KafkaConfig
from src.common.logging import configure_logging
from src.common.schemas import PredictResponse, RawTransaction

WINDOW_SECONDS = 600
DEDUP_TTL_SECONDS = 7200


def _haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Return Haversine distance in kilometers between two coordinates."""
    radius_km: float = 6371.0
    dlat: float = math.radians(lat2 - lat1)
    dlon: float = math.radians(lon2 - lon1)
    a: float = (
        math.sin(dlat / 2) ** 2
        + math.cos(math.radians(lat1))
        * math.cos(math.radians(lat2))
        * math.sin(dlon / 2) ** 2
    )
    c: float = 2 * math.atan2(math.sqrt(a), math.sqrt(1 - a))
    return radius_km * c


@dataclass
class CardEvent:
    """Minimal card event state used for windowed feature engineering."""

    ts_epoch: float
    amount: float
    latitude: float
    longitude: float


class FeatureStore:
    """In-memory, per-card state with TTL and 10-minute windows."""

    def __init__(self) -> None:
        self.events: dict[str, deque[CardEvent]] = defaultdict(deque)
        self.recent_txn_ids: dict[str, float] = {}

    def _prune(self, card_token: str, now_epoch: float) -> None:
        queue = self.events[card_token]
        while queue and now_epoch - queue[0].ts_epoch > WINDOW_SECONDS:
            queue.popleft()

    def _prune_dedup(self, now_epoch: float) -> None:
        stale = [txn_id for txn_id, ts in self.recent_txn_ids.items() if now_epoch - ts > DEDUP_TTL_SECONDS]
        for txn_id in stale:
            self.recent_txn_ids.pop(txn_id, None)

    def seen_txn(self, transaction_id: str, now_epoch: float) -> bool:
        """Check and register transaction ID for idempotent processing."""
        self._prune_dedup(now_epoch)
        if transaction_id in self.recent_txn_ids:
            return True
        self.recent_txn_ids[transaction_id] = now_epoch
        return False

    def extract_features(self, raw_txn: RawTransaction) -> dict[str, float | int]:
        """Compute features used by the inference API for a single event."""
        now_epoch = raw_txn.timestamp.timestamp()
        card_token = raw_txn.card_number_token

        self._prune(card_token, now_epoch)
        queue = self.events[card_token]

        txn_count_10m = len(queue)
        avg_amount_10m = float(sum(item.amount for item in queue) / txn_count_10m) if txn_count_10m else raw_txn.amount

        velocity_kmh = 0.0
        seconds_since_last_txn = 999999.0
        if queue:
            prev = queue[-1]
            seconds_since_last_txn = max(now_epoch - prev.ts_epoch, 1.0)
            dist_km = _haversine_km(prev.latitude, prev.longitude, raw_txn.latitude, raw_txn.longitude)
            velocity_kmh = dist_km / (seconds_since_last_txn / 3600.0)

        merchant_risk_score = 0.9 if raw_txn.anomaly_type and raw_txn.anomaly_type != "none" else 0.2

        queue.append(
            CardEvent(
                ts_epoch=now_epoch,
                amount=raw_txn.amount,
                latitude=raw_txn.latitude,
                longitude=raw_txn.longitude,
            )
        )

        return {
            "amount": raw_txn.amount,
            "transaction_count_10m": txn_count_10m,
            "avg_amount_10m": avg_amount_10m,
            "velocity_kmh": velocity_kmh,
            "seconds_since_last_txn": seconds_since_last_txn,
            "merchant_risk_score": merchant_risk_score,
        }


async def run_worker() -> None:
    """Consume raw events, score via API, and publish enriched events."""
    configure_logging("stream-worker")
    log = logging.getLogger(__name__)

    kafka_cfg = KafkaConfig()
    infer_cfg = InferenceConfig()
    store = FeatureStore()

    consumer = AIOKafkaConsumer(
        kafka_cfg.raw_topic,
        bootstrap_servers=kafka_cfg.bootstrap_servers,
        group_id="fraud-stream-worker",
        enable_auto_commit=False,
        auto_offset_reset="latest",
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
    )
    producer = AIOKafkaProducer(
        bootstrap_servers=kafka_cfg.bootstrap_servers,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks="all",
    )

    timeout_seconds = max(infer_cfg.predict_timeout_ms / 1000.0, 0.05)
    async with httpx.AsyncClient(timeout=timeout_seconds) as http_client:
        await consumer.start()
        await producer.start()
        log.info("Worker started: %s -> %s", kafka_cfg.raw_topic, kafka_cfg.enriched_topic)

        try:
            async for message in consumer:
                process_started = time.perf_counter()
                now_epoch = time.time()

                try:
                    raw = RawTransaction.model_validate(message.value)
                except Exception as exc:  # noqa: BLE001
                    log.error("Schema validation failed: %s", exc)
                    await consumer.commit()
                    continue

                if store.seen_txn(raw.transaction_id, now_epoch):
                    await consumer.commit()
                    continue

                features = store.extract_features(raw)
                api_latency_ms = 0.0
                prediction = PredictResponse(fraud_probability=0.0, is_fraud_suspected=False)

                try:
                    request_started = time.perf_counter()
                    response = await http_client.post(infer_cfg.predict_api_url, json=features)
                    response.raise_for_status()
                    api_latency_ms = (time.perf_counter() - request_started) * 1000.0
                    prediction = PredictResponse.model_validate(response.json())
                except Exception as exc:  # noqa: BLE001
                    log.error("Predict API failure for tx=%s: %s", raw.transaction_id, exc)

                enriched = raw.model_dump(mode="json")
                enriched.update(
                    {
                        "fraud_probability": prediction.fraud_probability,
                        "is_fraud_suspected": prediction.is_fraud_suspected,
                        "latency_ms": round((time.perf_counter() - process_started) * 1000.0, 3),
                        "model_api_latency_ms": round(api_latency_ms, 3),
                        "processed_at": datetime.now(timezone.utc).isoformat(),
                    }
                )

                await producer.send_and_wait(kafka_cfg.enriched_topic, enriched)
                await consumer.commit()
        except asyncio.CancelledError:
            log.info("Worker cancellation requested")
            raise
        finally:
            await producer.stop()
            await consumer.stop()


if __name__ == "__main__":
    asyncio.run(run_worker())
