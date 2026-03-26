"""Kafka producer that emits realistic and anomalous card transactions."""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import math
import random
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from aiokafka import AIOKafkaProducer
from faker import Faker

from src.common.config import KafkaConfig, SimulatorConfig
from src.common.logging import configure_logging


def _haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Return Haversine distance in kilometers between two geo points."""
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
class CardState:
    """Track last transaction location and amount for anomaly injection."""

    last_ts_epoch: float
    last_latitude: float
    last_longitude: float
    last_amount: float


class TransactionSimulator:
    """Simulate realistic card transactions with controlled anomaly injection."""

    def __init__(self, cfg: SimulatorConfig) -> None:
        self.cfg = cfg
        self.faker = Faker()
        self.card_tokens = [self._tokenize_card(self.faker.credit_card_number()) for _ in range(cfg.card_pool_size)]
        self.state_by_card: dict[str, CardState] = {}

    @staticmethod
    def _tokenize_card(card_number: str) -> str:
        """Tokenize card number via SHA256 for PII-safe payloads."""
        return hashlib.sha256(card_number.encode("utf-8")).hexdigest()[:20]

    def _base_record(self, card_token: str) -> dict[str, Any]:
        """Generate a baseline transaction payload."""
        return {
            "transaction_id": str(uuid.uuid4()),
            "card_number_token": card_token,
            "amount": round(random.uniform(5.0, 250.0), 2),
            "merchant_id": f"m_{self.faker.random_int(min=1000, max=9999)}",
            "merchant_category_code": str(self.faker.random_int(min=1000, max=9999)),
            "latitude": float(self.faker.latitude()),
            "longitude": float(self.faker.longitude()),
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "anomaly_type": "none",
        }

    def _inject_anomaly(self, payload: dict[str, Any]) -> dict[str, Any]:
        """Inject high-value spikes and impossible travel in a probabilistic manner."""
        card_token = payload["card_number_token"]
        now_epoch = time.time()
        existing = self.state_by_card.get(card_token)

        random_draw = random.random()
        if random_draw < 0.03:
            payload["amount"] = round(random.uniform(1500.0, 7500.0), 2)
            payload["anomaly_type"] = "high_value_spike"
        elif random_draw < 0.06 and existing is not None:
            # Force a location jump within a tiny timespan to emulate impossible travel.
            payload["latitude"] = round(random.uniform(-80.0, 80.0), 6)
            payload["longitude"] = round(random.uniform(-170.0, 170.0), 6)
            payload["timestamp"] = datetime.fromtimestamp(now_epoch + 15, tz=timezone.utc).isoformat()

            distance_km = _haversine_km(
                existing.last_latitude,
                existing.last_longitude,
                payload["latitude"],
                payload["longitude"],
            )
            delta_hours = max((now_epoch + 15 - existing.last_ts_epoch) / 3600.0, 0.0001)
            if distance_km / delta_hours > 1000:
                payload["anomaly_type"] = "impossible_travel"

        self.state_by_card[card_token] = CardState(
            last_ts_epoch=now_epoch,
            last_latitude=payload["latitude"],
            last_longitude=payload["longitude"],
            last_amount=payload["amount"],
        )
        return payload

    def generate(self) -> dict[str, Any]:
        """Generate one transaction record."""
        card_token = random.choice(self.card_tokens)
        payload = self._base_record(card_token)
        return self._inject_anomaly(payload)


async def run_producer() -> None:
    """Run the async producer loop publishing 10-50+ messages per second."""
    configure_logging("producer")
    log = logging.getLogger(__name__)

    kafka_cfg = KafkaConfig()
    sim_cfg = SimulatorConfig()

    producer = AIOKafkaProducer(
        bootstrap_servers=kafka_cfg.bootstrap_servers,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks="all",
    )
    simulator = TransactionSimulator(sim_cfg)

    interval_seconds = max(1.0 / max(sim_cfg.messages_per_second, 1), 0.001)
    log.info("Starting producer on topic=%s at ~%s msg/s", kafka_cfg.raw_topic, sim_cfg.messages_per_second)

    await producer.start()
    try:
        while True:
            payload = simulator.generate()
            await producer.send_and_wait(kafka_cfg.raw_topic, payload)
            await asyncio.sleep(interval_seconds)
    except asyncio.CancelledError:
        log.info("Producer cancelled")
        raise
    finally:
        await producer.stop()


if __name__ == "__main__":
    asyncio.run(run_producer())
