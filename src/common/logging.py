"""Logging utilities for all fraud pipeline services."""

from __future__ import annotations

import logging


def configure_logging(service_name: str) -> None:
    """Configure a consistent logging format for a named service.

    Args:
        service_name: Logical name of the current running service.
    """
    logging.basicConfig(
        level=logging.INFO,
        format=f"%(asctime)s | {service_name} | %(levelname)s | %(message)s",
    )
