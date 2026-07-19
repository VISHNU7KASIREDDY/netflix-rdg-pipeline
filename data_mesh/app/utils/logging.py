"""
app/utils/logging.py
====================
Structlog configuration for the Data Mesh service.

Two render modes:
  • 'json'    — machine-readable JSON lines (production, feeds ELK / Loki)
  • 'console' — human-readable colored output (local development)

Netflix equivalent
------------------
Netflix ships logs via a sidecar agent (LogStash / Filebeat) to Elasticsearch.
Every log line is a JSON object with standard fields: timestamp, level,
service, host, trace_id, and the message payload.  We mirror that structure
here using structlog processors.

Usage
-----
    from app.utils.logging import get_logger

    log = get_logger(__name__)
    log.info("record_processed", record_id="123", latency_ms=4.2)
"""

from __future__ import annotations

import logging
import sys
from typing import Any

import structlog


def configure_logging(log_level: str = "INFO", log_format: str = "json") -> None:
    """
    Configure structlog and the stdlib root logger.

    Call this once at application startup (in main.py lifespan).

    Parameters
    ----------
    log_level:
        One of DEBUG / INFO / WARNING / ERROR / CRITICAL.
    log_format:
        'json' for structured JSON output.
        'console' for pretty-printed colored output.
    """
    level = getattr(logging, log_level.upper(), logging.INFO)

    # ── Shared processors (always applied) ───────────────────────────────────
    shared_processors: list[Any] = [
        structlog.contextvars.merge_contextvars,          # thread-local context
        structlog.stdlib.add_log_level,
        structlog.stdlib.add_logger_name,
        structlog.processors.TimeStamper(fmt="iso"),      # ISO-8601 timestamp
        structlog.processors.StackInfoRenderer(),
        structlog.processors.format_exc_info,
        # Add a 'service' field to every log line
        _add_service_name,
    ]

    # ── Renderer depends on format ────────────────────────────────────────────
    if log_format == "json":
        renderer = structlog.processors.JSONRenderer()
    else:
        renderer = structlog.dev.ConsoleRenderer(colors=True)

    structlog.configure(
        processors=[
            *shared_processors,
            structlog.stdlib.ProcessorFormatter.wrap_for_formatter,
        ],
        wrapper_class=structlog.make_filtering_bound_logger(level),
        context_class=dict,
        logger_factory=structlog.stdlib.LoggerFactory(),
        cache_logger_on_first_use=True,
    )

    # ── Route stdlib logging through structlog ────────────────────────────────
    formatter = structlog.stdlib.ProcessorFormatter(
        foreign_pre_chain=shared_processors,
        processors=[
            structlog.stdlib.ProcessorFormatter.remove_processors_meta,
            renderer,
        ],
    )

    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(formatter)

    root_logger = logging.getLogger()
    root_logger.handlers.clear()
    root_logger.addHandler(handler)
    root_logger.setLevel(level)

    # Silence noisy third-party loggers
    for noisy in ("aiokafka", "neo4j", "urllib3", "asyncio"):
        logging.getLogger(noisy).setLevel(logging.WARNING)


def _add_service_name(
    logger: Any,          # noqa: ARG001
    method_name: str,     # noqa: ARG001
    event_dict: dict[str, Any],
) -> dict[str, Any]:
    """Inject a constant 'service' field into every log event."""
    event_dict.setdefault("service", "netflix-rdg-data-mesh")
    return event_dict


def get_logger(name: str) -> structlog.stdlib.BoundLogger:
    """
    Return a structlog BoundLogger.

    Wrap every log call with `structlog.contextvars.bind_contextvars(...)` to
    add request-scoped fields (e.g. record_id, partition) that appear in all
    subsequent log lines within that async task.
    """
    return structlog.get_logger(name)
