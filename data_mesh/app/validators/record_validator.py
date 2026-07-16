"""
app/validators/record_validator.py
===================================
Validation layer between the Kafka consumer and the router.

Responsibility
--------------
• Parse raw JSON bytes / dict into a strongly-typed GraphRecord.
• Return a structured ValidationResult so the consumer knows exactly
  what happened without catching exceptions itself.
• Never discard messages silently — invalid payloads go to the
  ``graph-records-invalid`` topic via the InvalidPublisher.

Design
------
The consumer calls:

    result = await validate(raw_dict)
    if not result.is_valid:
        await invalid_publisher.publish(raw_bytes, result.error_summary)
        return                                # commit offset, move on

This keeps all validation logic outside the consumer loop.

Netflix equivalent
------------------
Netflix's RDG pipeline runs an Avro schema registry check before any
processing.  Invalid messages (wrong schema, missing required fields)
are routed to a "sick bay" topic for manual inspection / replay.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from pydantic import TypeAdapter, ValidationError

from app.metrics.prometheus_metrics import invalid_messages_total
from app.schemas.graph_record import GraphRecord
from app.utils.logging import get_logger

log = get_logger(__name__)

# Build the TypeAdapter once at module import — Pydantic v2 caches the
# generated validators internally, so this is both correct and efficient.
_GRAPH_RECORD_ADAPTER: TypeAdapter[GraphRecord] = TypeAdapter(GraphRecord)


@dataclass(slots=True)
class ValidationResult:
    """
    Outcome of validating a single Kafka message.

    Attributes
    ----------
    is_valid:
        True  → ``record`` is populated, ``errors`` is empty.
        False → ``record`` is None, ``errors`` contains Pydantic error dicts.
    record:
        The parsed GraphRecord on success; None on failure.
    errors:
        List of Pydantic error dicts on failure; empty list on success.
    error_summary:
        Human-readable one-liner for logging / DLQ headers.
    """

    is_valid: bool
    record: GraphRecord | None = None
    errors: list[dict[str, Any]] = field(default_factory=list)
    error_summary: str = ""


async def validate(raw: dict[str, Any]) -> ValidationResult:
    """
    Parse and validate a raw dict from Kafka into a GraphRecord.

    Parameters
    ----------
    raw:
        The deserialized JSON dict from the Kafka message value.

    Returns
    -------
    ValidationResult:
        Always returns — never raises.  The consumer inspects ``is_valid``
        to decide whether to route normally or publish to the invalid topic.
    """
    try:
        record = _GRAPH_RECORD_ADAPTER.validate_python(raw)
        log.debug(
            "record_validated",
            record_id=record.record_id,
            record_type=record.type,
        )
        return ValidationResult(is_valid=True, record=record)

    except ValidationError as exc:
        errors = exc.errors(include_url=False)
        # Use the first error location as a low-cardinality metric label
        first_loc = ".".join(str(p) for p in errors[0]["loc"]) if errors else "unknown"
        summary = f"{len(errors)} validation error(s): {errors[0]['msg']}"

        log.warning(
            "record_validation_failed",
            error_count=len(errors),
            first_error_location=first_loc,
            first_error_message=errors[0]["msg"] if errors else "unknown",
            raw_type=raw.get("type", "MISSING"),
        )

        invalid_messages_total.labels(validation_error=first_loc).inc()

        return ValidationResult(
            is_valid=False,
            errors=errors,
            error_summary=summary,
        )

    except Exception as exc:  # noqa: BLE001
        # Catch unexpected errors (e.g. the input is not a dict)
        summary = f"Unexpected validation error: {type(exc).__name__}: {exc}"
        log.error("record_validation_unexpected_error", error=summary, exc_info=True)
        invalid_messages_total.labels(validation_error="unexpected").inc()
        return ValidationResult(is_valid=False, error_summary=summary)
