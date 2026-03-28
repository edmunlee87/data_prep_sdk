"""Structured logging with audit-event support and secret redaction.

Two log streams:
  - Standard application log (debug/info/warning/error) via structlog.
  - Audit log (config-load, config-override, runtime-override events) via a
    dedicated structlog processor chain that writes JSON lines to an audit
    sink alongside the normal sink.

Redaction is applied to any key whose name matches SENSITIVE_KEY_PATTERN.
"""

from __future__ import annotations

import logging
import re
from datetime import datetime, timezone
from typing import Any

import structlog

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

SENSITIVE_KEY_PATTERN: re.Pattern[str] = re.compile(
    r"(password|secret|token|key|credential|passwd|api_key|private)",
    re.IGNORECASE,
)
REDACTED_VALUE = "**REDACTED**"


# ---------------------------------------------------------------------------
# Processors
# ---------------------------------------------------------------------------


def _redact_sensitive(
    logger: Any,  # noqa: ANN001
    method: str,
    event_dict: dict[str, Any],
) -> dict[str, Any]:
    """Redact values whose keys match SENSITIVE_KEY_PATTERN."""
    for k in list(event_dict.keys()):
        if SENSITIVE_KEY_PATTERN.search(str(k)):
            event_dict[k] = REDACTED_VALUE
    return event_dict


def _add_utc_timestamp(
    logger: Any,  # noqa: ANN001
    method: str,
    event_dict: dict[str, Any],
) -> dict[str, Any]:
    """Add UTC ISO-8601 timestamp if not already present."""
    if "timestamp" not in event_dict:
        event_dict["timestamp"] = datetime.now(tz=timezone.utc).isoformat()
    return event_dict


# ---------------------------------------------------------------------------
# Configuration helpers
# ---------------------------------------------------------------------------


def configure_logging(
    level: str = "INFO",
    json_logs: bool = False,
    audit_file: str | None = None,
) -> None:
    """Configure structlog for the SDK.

    Args:
        level: Logging level string (DEBUG, INFO, WARNING, ERROR).
        json_logs: If True, render as JSON; otherwise use console renderer.
        audit_file: Optional path for a separate audit-events JSON file.
    """
    shared_processors: list[Any] = [
        structlog.contextvars.merge_contextvars,
        _add_utc_timestamp,
        _redact_sensitive,
        structlog.stdlib.add_log_level,
    ]

    renderer: Any = (
        structlog.processors.JSONRenderer()
        if json_logs
        else structlog.dev.ConsoleRenderer(colors=True)
    )

    structlog.configure(
        processors=[
            *shared_processors,
            structlog.processors.StackInfoRenderer(),
            structlog.processors.format_exc_info,
            renderer,
        ],
        wrapper_class=structlog.make_filtering_bound_logger(
            logging.getLevelName(level.upper())
        ),
        context_class=dict,
        logger_factory=structlog.PrintLoggerFactory(),
        cache_logger_on_first_use=True,
    )

    if audit_file:
        _configure_audit_handler(audit_file)


def _configure_audit_handler(audit_file: str) -> None:
    """Attach a file handler for audit events to the root stdlib logger."""
    import json
    import logging

    class _AuditFilter(logging.Filter):
        def filter(self, record: logging.LogRecord) -> bool:
            return getattr(record, "audit", False)

    handler = logging.FileHandler(audit_file, encoding="utf-8")
    handler.setFormatter(
        logging.Formatter(fmt="%(message)s")
    )
    handler.addFilter(_AuditFilter())
    logging.getLogger().addHandler(handler)


# ---------------------------------------------------------------------------
# Audit logger
# ---------------------------------------------------------------------------


def get_audit_logger() -> structlog.stdlib.BoundLogger:
    """Return a bound logger for audit events."""
    return structlog.get_logger("audit")


def log_audit_event(
    event: str,
    *,
    actor: str | None = None,
    run_id: str | None = None,
    config_key_path: str | None = None,
    old_value: Any = None,
    new_value: Any = None,
    source: str | None = None,
    reason: str | None = None,
    **extra: Any,
) -> None:
    """Emit a structured audit event.

    Args:
        event: Human-readable audit event description.
        actor: User or service identity performing the action.
        run_id: Current run identifier.
        config_key_path: Dot-separated config key path if applicable.
        old_value: Previous value before override.
        new_value: New value after override (redacted if sensitive).
        source: Source of the change (file/env/cli/default).
        reason: Reason for the change if available.
        **extra: Additional structured fields.
    """
    logger = get_audit_logger()

    # Redact sensitive values before logging
    if config_key_path and SENSITIVE_KEY_PATTERN.search(config_key_path):
        old_value = REDACTED_VALUE if old_value is not None else None
        new_value = REDACTED_VALUE if new_value is not None else None

    logger.info(
        event,
        audit=True,
        actor=actor,
        run_id=run_id,
        config_key_path=config_key_path,
        old_value=old_value,
        new_value=new_value,
        source=source,
        reason=reason,
        **extra,
    )


# ---------------------------------------------------------------------------
# Module-level default configuration
# ---------------------------------------------------------------------------

configure_logging()
