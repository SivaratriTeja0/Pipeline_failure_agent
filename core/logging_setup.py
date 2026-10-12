"""Structured (JSON-lines) logging helpers."""

import json
import logging
from datetime import datetime, timezone
from typing import Any

from security.secrets import redact_configured_secrets

_RESERVED = set(logging.LogRecord("", 0, "", 0, "", None, None).__dict__) | {"message", "asctime"}


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "ts": datetime.fromtimestamp(record.created, tz=timezone.utc).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "msg": record.getMessage(),
        }
        for key, value in record.__dict__.items():
            if key not in _RESERVED and not key.startswith("_"):
                payload[key] = value
        if record.exc_info:
            payload["exc_info"] = self.formatException(record.exc_info)
        # Configured secret values (LLM keys, passwords, tokens) never reach a log line (Phase 8, Y1).
        return redact_configured_secrets(json.dumps(payload, default=str))


def get_logger(name: str) -> logging.Logger:
    """Return a logger that emits JSON lines. Pass structured fields via ``extra={...}``."""
    logger = logging.getLogger(name)
    if not any(isinstance(h.formatter, JsonFormatter) for h in logger.handlers):
        handler = logging.StreamHandler()
        handler.setFormatter(JsonFormatter())
        logger.addHandler(handler)
        logger.propagate = False
        if logger.level == logging.NOTSET:
            logger.setLevel(logging.INFO)
    return logger
