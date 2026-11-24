from __future__ import annotations

import logging
from datetime import UTC, datetime
from typing import Any

import orjson

access_logger = logging.getLogger("llm_gateway.access")


class GatewayLogFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        if record.name == access_logger.name:
            return record.getMessage()
        return super().format(record)


def log_access(fields: dict[str, Any]) -> None:
    access_logger.info(
        orjson.dumps(
            {
                "timestamp": datetime.now(UTC).isoformat(),
                "level": "INFO",
                **fields,
            }
        ).decode()
    )
