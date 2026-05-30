"""Распознавание штатного завершения Kafka consumer (docker restart, SIGTERM)."""

from __future__ import annotations

from typing import Any, Mapping, Optional


def is_kafka_consumer_shutdown_error(exc: BaseException) -> bool:
    """True, если исключение — следствие close consumer во время poll, а не сбой обработки."""
    if isinstance(exc, OSError):
        err_no = getattr(exc, "errno", None)
        if err_no == 9:
            return True
        if exc.args and exc.args[0] == 9:
            return True
    lowered = str(exc or "").lower()
    return any(
        token in lowered
        for token in (
            "bad file descriptor",
            "consumer closed",
            "closed consumer",
        )
    )


def is_kafka_consumer_shutdown_log(record: Optional[Mapping[str, Any]] = None, *, message: str = "") -> bool:
    """True для ERROR-логов цикла consumer при штатной остановке (legacy или race)."""
    text = str(message or "").strip().lower()
    if not text and record is not None:
        text = str(record.get("message") or "").strip().lower()
    if not text:
        return False
    if "bad file descriptor" not in text:
        return False
    if record is not None:
        name = str(record.get("name") or "")
        function = str(record.get("function") or "")
        if name.endswith("connection.kafka.runner") and function in {"start", "stop"}:
            return True
    return "ошибка цикла" in text or "consumer loop" in text
