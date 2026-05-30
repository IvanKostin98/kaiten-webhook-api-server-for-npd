import os
import sys
import uuid
from loguru import logger
from core.alerts import publish_alert
from core.config import settings
from connection.kafka.shutdown import is_kafka_consumer_shutdown_log


def _ensure_level(name: str, no: int, color: str) -> None:
    """Регистрирует уровень логирования, если он еще не создан."""
    try:
        logger.level(name, no=no, color=color)
    except Exception:
        return


def _ensure_event_id(record):
    """Добавляет `event_id` в запись лога при его отсутствии."""
    extra = record.setdefault("extra", {})
    if not extra.get("event_id"):
        extra["event_id"] = str(uuid.uuid4())


def _ensure_utf8_console_streams() -> None:
    """Переключает stdout/stderr в UTF-8 для корректного вывода emoji/кириллицы."""
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.reconfigure(encoding="utf-8")
        except Exception:
            continue


def _build_business_alert_payload(raw_message: str) -> tuple[str, str]:
    """Разбирает бизнес-лог в пару `title/message` для алерта."""
    text = str(raw_message or "").strip()
    if not text:
        return ("Business event", "")
    if not text.startswith("Business|"):
        return ("Business event", text)
    # Ожидаемый формат: Business|<event>|<details>.
    parts = text.split("|", 2)
    if len(parts) == 1:
        return ("Business event", text)
    event_name = str(parts[1] or "").strip() or "Business event"
    details = str(parts[2] or "").strip() if len(parts) > 2 else ""
    return (event_name, details or text)


def setup_logging(service_name: str = "kaiten_api"):
    """Настраивает логирование сервиса и sinks для алертов."""
    _ensure_utf8_console_streams()
    logger.remove()
    logger.configure(patcher=_ensure_event_id)
    _ensure_level("BUSINESS", no=25, color="<magenta>")
    _ensure_level("ALERT", no=26, color="<fg #00bfff>")
    _ensure_level("LOG", no=21, color="<fg #808080>")  # только log_to_bd пишет в LOG
    _ensure_level("SYSTEM", no=22, color="<fg #ff8c00>")
    _ensure_level("API_INPUT", no=11, color="<green>")
    _ensure_level("API_OUTPUT", no=12, color="<fg #9acd32>")

    # Определяем уровень логирования:
    # - DEBUG при включенном DEBUG
    # - DEBUG также при включенном API trace (иначе кастомные уровни < INFO будут отсечены)
    # - INFO в обычном режиме
    console_level = "DEBUG" if (settings.debug or settings.log_api_trace) else "INFO"
    file_level = "DEBUG" if settings.debug else "INFO"

    # Консольный вывод - важные сообщения + DEBUG если включен
    enabled_levels = ["BUSINESS", "ALERT", "LOG", "SYSTEM", "INFO", "WARNING", "ERROR"]
    if settings.debug:
        enabled_levels.append("DEBUG")
    if settings.log_api_trace:
        enabled_levels.extend(["API_INPUT", "API_OUTPUT"])

    logger.add(
        sys.stdout,
        format=(
            "<green>{time:YYYY-MM-DD HH:mm:ss.SSS}</green> | "
            "<level>{level: <5}</level> | "
            "<cyan>{name}</cyan>:<cyan>{function}</cyan>:<cyan>{line}</cyan> - "
            "<level>{message}</level>"
        ),
        level=console_level,
        colorize=True,
        filter=lambda record: record["level"].name in enabled_levels,
    )

    # Файловый лог - каждый сервис в свою папку logs/<service_name>/
    log_dir = os.path.join("logs", service_name)
    os.makedirs(log_dir, exist_ok=True)
    log_path = os.path.join(log_dir, f"{service_name}.log")
    logger.add(
        log_path,
        rotation="10 MB",
        retention="30 days",
        level=file_level,
        # JSON-строки удобны для загрузки в БД и последующей аналитики.
        serialize=True,
    )

    def _business_alert_sink(message):
        """Публикует алерт для записей уровня `BUSINESS`."""
        try:
            record = message.record
            if str(record["level"].name) != "BUSINESS":
                return
            title, text = _build_business_alert_payload(str(record.get("message") or ""))
            publish_alert(
                level="business",
                title=title,
                message=text[:4000],
                service=service_name,
                context={
                    "logger_name": str(record.get("name") or ""),
                    "function": str(record.get("function") or ""),
                    "line": int(record.get("line") or 0),
                    "event_id": str((record.get("extra") or {}).get("event_id") or ""),
                },
            )
        except Exception:
            # sink never raises
            return

    logger.add(
        _business_alert_sink,
        level="BUSINESS",
        filter=lambda record: record["level"].name == "BUSINESS",
    )

    def _error_alert_sink(message):
        """Публикует алерт для записей уровней `ERROR/CRITICAL`."""
        try:
            record = message.record
            level_name = str(record["level"].name)
            if level_name not in {"ERROR", "CRITICAL"}:
                return
            logger_name = str(record.get("name") or "")
            # В test-mode direct alert dispatch может логировать транспортные ошибки бота.
            # Их повторная публикация как ERROR-алертов создает рекурсивный цикл.
            if logger_name.startswith("yandex_bot_client"):
                return
            if is_kafka_consumer_shutdown_log(record):
                return
            title = f"{level_name} в сервисе {service_name}"
            text = str(record.get("message") or "").strip()
            exc = record.get("exception")
            if exc:
                text = f"{text}\n{exc}" if text else str(exc)
            publish_alert(
                level="error",
                title=title,
                message=text[:4000],
                service=service_name,
                context={
                    "logger_name": logger_name,
                    "function": str(record.get("function") or ""),
                    "line": int(record.get("line") or 0),
                },
            )
        except Exception:
            # sink never raises
            return

    logger.add(
        _error_alert_sink,
        level="ERROR",
    )