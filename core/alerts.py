from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from typing import Any, Dict, Optional

from loguru import logger

from connection.kafka.publisher import KafkaPublisher
from core.config import settings

_publisher: Optional[KafkaPublisher] = None
_direct_alert_service = None


def _get_publisher() -> KafkaPublisher:
    """Возвращает singleton-экземпляр KafkaPublisher."""
    global _publisher
    if _publisher is None:
        _publisher = KafkaPublisher()
    return _publisher


def _get_direct_alert_service():
    """Возвращает singleton-экземпляр AlertService для TEST_MODE."""
    global _direct_alert_service
    if _direct_alert_service is None:
        from microservices.bot.alert_service import AlertService

        _direct_alert_service = AlertService(
            api_key=settings.yandex_bot_api_key,
            admins=settings.bot_admins,
        )
    return _direct_alert_service


def _dispatch_test_alert_direct(payload: Dict[str, Any]) -> None:
    """Отправляет тестовый алерт напрямую."""
    from microservices.bot.alert import Alert, AlertLevel

    level_raw = str(payload.get("level") or "").strip().lower()
    if level_raw == AlertLevel.BUSINESS.value:
        level = AlertLevel.BUSINESS
    elif level_raw == AlertLevel.WARNING.value:
        level = AlertLevel.WARNING
    else:
        level = AlertLevel.ERROR

    title = str(payload.get("title") or "").strip()
    service = str(payload.get("service") or "").strip()
    message = str(payload.get("message") or "").strip()

    async def _send() -> None:
        """Отправляет сообщение."""
        await _get_direct_alert_service().send_alert(
            Alert(
                level=level,
                title=title or None,
                message=message,
                service=service or None,
            )
        )

    try:
        loop = asyncio.get_running_loop()
        loop.create_task(_send())
    except RuntimeError:
        asyncio.run(_send())


def publish_alert(
    level: str,
    title: str,
    message: str,
    service: Optional[str] = None,
    context: Optional[Dict[str, Any]] = None,
) -> None:
    """Публикует алерт."""
    if not settings.alerts_enabled:
        return
    payload = {
        "level": str(level or "").strip().lower(),
        "title": str(title or "").strip(),
        "message": str(message or "").strip(),
        "service": str(service or "").strip(),
        "context": context or {},
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }
    if settings.test_mode:
        try:
            _dispatch_test_alert_direct(payload)
        except Exception as exc:
            logger.warning("⚠️ Direct test alert dispatch failed: {}", exc)
        return
    try:
        _get_publisher().publish(settings.kafka_topic_alerts, payload)
    except Exception as exc:
        # Важно не логировать как ERROR, иначе можно зациклить error->alert->error.
        logger.warning("⚠️ Alert publish failed: {}", exc)

