from __future__ import annotations

import hashlib
import time
from typing import Any, Dict

from loguru import logger

from connection.kafka.runner import KafkaServiceRunner
from connection.redis.runtime import RedisRuntime
from core.config import settings
from microservices.bot.alert import Alert, AlertLevel
from microservices.bot.alert_service import AlertService


class BotKafkaProcessor:
    """Читает алерты из Kafka и отправляет их в бот с дедупликацией."""
    def __init__(self):
        """Инициализирует экземпляр класса."""
        self.alert_service = AlertService(
            api_key=settings.yandex_bot_api_key,
            admins=settings.bot_admins,
        )
        self.redis_runtime = RedisRuntime(required=False)
        self._local_alert_dedup_until: Dict[str, float] = {}
        self.runner = KafkaServiceRunner(
            service_name="npd-bot-service",
            group_id=settings.kafka_group_id_bot,
            topic=settings.kafka_topic_alerts,
            process_func=self._process_alert_message,
        )

    def _build_alert_dedup_key(self, data: Dict[str, Any], level_raw: str, title: str, service: str) -> str:
        """Формирует ключ дедупликации алерта."""
        context = data.get("context") or {}
        card_id = str((context.get("card_id") if isinstance(context, dict) else "") or data.get("card_id") or "").strip()
        item_id = str((context.get("item_id") if isinstance(context, dict) else "") or data.get("item_id") or "").strip()
        message = str(data.get("message") or "").strip()
        if not card_id and not item_id:
            # Для общих предупреждений добавляем message, чтобы не склеивать разные события.
            source = f"{level_raw}|{service}|{title}|{message}"
        else:
            source = f"{level_raw}|{service}|{title}|{card_id}|{item_id}"
        digest = hashlib.sha256(source.encode("utf-8", errors="replace")).hexdigest()
        return f"{settings.redis_key_prefix}:bot:alert_dedup:{digest}"

    def _is_duplicate_alert(self, data: Dict[str, Any], level_raw: str, title: str, service: str) -> bool:
        """Проверяет, является ли алерт дубликатом."""
        if level_raw not in {AlertLevel.BUSINESS.value, AlertLevel.WARNING.value}:
            return False
        key = self._build_alert_dedup_key(data, level_raw, title, service)
        ttl = int(settings.alert_dedup_ttl_sec)

        client = getattr(self.redis_runtime, "client", None)
        if client is not None:
            try:
                return not bool(client.set(key, "1", ex=ttl, nx=True))
            except Exception as exc:
                logger.warning("⚠️ Alert dedup redis degraded: {}", exc)

        now = time.monotonic()
        deadline = float(self._local_alert_dedup_until.get(key, 0.0))
        if deadline > now:
            return True
        self._local_alert_dedup_until[key] = now + float(ttl)
        return False

    async def _process_alert_message(self, data: Dict[str, Any]) -> None:
        """Выполняет обработку одного алерта из Kafka."""
        level_raw = str(data.get("level") or "").strip().lower()
        title = str(data.get("title") or "").strip()
        message = str(data.get("message") or "").strip()
        service = str(data.get("service") or "").strip()

        if not message:
            logger.warning("⚠️ Alert message skipped: empty payload")
            return

        if level_raw == AlertLevel.BUSINESS.value:
            level = AlertLevel.BUSINESS
        elif level_raw == AlertLevel.WARNING.value:
            level = AlertLevel.WARNING
        else:
            level = AlertLevel.ERROR

        if self._is_duplicate_alert(data, level_raw, title, service):
            logger.debug("🔁 Alert duplicate skipped: level={} title={} service={}", level_raw, title, service)
            return

        await self.alert_service.send_alert(
            Alert(
                level=level,
                title=title or None,
                message=message,
                service=service or None,
            )
        )

    async def start(self) -> None:
        """Запускает обработчик сервиса."""
        await self.runner.start()

    async def stop(self) -> None:
        """Останавливает обработчик сервиса."""
        self.runner.stop()

