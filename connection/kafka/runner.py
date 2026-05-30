import asyncio
import json
import signal
import sys
import uuid
from typing import Any, Callable, Dict

from kafka import KafkaConsumer
from kafka.errors import CommitFailedError
from loguru import logger

from core.alerts import publish_alert
from core.config import settings
from connection.kafka.shutdown import is_kafka_consumer_shutdown_error
from connection.kafka.publisher import KafkaPublisher
from connection.redis.runtime import RedisRuntime


class KafkaServiceRunner:
    """Универсальный цикл чтения Kafka для микросервисов."""

    def __init__(self, service_name: str, group_id: str, topic: str, process_func: Callable[[Dict[str, Any]], Any]):
        """Инициализирует экземпляр класса."""
        self.service_name = service_name
        self.group_id = group_id
        self.topic = topic
        self.process_func = process_func
        self.consumer = None
        self.is_running = False
        self.redis_runtime = RedisRuntime(required=settings.redis_required)
        self.publisher = KafkaPublisher()

    def _create_consumer(self) -> bool:
        """Создает и настраивает Kafka-консьюмер."""
        try:
            self.consumer = KafkaConsumer(
                self.topic,
                bootstrap_servers=settings.kafka_bootstrap_servers,
                security_protocol="SASL_PLAINTEXT",
                sasl_mechanism="PLAIN",
                sasl_plain_username=settings.kafka_username,
                sasl_plain_password=settings.kafka_password,
                group_id=self.group_id,
                value_deserializer=lambda v: json.loads(v.decode("utf-8")),
                auto_offset_reset="latest",
                enable_auto_commit=False,
                max_poll_interval_ms=settings.kafka_max_poll_interval_ms,
                max_poll_records=settings.kafka_max_poll_records,
            )
            logger.info(f"✅ {self.service_name}: consumer создан, group={self.group_id}, topic={self.topic}")
            return True
        except Exception as exc:
            logger.error(f"❌ {self.service_name}: ошибка создания consumer: {exc}")
            publish_alert(
                level="error",
                title="Kafka consumer start failed",
                message=f"{self.service_name}: ошибка создания consumer: {exc}",
                service=self.service_name,
                context={"topic": self.topic, "group_id": self.group_id},
            )
            return False

    def _commit_offset(self) -> bool:
        """Фиксирует offset и мягко переживает rebalance-ошибки."""
        try:
            self.consumer.commit()
            return True
        except CommitFailedError as exc:
            logger.warning(
                "⚠️ {}: commit skipped after rebalance: {}",
                self.service_name,
                exc,
            )
            return False

    async def start(self) -> None:
        """Запускает обработчик сервиса."""
        if not self._create_consumer():
            sys.exit(1)

        self.is_running = True
        signal.signal(signal.SIGINT, self._signal_handler)
        signal.signal(signal.SIGTERM, self._signal_handler)

        logger.info(f"🚀 {self.service_name}: старт")
        logger.info(f"📡 Kafka: {settings.kafka_bootstrap_servers} | topic={self.topic} | group={self.group_id}")

        try:
            for message in self.consumer:
                if not self.is_running:
                    break
                payload = message.value
                if not self.redis_runtime.dedup_once(self.service_name, payload):
                    # Дубликат уже обработан ранее — можно фиксировать offset.
                    logger.debug(
                        "⏭️ {}: dedup skip, topic={}, offset={}",
                        self.service_name,
                        self.topic,
                        message.offset,
                    )
                    self._commit_offset()
                    continue
                result = await self.process_func(payload)
                if self._should_defer(result):
                    await self._await_defer_backoff(result)
                    if self._defer_message(payload, result):
                        self._commit_offset()
                        continue
                    # Если сообщение не удалось отложить — не коммитим offset,
                    # чтобы Kafka повторила доставку.
                    continue
                # Фиксируем offset только после успешной обработки.
                self._commit_offset()
        except Exception as exc:
            if self._is_graceful_shutdown_error(exc):
                logger.info(
                    "🛑 {}: consumer loop остановлен ({})",
                    self.service_name,
                    exc,
                )
            else:
                logger.error(f"❌ {self.service_name}: ошибка цикла: {exc}")
                publish_alert(
                    level="error",
                    title="Kafka consumer loop failed",
                    message=f"{self.service_name}: ошибка цикла: {exc}",
                    service=self.service_name,
                    context={"topic": self.topic, "group_id": self.group_id},
                )
        finally:
            self.stop()

    @staticmethod
    def _is_graceful_shutdown_error(exc: BaseException) -> bool:
        """True для штатной остановки consumer (SIGTERM, docker restart, close во время poll)."""
        return is_kafka_consumer_shutdown_error(exc)

    def _signal_handler(self, signum, frame) -> None:
        """Реагирует на системный сигнал и останавливает консьюмер."""
        logger.info(f"🛑 {self.service_name}: сигнал {signum}, остановка")
        self.stop()

    def stop(self) -> None:
        """Останавливает обработчик сервиса."""
        self.is_running = False
        consumer = self.consumer
        self.consumer = None
        if consumer is None:
            return
        try:
            wakeup = getattr(consumer, "wakeup", None)
            if callable(wakeup):
                wakeup()
        except Exception:
            pass
        try:
            consumer.close()
            logger.info(f"🔌 {self.service_name}: consumer остановлен")
        except Exception as exc:
            logger.debug("{}: consumer close ignored: {}", self.service_name, exc)

    @staticmethod
    def _should_defer(result: Any) -> bool:
        """Проверяет, что обработка запросила отложенный повтор."""
        if not isinstance(result, dict):
            return False
        status = str(result.get("status") or "").strip().lower()
        return status in {"deferred", "locked"}

    @staticmethod
    def _resolve_defer_wait_sec(result: Dict[str, Any]) -> float:
        """Извлекает паузу перед republish (сек) из ответа обработчика."""
        raw = result.get("wait_sec")
        if raw is None:
            nested = result.get("result")
            if isinstance(nested, dict):
                raw = nested.get("wait_sec")
        try:
            wait_sec = float(raw or 0)
        except (TypeError, ValueError):
            return 0.0
        return max(0.0, min(wait_sec, 60.0))

    async def _await_defer_backoff(self, result: Dict[str, Any]) -> None:
        """Ждёт перед republish, если обработчик указал `wait_sec`."""
        wait_sec = self._resolve_defer_wait_sec(result)
        if wait_sec <= 0:
            return
        logger.info(
            "⏳ {}: defer backoff {:.0f}s before republish, reason={}",
            self.service_name,
            wait_sec,
            result.get("reason") or "unknown",
        )
        await asyncio.sleep(wait_sec)

    def _defer_message(self, payload: Dict[str, Any], result: Dict[str, Any]) -> bool:
        """Переотправляет сообщение в тот же топик для последовательной обработки."""
        attempts = int(payload.get("_defer_attempt") or 0) + 1
        if attempts > settings.kafka_defer_max_attempts:
            logger.error(
                "❌ {}: defer exhausted, topic={}, attempts={}, reason={}, payload_event={}",
                self.service_name,
                self.topic,
                attempts,
                result.get("reason") or result.get("status") or "unknown",
                payload.get("event") or "unknown",
            )
            publish_alert(
                level="error",
                title="Kafka defer exhausted",
                message=(
                    f"{self.service_name}: exhausted defer for topic={self.topic}, "
                    f"attempts={attempts}, reason={result.get('reason') or result.get('status') or 'unknown'}"
                ),
                service=self.service_name,
                context={
                    "topic": self.topic,
                    "attempts": attempts,
                    "event": payload.get("event"),
                    "reason": result.get("reason") or result.get("status") or "unknown",
                },
            )
            return True
        deferred = dict(payload)
        deferred["_defer_attempt"] = attempts
        deferred["_defer_nonce"] = str(uuid.uuid4())
        deferred["_defer_reason"] = str(result.get("reason") or result.get("status") or "deferred")
        try:
            published = self.publisher.publish(self.topic, deferred)
            if not published:
                return False
            logger.info(
                "↩️ {}: message deferred, topic={}, attempts={}, reason={}, event={}",
                self.service_name,
                self.topic,
                attempts,
                deferred["_defer_reason"],
                deferred.get("event") or "unknown",
            )
            return True
        except Exception as exc:
            logger.error(
                "❌ {}: defer publish failed, topic={}, attempts={}, error={}",
                self.service_name,
                self.topic,
                attempts,
                exc,
            )
            return False

