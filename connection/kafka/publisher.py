import json
from typing import Any, Dict

from kafka import KafkaProducer
from loguru import logger

from core.config import settings


class KafkaPublisher:
    """Публикует сообщения в Kafka-топики между микросервисами."""

    def __init__(self):
        """Инициализирует экземпляр класса."""
        self.producer = KafkaProducer(
            bootstrap_servers=settings.kafka_bootstrap_servers,
            security_protocol="SASL_PLAINTEXT",
            sasl_mechanism="PLAIN",
            sasl_plain_username=settings.kafka_username,
            sasl_plain_password=settings.kafka_password,
            value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        )

    def publish(self, topic: str, payload: Dict[str, Any]) -> bool:
        """Публикует сообщение в Kafka."""
        try:
            self.producer.send(topic, payload)
            self.producer.flush(timeout=5)
            return True
        except Exception as exc:
            logger.error(f"❌ Kafka publish error topic={topic}: {exc}")
            return False

