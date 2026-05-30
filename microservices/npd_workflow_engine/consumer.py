from typing import Any, Dict

from connection.kaiten.client import KaitenClient
from core.config import settings
from connection.kafka.runner import KafkaServiceRunner
from microservices.npd_workflow_engine.webhook_handler import WebhookHandler
from microservices.npd_workflow_engine.router import WorkflowRouter


class WorkflowKafkaProcessor:
    """Читает webhooks из входного Kafka-топика: нормализация → WorkflowRouter (раньше были ingest + raw → workflow)."""

    def __init__(self):
        """Инициализирует экземпляр класса."""
        self.kaiten_client = KaitenClient()
        self.webhook_handler = WebhookHandler()
        self.router = WorkflowRouter(self.kaiten_client)
        self.runner = KafkaServiceRunner(
            service_name="npd-workflow-engine",
            group_id=settings.kafka_group_id_ingest,
            topic=settings.kafka_topic,
            process_func=self._process_message,
        )

    async def _process_message(self, data: Dict[str, Any]) -> Dict[str, Any]:
        """Нормализует payload и передаёт тот же envelope, что раньше приходил из kafka_topic_raw."""
        normalized = await self.webhook_handler.process_webhook(data)
        envelope = {"raw": data, "normalized": normalized}
        return await self.router.process(envelope)

    async def start(self) -> None:
        """Запускает обработчик сервиса."""
        await self.runner.start()

    async def stop(self) -> None:
        """Останавливает обработчик сервиса."""
        self.runner.stop()
        await self.kaiten_client.close()
