from typing import Any, Dict

from connection.kaiten.client import KaitenClient
from connection.kafka.runner import KafkaServiceRunner
from core.config import settings
from microservices.npd_domain_engine.router import DomainPipelineRouter


class DomainPipelineKafkaProcessor:
    """Читает доменные команды из Kafka и выполняет их последовательно."""

    def __init__(self):
        """Инициализирует экземпляр класса."""
        self.kaiten_client = KaitenClient()
        self.router = DomainPipelineRouter(self.kaiten_client)
        self.runner = KafkaServiceRunner(
            service_name="npd-domain-engine",
            group_id=settings.kafka_group_id_domain,
            topic=settings.kafka_topic_domain_commands,
            process_func=self.router.process,
        )

    async def _process_message(self, data: Dict[str, Any]) -> Dict[str, Any]:
        """Выполняет обработку одного сообщения из Kafka (для тестов и отладки)."""
        return await self.router.process(data)

    async def start(self) -> None:
        """Запускает обработчик сервиса."""
        await self.runner.start()

    async def stop(self) -> None:
        """Останавливает обработчик сервиса."""
        self.runner.stop()
        await self.kaiten_client.close()
