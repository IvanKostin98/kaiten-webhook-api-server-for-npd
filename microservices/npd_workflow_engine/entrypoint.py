import asyncio
from loguru import logger

from core.config import settings
from core.logger import setup_logging
from microservices.npd_workflow_engine.consumer import WorkflowKafkaProcessor


async def main():
    """Запускает точку входа микросервиса."""
    setup_logging("npd_workflow_engine")
    logger.info("🚀 npd-workflow-engine запускается (ingest + workflow в одном процессе)...")
    logger.info("📡 Kafka: {}", settings.kafka_bootstrap_servers)
    logger.info("🎯 Topic (вход): {}", settings.kafka_topic)
    logger.info("📊 Consumer group: {}", settings.kafka_group_id_ingest)
    processor = WorkflowKafkaProcessor()
    try:
        await processor.start()
    except KeyboardInterrupt:
        logger.info("🛑 Остановлено пользователем")
    except Exception as exc:
        logger.error(f"❌ Критическая ошибка workflow-engine: {exc}")
    finally:
        await processor.stop()


if __name__ == "__main__":
    asyncio.run(main())

