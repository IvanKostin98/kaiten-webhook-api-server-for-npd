import asyncio
from contextlib import suppress

from loguru import logger

from connection.kaiten.client import KaitenClient
from core.config import settings
from core.logger import setup_logging
from microservices.npd_domain_engine.checklist_engine.metadata_warmup import ChecklistMetadataWarmupService
from microservices.npd_domain_engine.consumer import DomainPipelineKafkaProcessor


async def _run_metadata_warmup_on_start() -> None:
    """Запускает автопрогрев метаданных при старте сервиса (как в checklist-engine)."""
    client = KaitenClient()
    warmup_service = ChecklistMetadataWarmupService(
        kaiten_client=client,
        delay_sec=settings.checklist_metadata_warmup_delay_sec,
    )
    try:
        stats = await warmup_service.warmup(
            board_ids=settings.checklist_metadata_warmup_board_ids or None,
            space_id=settings.checklist_metadata_warmup_space_id,
            active_only=settings.checklist_metadata_warmup_active_only,
            max_cards=settings.checklist_metadata_warmup_max_cards,
        )
        logger.info(
            "✅ Автопрогрев metadata завершен: boards={} scanned={} warmed={} already={} "
            "without_metadata={} filtered={} failed={} items_saved={}",
            stats.get("boards_total"),
            stats.get("cards_scanned"),
            stats.get("cards_warmed"),
            stats.get("cards_already_warm"),
            stats.get("cards_without_metadata"),
            stats.get("cards_filtered_out"),
            stats.get("cards_failed"),
            stats.get("items_saved"),
        )
    except Exception as exc:
        logger.error("❌ Автопрогрев metadata завершился ошибкой: {}", exc)
    finally:
        await client.close()


async def main() -> None:
    """Запускает точку входа объединённого доменного воркера."""
    setup_logging("npd_domain_engine")
    logger.info("🚀 npd-domain-engine запускается (последовательный чеклист → сроки → ответственные)...")
    processor = DomainPipelineKafkaProcessor()
    warmup_task = None
    if settings.checklist_metadata_warmup_on_start:
        logger.info("♨️ Запускаем автопрогрев metadata чек-листов в фоне")
        warmup_task = asyncio.create_task(_run_metadata_warmup_on_start())
    try:
        await processor.start()
    finally:
        if warmup_task is not None and not warmup_task.done():
            warmup_task.cancel()
            with suppress(asyncio.CancelledError):
                await warmup_task
        await processor.stop()


if __name__ == "__main__":
    asyncio.run(main())
