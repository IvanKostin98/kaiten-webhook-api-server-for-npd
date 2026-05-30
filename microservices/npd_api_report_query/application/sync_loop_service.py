import asyncio
import time
from typing import Optional

from loguru import logger

from connection.kaiten.client import KaitenClient
from connection.redis.runtime import RedisRuntime
from core.config import settings
from core.logger import setup_logging
from microservices.npd_api_report_query.domain.models import ApiReportSyncStats
from microservices.npd_api_report_query.infrastructure.syncer_gateway import (
    ApiReportSyncerGateway,
)
from microservices.npd_api_report_query.syncer import MainBoardSyncer


class ApiReportQueryLoopService:
    """Управляет циклом запуска синка API-отчетов."""

    def __init__(self, redis_runtime: RedisRuntime):
        """Инициализирует экземпляр класса."""
        self.redis_runtime = redis_runtime

    @staticmethod
    def interval_seconds() -> int:
        """Возвращает интервал запуска в секундах."""
        return int(settings.api_report_query_launch_time) * 60

    async def run_tick(self) -> Optional[ApiReportSyncStats]:
        """Запускает цикл."""
        setup_logging("api_report_query")
        client = KaitenClient()
        try:
            gateway = ApiReportSyncerGateway(MainBoardSyncer(client))
            board_id = settings.main_board_id
            with self.redis_runtime.leader_lock("api-report-query", ttl_sec=90) as is_leader:
                if not is_leader:
                    logger.info("Пропуск: другой инстанс api-report-query уже лидер.")
                    return None

                await gateway.ensure_schema()
                if await gateway.is_synced_today(board_id):
                    logger.info("За сегодня данные уже загружены, пропуск.")
                    return ApiReportSyncStats(run_id=None, status="skipped", cards_count=0)

                logger.info("За сегодня данных нет — запуск синка MAIN_BOARD.")
                result = await gateway.run(board_id)
                stats = ApiReportSyncStats(
                    run_id=result.get("run_id"),
                    status=str(result.get("status") or "unknown"),
                    cards_count=int(result.get("cards_count") or 0),
                    error_message=result.get("error_message"),
                )
                logger.info(
                    "Результат: run_id={}, status={}, cards_count={}",
                    stats.run_id,
                    stats.status,
                    stats.cards_count,
                )
                if stats.error_message:
                    logger.error("Ошибка: {}", stats.error_message)
                return stats
        finally:
            await client.close()

    def run_forever(self) -> None:
        """Запускает постоянный цикл."""
        interval = self.interval_seconds()
        logger.info("Сервис api_report_query: интервал {} мин ({} с)", settings.api_report_query_launch_time, interval)
        while True:
            try:
                asyncio.run(self.run_tick())
            except Exception as exc:
                logger.exception("Исключение: {}", exc)
            logger.info("Ожидание {} с до следующей проверки.", interval)
            time.sleep(interval)

