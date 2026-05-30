import asyncio
import os
from pathlib import Path

from loguru import logger

from connection.redis.runtime import RedisRuntime
from core.config import settings
from microservices.npd_log_to_bd.domain.models import LogIngestStats
from microservices.npd_log_to_bd.infrastructure.log_ingest_runner import LogIngestRunner


class LogToBdLeaderLoopService:
    """Запускает загрузку логов в БД только на лидере."""

    def __init__(self, redis_runtime: RedisRuntime, ingest_runner: LogIngestRunner):
        """Инициализирует экземпляр класса."""
        self.redis_runtime = redis_runtime
        self.ingest_runner = ingest_runner

    @staticmethod
    def resolve_logs_base_path() -> str:
        """Определяет базовый путь до каталога логов."""
        logs_base = os.getenv("LOGS_BASE_PATH", str(Path("logs").resolve()))
        Path(logs_base).mkdir(parents=True, exist_ok=True)
        return logs_base

    @staticmethod
    def resolve_interval_sec() -> int:
        """Определяет интервал секунд."""
        return max(1, int(settings.log_to_bd_refresh_time) * 60)

    def run_iteration(self, logs_base: str) -> LogIngestStats:
        """Запускает одну итерацию загрузки логов."""
        with self.redis_runtime.leader_lock("log-to-bd", ttl_sec=90) as is_leader:
            if is_leader:
                inserted = self.ingest_runner.run_once(logs_base)
                return LogIngestStats(inserted_rows=inserted, is_leader=True)
            logger.info("Пропуск: другой инстанс log-to-bd уже лидер.")
            return LogIngestStats(inserted_rows=0, is_leader=False)

    async def run_forever(self) -> None:
        """Запускает постоянный цикл."""
        logs_base = self.resolve_logs_base_path()
        interval_sec = self.resolve_interval_sec()
        logger.info(
            "Сервис log-to-bd запущен: base={}, interval={} мин",
            logs_base,
            settings.log_to_bd_refresh_time,
        )
        while True:
            try:
                stats = self.run_iteration(logs_base)
                if stats.is_leader:
                    logger.debug("log-to-bd cycle complete: inserted_rows={}", stats.inserted_rows)
            except Exception as exc:
                logger.exception("Ошибка в log-to-bd: {}", exc)
            await asyncio.sleep(interval_sec)

