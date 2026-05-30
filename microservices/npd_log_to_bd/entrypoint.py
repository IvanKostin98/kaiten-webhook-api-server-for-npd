import asyncio

from connection.redis.runtime import RedisRuntime
from core.config import settings
from core.logger import setup_logging
from microservices.npd_log_to_bd.application.leader_loop_service import LogToBdLeaderLoopService
from microservices.npd_log_to_bd.infrastructure.log_ingest_runner import LogIngestRunner


async def main():
    """Запускает точку входа микросервиса."""
    setup_logging("log_to_bd")
    redis_runtime = RedisRuntime(required=settings.redis_required)
    loop_service = LogToBdLeaderLoopService(
        redis_runtime=redis_runtime,
        ingest_runner=LogIngestRunner(),
    )
    await loop_service.run_forever()


if __name__ == "__main__":
    asyncio.run(main())

