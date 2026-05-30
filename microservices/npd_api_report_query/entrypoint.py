#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Entrypoint сервиса api_report_query в docker-compose.
По расписанию (api_report_query_launch_time минут) проверяет:
если за сегодня по Москве ещё не загружено — грузит MAIN_BOARD в БД.
"""
import os
import sys

# Корень проекта в path (работает при запуске из любой директории и в Docker)
_root = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if _root not in sys.path:
    sys.path.insert(0, _root)

from connection.redis.runtime import RedisRuntime
from core.config import settings
from microservices.npd_api_report_query.application.sync_loop_service import (
    ApiReportQueryLoopService,
)


def main() -> None:
    """Запускает точку входа микросервиса."""
    loop_service = ApiReportQueryLoopService(
        redis_runtime=RedisRuntime(required=settings.redis_required),
    )
    loop_service.run_forever()


if __name__ == "__main__":
    main()
