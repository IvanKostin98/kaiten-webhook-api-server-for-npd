# -*- coding: utf-8 -*-
"""Подключение к БД отчётов (app_* из config)."""

import asyncpg

from core.config import settings


class AppDb:
    """Контекстный менеджер подключения к базе отчетов."""

    def __init__(self):
        """Инициализирует экземпляр класса."""
        self._conn = None

    async def __aenter__(self):
        """Открывает ресурс в асинхронном контекстном менеджере."""
        self._conn = await asyncpg.connect(
            host=settings.app_host,
            port=int(settings.app_port or 5432),
            database=settings.app_db,
            user=settings.app_user,
            password=settings.app_password,
        )
        return self._conn

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        """Закрывает ресурс в асинхронном контекстном менеджере."""
        if self._conn:
            await self._conn.close()
            self._conn = None
