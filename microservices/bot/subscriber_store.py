from abc import ABC, abstractmethod
import re
import time
from typing import List, Set
from loguru import logger

from connection.redis.runtime import RedisRuntime
from core.config import settings
from microservices.npd_api_report_query.app_db import AppDb

class BaseSubscriberStore(ABC):
    """
    Абстрактный класс для хранилища подписчиков бота.
    """
    @abstractmethod
    async def add_subscriber(self, login: str) -> None:
        """Добавляет подписчика в хранилище."""
        pass

    @abstractmethod
    async def remove_subscriber(self, login: str) -> None:
        """Удаляет подписчика из хранилища."""
        pass

    @abstractmethod
    async def get_all_subscribers(self) -> List[str]:
        """Возвращает список всех подписчиков."""
        pass


class InMemorySubscriberStore(BaseSubscriberStore):
    """
    Простое хранилище подписчиков в памяти (как заглушка).
    В будущем можно заменить на RedisSubscriberStore.
    """
    def __init__(self):
        """Инициализирует экземпляр класса."""
        self._subscribers: Set[str] = set()
        
    async def add_subscriber(self, login: str) -> None:
        """Добавляет подписчика в память."""
        self._subscribers.add(login)
        
    async def remove_subscriber(self, login: str) -> None:
        """Удаляет подписчика из памяти."""
        self._subscribers.discard(login)
        
    async def get_all_subscribers(self) -> List[str]:
        """Возвращает список подписчиков из памяти."""
        return list(self._subscribers)


class RedisSubscriberStore(BaseSubscriberStore):
    """
    Хранилище подписчиков в Redis.
    Подписчики хранятся в set и сохраняются между рестартами.
    """

    def __init__(self, redis_runtime: RedisRuntime | None = None):
        """Инициализирует экземпляр класса."""
        self.redis_runtime = redis_runtime or RedisRuntime(required=False)
        self.key = f"{settings.redis_key_prefix}:bot:subscribers"
        self.pending_key = f"{settings.redis_key_prefix}:bot:pending_subscribers"
        self.subscribers_order_key = f"{settings.redis_key_prefix}:bot:subscribers_order"
        self.pending_order_key = f"{settings.redis_key_prefix}:bot:pending_subscribers_order"
        self.alias_prefix = f"{settings.redis_key_prefix}:bot:aliases"
        self._pg_schema_ready = False

    @staticmethod
    def _normalize_logins(values: List[str]) -> List[str]:
        """Нормализует логины."""
        result: List[str] = []
        seen: Set[str] = set()
        for value in values:
            token = str(value or "").strip()
            if token and token not in seen:
                seen.add(token)
                result.append(token)
        return result

    @staticmethod
    def _is_email_login(value: str) -> bool:
        """Проверяет, что логин выглядит как email-идентификатор."""
        token = str(value or "").strip()
        if "@" not in token:
            return False
        domain = token.split("@", 1)[-1]
        return "." in domain

    def _read_redis_bucket(self, set_key: str, order_key: str) -> List[str]:
        """Читает список значений из Redis zset/set в порядке от новых к старым."""
        client = self.redis_runtime.client
        if client is None:
            return []
        ordered = client.zrevrange(order_key, 0, -1) or []
        if ordered:
            return [str(v).strip() for v in ordered if str(v).strip()]
        values = client.smembers(set_key) or set()
        return [str(v).strip() for v in values if str(v).strip()]

    def _alias_key(self, login: str) -> str:
        """Формирует ключ хранения алиасов пользователя."""
        return f"{self.alias_prefix}:{str(login or '').strip()}"

    @staticmethod
    def _app_schema() -> str:
        """Возвращает корректное имя схемы для PostgreSQL."""
        schema = str(settings.app_scheme or "").strip()
        if not schema:
            return "public"
        if not re.match(r"^[a-zA-Z_][a-zA-Z0-9_]*$", schema):
            return "public"
        return schema

    async def _ensure_pg_schema(self) -> bool:
        """Проверяет и при необходимости создает схему в Postgres."""
        if self._pg_schema_ready:
            return True
        if not all([settings.app_host, settings.app_db, settings.app_user]):
            return False
        schema = self._app_schema()
        sql = f"""
        CREATE SCHEMA IF NOT EXISTS {schema};
        CREATE TABLE IF NOT EXISTS {schema}.bot_subscribers (
            login TEXT PRIMARY KEY,
            status TEXT NOT NULL,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        );
        CREATE INDEX IF NOT EXISTS idx_bot_subscribers_status_updated
            ON {schema}.bot_subscribers(status, updated_at DESC);
        """
        try:
            async with AppDb() as conn:
                await conn.execute(sql)
            self._pg_schema_ready = True
            return True
        except Exception as exc:
            logger.warning("⚠️ Не удалось инициализировать таблицу bot_subscribers в Postgres: {}", exc)
            return False

    async def _pg_upsert_status(self, login: str, status: str) -> None:
        """Создает или обновляет статус пользователя в Postgres."""
        token = str(login or "").strip()
        if not token:
            return
        if not await self._ensure_pg_schema():
            return
        schema = self._app_schema()
        sql = f"""
        INSERT INTO {schema}.bot_subscribers(login, status, created_at, updated_at)
        VALUES($1, $2, NOW(), NOW())
        ON CONFLICT (login)
        DO UPDATE SET status = EXCLUDED.status, updated_at = NOW();
        """
        try:
            async with AppDb() as conn:
                await conn.execute(sql, token, status)
        except Exception as exc:
            logger.warning("⚠️ Не удалось сохранить статус {} для {} в Postgres: {}", status, token, exc)

    async def _pg_fetch_by_status(self, status: str) -> List[str]:
        """Читает пользователей по статусу из Postgres."""
        if not await self._ensure_pg_schema():
            return []
        schema = self._app_schema()
        sql = f"""
        SELECT login
        FROM {schema}.bot_subscribers
        WHERE status = $1
        ORDER BY updated_at DESC;
        """
        try:
            async with AppDb() as conn:
                rows = await conn.fetch(sql, status)
            return [str(row.get("login") or "").strip() for row in rows if str(row.get("login") or "").strip()]
        except Exception as exc:
            logger.warning("⚠️ Не удалось получить статус {} из Postgres: {}", status, exc)
            return []

    async def add_subscriber(self, login: str) -> None:
        """Добавляет подтвержденного подписчика в Redis и Postgres."""
        if not login:
            return
        client = self.redis_runtime.client
        if client is not None:
            try:
                client.sadd(self.key, login)
                client.zadd(self.subscribers_order_key, {login: time.time()})
            except Exception as exc:
                logger.warning("⚠️ Не удалось добавить подписчика {} в Redis: {}", login, exc)
        await self._pg_upsert_status(login, "subscribed")

    async def remove_subscriber(self, login: str) -> None:
        """Удаляет подписчика и фиксирует статус `removed`."""
        if not login:
            return
        client = self.redis_runtime.client
        if client is not None:
            try:
                client.srem(self.key, login)
                client.zrem(self.subscribers_order_key, login)
            except Exception as exc:
                logger.warning("⚠️ Не удалось удалить подписчика {} из Redis: {}", login, exc)
        await self._pg_upsert_status(login, "removed")

    async def get_all_subscribers(self) -> List[str]:
        """Возвращает объединенный список подписчиков из Redis и PostgreSQL."""
        try:
            redis_values = self._read_redis_bucket(self.key, self.subscribers_order_key)
        except Exception as exc:
            logger.warning("⚠️ Не удалось прочитать подписчиков: {}", exc)
            redis_values = []
        pg_values = await self._pg_fetch_by_status("subscribed")
        merged = self._normalize_logins(pg_values + redis_values)
        return [token for token in merged if self._is_email_login(token)]

    async def add_pending(self, login: str) -> None:
        """Добавляет пользователя в очередь ожидания."""
        if not login:
            return
        client = self.redis_runtime.client
        if client is not None:
            try:
                client.sadd(self.pending_key, login)
                client.zadd(self.pending_order_key, {login: time.time()})
            except Exception as exc:
                logger.warning("⚠️ Не удалось добавить заявку {} в Redis: {}", login, exc)
        await self._pg_upsert_status(login, "pending")

    async def remove_pending(self, login: str) -> None:
        """Удаляет пользователя из очереди ожидания."""
        if not login:
            return
        client = self.redis_runtime.client
        if client is not None:
            try:
                client.srem(self.pending_key, login)
                client.zrem(self.pending_order_key, login)
            except Exception as exc:
                logger.warning("⚠️ Не удалось удалить заявку {} из Redis: {}", login, exc)
        await self._pg_upsert_status(login, "removed")

    async def get_all_pending(self) -> List[str]:
        """Возвращает список пользователей в ожидании."""
        try:
            redis_values = self._read_redis_bucket(self.pending_key, self.pending_order_key)
        except Exception as exc:
            logger.warning("⚠️ Не удалось прочитать заявки: {}", exc)
            redis_values = []
        pg_values = await self._pg_fetch_by_status("pending")
        return self._normalize_logins(pg_values + redis_values)

    async def cleanup_non_email_recipients(self, dry_run: bool = True) -> dict:
        """Удаляет не-email значения из подписчиков и pending, не затрагивая aliases."""
        try:
            redis_subscribers = self._read_redis_bucket(self.key, self.subscribers_order_key)
        except Exception as exc:
            logger.warning("⚠️ Не удалось прочитать Redis подписчиков для cleanup: {}", exc)
            redis_subscribers = []
        try:
            redis_pending = self._read_redis_bucket(self.pending_key, self.pending_order_key)
        except Exception as exc:
            logger.warning("⚠️ Не удалось прочитать Redis pending для cleanup: {}", exc)
            redis_pending = []

        pg_subscribers = await self._pg_fetch_by_status("subscribed")
        pg_pending = await self._pg_fetch_by_status("pending")

        raw_subscribers = self._normalize_logins(pg_subscribers + redis_subscribers)
        raw_pending = self._normalize_logins(pg_pending + redis_pending)

        invalid_subscribers = [v for v in raw_subscribers if not self._is_email_login(v)]
        invalid_pending = [v for v in raw_pending if not self._is_email_login(v)]

        if not dry_run:
            for login in invalid_subscribers:
                await self.remove_subscriber(login)
            for login in invalid_pending:
                await self.remove_pending(login)

        return {
            "dry_run": bool(dry_run),
            "subscribers_total": len(raw_subscribers),
            "pending_total": len(raw_pending),
            "invalid_subscribers": invalid_subscribers,
            "invalid_pending": invalid_pending,
            "removed_subscribers": [] if dry_run else list(invalid_subscribers),
            "removed_pending": [] if dry_run else list(invalid_pending),
        }

    async def save_aliases(self, primary_login: str, aliases: List[str]) -> None:
        """Сохраняет алиасы."""
        key_login = str(primary_login or "").strip()
        if not key_login:
            return
        values = [str(v).strip() for v in aliases if str(v).strip()]
        if not values:
            return
        client = self.redis_runtime.client
        if client is None:
            return
        try:
            client.sadd(self._alias_key(key_login), *values)
        except Exception as exc:
            logger.warning("⚠️ Не удалось сохранить aliases для {}: {}", key_login, exc)

    async def get_aliases(self, primary_login: str) -> List[str]:
        """Возвращает алиасы."""
        key_login = str(primary_login or "").strip()
        if not key_login:
            return []
        client = self.redis_runtime.client
        if client is None:
            return []
        try:
            values = client.smembers(self._alias_key(key_login)) or set()
            return [str(v).strip() for v in values if str(v).strip()]
        except Exception as exc:
            logger.warning("⚠️ Не удалось получить aliases для {}: {}", key_login, exc)
            return []
