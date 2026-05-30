from __future__ import annotations

"""Хранилище метаданных чек-листа в Redis с резервом в Postgres."""

import json
import re
from typing import Any, Dict, Optional

import asyncpg
from loguru import logger

from connection.redis.runtime import RedisRuntime
from core.config import settings
from microservices.npd_domain_engine.checklist_engine.checklist_metadata import (
    normalize_launch_type,
    to_non_negative_int,
)

_SCHEMA_RE = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]*$")


class ChecklistMetadataStore:
    """Сервис хранения и чтения метаданных чек-листа."""

    def __init__(self, redis_runtime: Optional[RedisRuntime] = None):
        """Инициализирует хранилище и проверяет доступность внешних бекендов."""
        self.redis_runtime = redis_runtime or RedisRuntime(required=settings.redis_required)
        self._schema = self._resolve_schema()
        self._table = "npd_checklist_item_metadata"
        self._pg_schema_ready = False
        self._pg_warned = False
        self._redis_warned = False
        self._pg_enabled = bool(
            settings.app_host
            and settings.app_port
            and settings.app_db
            and settings.app_user
        )

    def _resolve_schema(self) -> str:
        """Определяет схему."""
        raw = str(settings.app_scheme or "public").strip()
        if not _SCHEMA_RE.match(raw):
            logger.warning(
                "⚠️ Некорректное имя схемы APP_SCHEME='{}', используем 'public'",
                raw,
            )
            return "public"
        return raw

    def _redis_key(self, card_id: str) -> str:
        """Формирует Redis-ключ для метаданных карточки."""
        return f"{settings.redis_key_prefix}:checklist-metadata:{card_id}"

    @staticmethod
    def _normalize_metadata_map(raw: Any) -> Dict[str, Dict[str, Any]]:
        """Нормализует карту метаданных по пунктам."""
        if not isinstance(raw, dict):
            return {}
        normalized: Dict[str, Dict[str, Any]] = {}
        for raw_item_id, raw_meta in raw.items():
            item_id = str(raw_item_id or "").strip()
            if not item_id or not isinstance(raw_meta, dict):
                continue
            normalized[item_id] = {
                "responsible": str(raw_meta.get("responsible") or "").strip(),
                "launch_type": normalize_launch_type(raw_meta.get("launch_type", "последовательно")),
                "days": to_non_negative_int(raw_meta.get("days")),
            }
        return normalized

    def _read_redis_payload(self, card_id: str) -> Optional[str]:
        """Читает payload из Redis и декодирует JSON."""
        client = self.redis_runtime.client
        if client is None:
            return None
        try:
            raw = client.get(self._redis_key(card_id))
        except Exception as exc:
            if not self._redis_warned:
                logger.warning("⚠️ Redis metadata read degraded: {}", exc)
                self._redis_warned = True
            return None
        if raw is None:
            return None
        if isinstance(raw, bytes):
            return raw.decode("utf-8")
        return str(raw)

    def _write_redis_payload(self, card_id: str, payload_json: str) -> bool:
        """Записывает JSON payload в Redis."""
        client = self.redis_runtime.client
        if client is None:
            return False
        try:
            ttl = max(0, int(settings.checklist_metadata_redis_ttl_sec))
            if ttl > 0:
                client.set(self._redis_key(card_id), payload_json, ex=ttl)
            else:
                client.set(self._redis_key(card_id), payload_json)
            return True
        except Exception as exc:
            if not self._redis_warned:
                logger.warning("⚠️ Redis metadata write degraded: {}", exc)
                self._redis_warned = True
            return False

    async def _open_pg(self) -> Optional[asyncpg.Connection]:
        """Открывает соединение с Postgres при доступной конфигурации."""
        if not self._pg_enabled:
            return None
        try:
            return await asyncpg.connect(
                host=settings.app_host,
                port=int(settings.app_port or 5432),
                database=settings.app_db,
                user=settings.app_user,
                password=settings.app_password,
                timeout=2,
                command_timeout=5,
            )
        except Exception as exc:
            if not self._pg_warned:
                logger.warning("⚠️ Postgres metadata unavailable: {}", exc)
                self._pg_warned = True
            return None

    async def _ensure_pg_schema(self, conn: asyncpg.Connection) -> None:
        """Проверяет наличие служебной схемы в Postgres."""
        if self._pg_schema_ready:
            return
        s = self._schema
        t = self._table
        await conn.execute(f'CREATE SCHEMA IF NOT EXISTS "{s}"')
        await conn.execute(
            f'''
            CREATE TABLE IF NOT EXISTS "{s}"."{t}" (
                card_id TEXT PRIMARY KEY,
                metadata_json JSONB NOT NULL,
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
            '''
        )
        await conn.execute(
            f'''
            CREATE INDEX IF NOT EXISTS idx_npd_checklist_item_metadata_updated_at
            ON "{s}"."{t}" (updated_at DESC)
            '''
        )
        self._pg_schema_ready = True

    async def _load_from_pg(self, card_id: str) -> Optional[Dict[str, Dict[str, Any]]]:
        """Загружает метаданные карточки из Postgres."""
        conn = await self._open_pg()
        if conn is None:
            return None
        try:
            await self._ensure_pg_schema(conn)
            row = await conn.fetchrow(
                f'SELECT metadata_json FROM "{self._schema}"."{self._table}" WHERE card_id = $1',
                str(card_id),
            )
            if not row:
                return {}
            return self._normalize_metadata_map(row.get("metadata_json"))
        except Exception as exc:
            if not self._pg_warned:
                logger.warning("⚠️ Postgres metadata read degraded: {}", exc)
                self._pg_warned = True
            return None
        finally:
            await conn.close()

    async def _save_to_pg(self, card_id: str, payload_json: str) -> bool:
        """Сохраняет метаданные карточки в Postgres."""
        conn = await self._open_pg()
        if conn is None:
            return False
        try:
            await self._ensure_pg_schema(conn)
            await conn.execute(
                f'''
                INSERT INTO "{self._schema}"."{self._table}" (card_id, metadata_json, updated_at)
                VALUES ($1, $2::jsonb, NOW())
                ON CONFLICT (card_id) DO UPDATE SET
                    metadata_json = EXCLUDED.metadata_json,
                    updated_at = NOW()
                ''',
                str(card_id),
                payload_json,
            )
            return True
        except Exception as exc:
            if not self._pg_warned:
                logger.warning("⚠️ Postgres metadata write degraded: {}", exc)
                self._pg_warned = True
            return False
        finally:
            await conn.close()

    async def load_card_metadata(self, card_id: str) -> Dict[str, Dict[str, Any]]:
        """Загружает карточку метаданные."""
        sid = str(card_id or "").strip()
        if not sid:
            return {}

        raw_redis = self._read_redis_payload(sid)
        if raw_redis is not None:
            try:
                parsed = json.loads(raw_redis)
            except json.JSONDecodeError:
                parsed = {}
            return self._normalize_metadata_map(parsed)

        from_pg = await self._load_from_pg(sid)
        if from_pg is None:
            return {}
        if from_pg:
            payload_json = json.dumps(from_pg, ensure_ascii=False, separators=(",", ":"))
            self._write_redis_payload(sid, payload_json)
        return from_pg

    async def save_card_metadata(self, card_id: str, metadata_by_item_id: Dict[str, Dict[str, Any]]) -> bool:
        """Сохраняет карточку метаданные."""
        sid = str(card_id or "").strip()
        if not sid:
            return False
        normalized = self._normalize_metadata_map(metadata_by_item_id)
        payload_json = json.dumps(normalized, ensure_ascii=False, separators=(",", ":"))

        redis_ok = self._write_redis_payload(sid, payload_json)
        pg_ok = await self._save_to_pg(sid, payload_json)
        return bool(redis_ok or pg_ok)

    async def has_card_metadata(self, card_id: str) -> bool:
        """Проверяет карточку метаданные."""
        data = await self.load_card_metadata(card_id)
        return bool(data)

