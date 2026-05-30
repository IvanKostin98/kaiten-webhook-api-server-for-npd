"""Redis-маркеры «trigger-board занят»: домен откладывает обработку до снятия hold."""

from __future__ import annotations

from typing import Iterable, Optional

from loguru import logger

from core.config import settings
from connection.redis.runtime import RedisRuntime


class TriggerHoldStore:
    """Удержание карточек workflow/trigger-обработчиком до завершения долгих операций."""

    def __init__(self, redis_runtime: RedisRuntime) -> None:
        self._redis = redis_runtime

    def _client(self):
        return getattr(self._redis, "client", None)

    def _key(self, card_id: str) -> str:
        return f"{settings.redis_key_prefix}:trigger-hold:{card_id}"

    def hold_cards(self, card_ids: Iterable[Optional[str]]) -> None:
        client = self._client()
        if client is None:
            return
        ttl = max(1, int(settings.redis_trigger_hold_ttl_sec))
        for raw in card_ids:
            cid = str(raw or "").strip()
            if not cid:
                continue
            try:
                client.set(self._key(cid), "1", ex=ttl)
            except Exception as exc:
                logger.warning("TriggerHold hold degraded card_id={}: {}", cid, exc)

    def release_cards(self, card_ids: Iterable[Optional[str]]) -> None:
        client = self._client()
        if client is None:
            return
        for raw in card_ids:
            cid = str(raw or "").strip()
            if not cid:
                continue
            try:
                client.delete(self._key(cid))
            except Exception as exc:
                logger.warning("TriggerHold release degraded card_id={}: {}", cid, exc)

    def is_held(self, card_id: Optional[str]) -> bool:
        cid = str(card_id or "").strip()
        client = self._client()
        if not cid or client is None:
            return False
        try:
            return bool(client.exists(self._key(cid)))
        except Exception as exc:
            logger.warning("TriggerHold exists degraded card_id={}: {}", cid, exc)
            return False
