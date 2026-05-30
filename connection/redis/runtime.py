import hashlib
import json
from contextlib import contextmanager
from typing import Any, Dict, Iterator, Optional

from loguru import logger

from core.alerts import publish_alert
from core.config import settings

try:
    from redis import Redis
except Exception:  # pragma: no cover
    Redis = None

_connection_info_logged = False


def _log_connection_ready_once() -> None:
    """INFO о успешном подключении — один раз на процесс, без спама при каждом RedisRuntime()."""
    global _connection_info_logged
    if _connection_info_logged:
        return
    _connection_info_logged = True
    logger.info("✅ Redis runtime подключен")


class RedisRuntime:
    """Обертка над Redis для dedup и распределенных блокировок."""

    def __init__(self, required: bool = False):
        """Инициализирует экземпляр класса."""
        self.client = None
        if Redis is None:
            msg = "⚠️ Пакет redis недоступен: dedup/lock отключены"
            if required:
                publish_alert(
                    level="error",
                    title="Redis runtime unavailable",
                    message=msg,
                    service="redis-runtime",
                )
                raise RuntimeError(msg)
            logger.warning(msg)
            publish_alert(
                level="warning",
                title="Redis package unavailable",
                message=msg,
                service="redis-runtime",
            )
            return
        try:
            self.client = Redis(
                host=settings.redis_host,
                port=settings.redis_port,
                db=settings.redis_db,
                password=settings.redis_password,
                ssl=settings.redis_ssl,
                decode_responses=True,
                socket_connect_timeout=3,
                socket_timeout=3,
            )
            self.client.ping()
            _log_connection_ready_once()
        except Exception as exc:
            msg = f"⚠️ Redis недоступен, работаем без lock/dedup: {exc}"
            if required:
                publish_alert(
                    level="error",
                    title="Redis connection failed",
                    message=msg,
                    service="redis-runtime",
                )
                raise RuntimeError(msg)
            logger.warning(msg)
            publish_alert(
                level="warning",
                title="Redis degraded mode",
                message=msg,
                service="redis-runtime",
            )
            self.client = None

    def dedup_once(self, scope: str, payload: Dict[str, Any]) -> bool:
        """Возвращает `True` для нового события и `False` для дубликата."""
        if self.client is None:
            return True
        raw = json.dumps(payload, sort_keys=True, ensure_ascii=False)
        digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()
        key = f"{settings.redis_key_prefix}:dedup:{scope}:{digest}"
        try:
            return bool(self.client.set(key, "1", ex=settings.redis_dedup_ttl_sec, nx=True))
        except Exception as exc:
            logger.warning(f"⚠️ Redis dedup degraded ({scope}): {exc}")
            return True

    @contextmanager
    def card_lock(
        self,
        card_id: Optional[str],
        scope: str = "schedule",
        blocking_timeout_sec: Optional[float] = None,
    ) -> Iterator[bool]:
        """Выдает lock по `card_id` и возвращает признак его захвата."""
        if not card_id or self.client is None:
            yield True
            return
        key = f"{settings.redis_key_prefix}:lock:{scope}:{card_id}"
        lock = self.client.lock(
            key,
            timeout=settings.redis_lock_ttl_sec,
            blocking_timeout=(
                settings.redis_lock_blocking_timeout_sec
                if blocking_timeout_sec is None
                else float(blocking_timeout_sec)
            ),
        )
        acquired = False
        degraded = False
        try:
            acquired = bool(lock.acquire())
        except Exception as exc:
            logger.warning(f"⚠️ Redis card lock degraded ({scope}:{card_id}): {exc}")
            degraded = True
        try:
            yield True if degraded else acquired
        finally:
            if acquired:
                try:
                    lock.release()
                except Exception:
                    pass

    @contextmanager
    def leader_lock(self, scope: str, ttl_sec: int = 60) -> Iterator[bool]:
        """Лидер-лок для периодических задач (cron/sync)."""
        if self.client is None:
            yield True
            return
        key = f"{settings.redis_key_prefix}:leader:{scope}"
        lock = self.client.lock(key, timeout=ttl_sec, blocking_timeout=1)
        acquired = False
        degraded = False
        try:
            acquired = bool(lock.acquire())
        except Exception as exc:
            logger.warning(f"⚠️ Redis leader lock degraded ({scope}): {exc}")
            degraded = True
        try:
            yield True if degraded else acquired
        finally:
            if acquired:
                try:
                    lock.release()
                except Exception:
                    pass

