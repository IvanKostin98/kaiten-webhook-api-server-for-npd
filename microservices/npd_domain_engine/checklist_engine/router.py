from typing import Any, Dict, Optional

from loguru import logger

from connection.kaiten.client import KaitenClient
from connection.redis.runtime import RedisRuntime
from core.config import settings
from core.utils.webhook_actor_filter import extract_system_webhook_actor, is_system_webhook_actor
from microservices.npd_domain_engine.checklist_engine.checklist_manager import ChecklistManager


class ChecklistRouter:
    """Маршрутизатор чек-листового сервиса."""

    def __init__(self, kaiten_client: KaitenClient):
        # В checklist-сервисе оставляем только чеклистовую логику,
        # пересчет сроков выполняет отдельный scheduling-сервис.
        """Инициализирует экземпляр класса."""
        self.manager = ChecklistManager(kaiten_client, enable_scheduling=False)
        self.redis_runtime = RedisRuntime(required=settings.redis_required)

    async def process(
        self,
        command: Dict[str, Any],
        *,
        acquire_card_lock: bool = True,
    ) -> Optional[Dict[str, Any]]:
        """Выполняет обработку входящей команды checklist-engine."""
        payload = command.get("payload", command)
        event = payload.get("event")
        if event not in {"card:update", "checklist_item:update"}:
            return {"status": "ignored", "event": event}
        if is_system_webhook_actor(payload):
            card_id = str(
                payload.get("data", {}).get("old", {}).get("id")
                or payload.get("data", {}).get("card_id")
                or ""
            )
            actor = extract_system_webhook_actor(payload)
            logger.debug(
                "Process|SystemWebhookSkipped|engine=checklist|event={}|card_id={}|actor={}",
                event,
                card_id or "none",
                actor,
            )
            return {"status": "ignored", "event": event, "reason": "system_actor_skipped"}

        card_id = str(
            payload.get("data", {}).get("old", {}).get("id")
            or payload.get("data", {}).get("card_id")
            or ""
        )
        try:

            async def _handle() -> Optional[Dict[str, Any]]:
                result = await self.manager.handle(payload)
                if isinstance(result, dict):
                    result_status = str(result.get("status") or "").strip().lower()
                    if result_status in {"deferred", "locked"}:
                        return result
                return {"status": "processed", "event": event, "result": result}

            if acquire_card_lock:
                with self.redis_runtime.card_lock(card_id, scope="card-flow") as acquired:
                    if not acquired:
                        return {"status": "locked", "event": event, "card_id": card_id}
                    return await _handle()
            return await _handle()
        except Exception as exc:
            logger.error(f"❌ Checklist router error: {exc}")
            return {"status": "error", "event": event}

