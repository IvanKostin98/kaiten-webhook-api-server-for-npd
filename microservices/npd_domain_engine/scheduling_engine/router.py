from typing import Any, Dict

from loguru import logger

from connection.kaiten.client import KaitenClient
from connection.redis.runtime import RedisRuntime
from core.config import settings
from core.utils.webhook_actor_filter import extract_system_webhook_actor, is_system_webhook_actor
from microservices.npd_domain_engine.scheduling_engine.checklist_scheduler import ChecklistScheduler


class SchedulingRouter:
    """Маршрутизирует команды scheduling и запускает пересчет сроков."""

    def __init__(self, kaiten_client: KaitenClient):
        """Инициализирует экземпляр класса."""
        self.scheduler = ChecklistScheduler(kaiten_client)
        self.redis_runtime = RedisRuntime(required=settings.redis_required)

    async def process(
        self,
        command: Dict[str, Any],
        *,
        acquire_card_lock: bool = True,
    ) -> Dict[str, Any]:
        """Выполняет обработку входящей команды scheduling-engine."""
        payload = command.get("payload", command)
        event = payload.get("event")
        card_id = str(payload.get("data", {}).get("old", {}).get("id") or payload.get("data", {}).get("card_id") or "")
        command_id = str(command.get("command_id") or "")
        if event in {"card:update", "checklist_item:update"} and is_system_webhook_actor(payload):
            actor = extract_system_webhook_actor(payload)
            logger.debug(
                "Process|SystemWebhookSkipped|engine=scheduling|event={}|card_id={}|actor={}|command_id={}",
                event,
                card_id or "none",
                actor,
                command_id or "none",
            )
            return {
                "status": "ignored",
                "event": event,
                "card_id": card_id,
                "reason": "system_actor_skipped",
            }
        if event == "card:update" and not self._is_relevant_card_update(payload):
            return {
                "status": "ignored",
                "event": event,
                "card_id": card_id,
                "reason": "irrelevant_card_update",
            }
        logger.debug(
            "📥 scheduling command received: command_id={}, event={}, card_id={}",
            command_id or "none",
            event,
            card_id or "none",
        )

        async def _dispatch() -> Dict[str, Any]:
            if self.scheduler.cascade_debounce_service.is_enabled():
                await self.scheduler.cascade_debounce_service.flush_due_branches(limit=32)
            if event == "card:update":
                result = await self.scheduler.handle_card_update(payload)
                stage_action = (result.get("stage_result") or {}).get("action") if isinstance(result, dict) else "none"
                overdue_action = (result.get("overdue_result") or {}).get("action") if isinstance(result, dict) else "none"
                logger.debug(
                    "📤 scheduling card:update processed: command_id={}, card_id={}, result_action={}, stage_action={}, overdue_action={}",
                    command_id or "none",
                    card_id or "none",
                    (result or {}).get("action") if isinstance(result, dict) else "none",
                    stage_action or "none",
                    overdue_action or "none",
                )
                return {"status": "processed", "event": event, "result": result}
            if event == "checklist_item:update":
                result = await self.scheduler.handle_checklist_item_update(payload)
                return {"status": "processed", "event": event, "result": result}
            return {"status": "ignored", "event": event}

        if acquire_card_lock:
            with self.redis_runtime.card_lock(
                card_id,
                scope="card-flow",
                blocking_timeout_sec=settings.redis_scheduling_lock_blocking_timeout_sec,
            ) as acquired:
                if not acquired:
                    logger.warning("⚠️ scheduling lock not acquired: card_id={}, event={}", card_id, event)
                    return {"status": "locked", "event": event, "card_id": card_id}
                return await _dispatch()
        return await _dispatch()

    @staticmethod
    def _is_relevant_card_update(payload: Dict[str, Any]) -> bool:
        """Проверяет, влияет ли изменение карточки на планирование."""
        changes = payload.get("data", {}).get("changes", {}) or {}
        return any(key in changes for key in ("column_id", "planned_start", "goals_done"))

