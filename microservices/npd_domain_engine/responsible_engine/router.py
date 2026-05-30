from typing import Any, Dict

from loguru import logger

from connection.kaiten.client import KaitenClient
from connection.redis.runtime import RedisRuntime
from core.config import settings
from core.utils.webhook_actor_filter import extract_system_webhook_actor, is_system_webhook_actor
from microservices.npd_domain_engine.responsible_engine.card_responsible_handler import CardResponsibleHandler
from microservices.npd_domain_engine.webhook_payload import card_id_from_payload


class ResponsibleRouter:
    """Маршрутизирует команды назначения ответственных по карточке."""

    def __init__(self, kaiten_client: KaitenClient):
        """Инициализирует экземпляр класса."""
        self.handler = CardResponsibleHandler(kaiten_client)
        self.redis_runtime = RedisRuntime(required=settings.redis_required)

    async def process(
        self,
        command: Dict[str, Any],
        *,
        acquire_card_lock: bool = True,
    ) -> Dict[str, Any]:
        """Выполняет обработку входящей команды responsible-engine."""
        payload = command.get("payload", command)
        event = payload.get("event")

        if event == "checklist_item:update":
            cid = card_id_from_payload(payload)
            if is_system_webhook_actor(payload):
                actor = extract_system_webhook_actor(payload)
                logger.debug(
                    "Process|SystemWebhookSkipped|engine=responsible|event={}|card_id={}|actor={}",
                    event,
                    cid or "none",
                    actor,
                )
                return {"status": "ignored", "event": event, "reason": "system_actor_skipped"}

            async def _catch_up() -> Dict[str, Any]:
                result = await self.handler.handle_catch_up_if_needed(cid)
                status = "processed" if result else "ignored"
                return {"status": status, "event": event, "card_id": cid or None, "result": result}

            if acquire_card_lock:
                with self.redis_runtime.card_lock(cid, scope="card-flow") as acquired:
                    if not acquired:
                        return {"status": "locked", "event": event, "card_id": cid}
                    return await _catch_up()
            return await _catch_up()

        if event != "card:update":
            return {"status": "ignored", "event": event}
        card_id = str(payload.get("data", {}).get("old", {}).get("id") or "")
        if is_system_webhook_actor(payload):
            actor = extract_system_webhook_actor(payload)
            logger.debug(
                "Process|SystemWebhookSkipped|engine=responsible|event={}|card_id={}|actor={}",
                event,
                card_id or "none",
                actor,
            )
            return {"status": "ignored", "event": event, "reason": "system_actor_skipped"}

        async def _handle() -> Dict[str, Any]:
            result = await self.handler.handle(payload)
            return {"status": "processed", "event": event, "result": result}

        if acquire_card_lock:
            with self.redis_runtime.card_lock(card_id, scope="card-flow") as acquired:
                if not acquired:
                    return {"status": "locked", "event": event, "card_id": card_id}
                return await _handle()
        return await _handle()

