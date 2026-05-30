from typing import Any, Dict, Optional
import uuid

from loguru import logger

from core.utils.webhook_actor_filter import extract_system_webhook_actor, is_system_webhook_actor
from core.config import settings
from connection.kaiten.client import KaitenClient
from connection.kafka.publisher import KafkaPublisher
from microservices.npd_workflow_engine.domain_publish_route import resolve_domain_commands_publish_topic
from microservices.npd_workflow_engine.handlers.board_migration_handler import BoardMigrationHandler
from microservices.npd_workflow_engine.handlers.card_move_handler import CardMoveHandler
from microservices.npd_workflow_engine.handlers.create_new_card_handler import UnionTableForCommentsHandler
from microservices.npd_workflow_engine.webhook_ingest_policy import evaluate_user_webhook_acceptance


class WorkflowRouter:
    """Маршрутизирует события workflow по обработчикам и топикам команд."""

    def __init__(self, kaiten_client: KaitenClient):
        """Инициализирует экземпляр класса."""
        self.kaiten_client = kaiten_client
        self.publisher = KafkaPublisher()
        self.handlers = {
            "card:update": [
                CardMoveHandler(kaiten_client),
                BoardMigrationHandler(kaiten_client),
            ],
            "card:add": [
                UnionTableForCommentsHandler(kaiten_client),
            ],
        }

    async def process(self, envelope: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """Выполняет обработку входящей команды workflow-engine."""
        payload = envelope.get("raw", envelope)
        webhook_event = payload.get("event")
        if (
            webhook_event in {"card:add", "card:update", "checklist_item:update"}
            and is_system_webhook_actor(payload)
        ):
            if webhook_event == "card:add":
                card_id = str(payload.get("data", {}).get("id") or "")
            else:
                card_id = str(
                    payload.get("data", {}).get("old", {}).get("id")
                    or payload.get("data", {}).get("card_id")
                    or ""
                )
            actor = extract_system_webhook_actor(payload)
            logger.debug(
                "Process|SystemWebhookSkipped|engine=workflow|event={}|card_id={}|actor={}",
                webhook_event,
                card_id or "none",
                actor,
            )
            return {"status": "ignored", "event": webhook_event, "reason": "system_actor_skipped"}

        if settings.webhook_ingest_strict_mode:
            ok, policy_reason = await evaluate_user_webhook_acceptance(payload, self.kaiten_client)
            if not ok:
                logger.debug(
                    "Process|WebhookIngestRejected|engine=workflow|event={}|reason={}",
                    webhook_event,
                    policy_reason,
                )
                return {
                    "status": "ignored",
                    "event": webhook_event,
                    "reason": "ingest_policy_rejected",
                    "detail": policy_reason,
                }

        if webhook_event == "card:update":
            data = payload.get("data", {}) or {}
            old_data = data.get("old", {}) or {}
            changes = data.get("changes", {}) or {}
            new_column_id = changes.get("column_id")
            old_column_id = old_data.get("column_id")
            if new_column_id is None or str(new_column_id) == str(old_column_id):
                self._publish_domain_commands(payload)
                return {"status": "published_only", "event": webhook_event, "results": []}

        handlers = self.handlers.get(webhook_event, [])
        if not handlers:
            self._publish_domain_commands(payload)
            return {"status": "published_only", "event": webhook_event, "results": []}

        results = []
        for handler in handlers:
            try:
                result = await handler.handle(payload)
                if result:
                    results.append(result)
            except Exception as exc:
                logger.error(f"❌ Workflow handler error in {handler.__class__.__name__}: {exc}")
        self._publish_domain_commands(payload)
        return {"status": "processed", "event": webhook_event, "results": results}

    @staticmethod
    def _card_update_triggers_domain(payload: Dict[str, Any]) -> bool:
        """True, если card:update должно попасть в доменную обработку (чеклист / сроки / ответственные)."""
        changes = payload.get("data", {}).get("changes", {}) or {}
        return bool(
            "goals_done" in changes
            or any(key in changes for key in ("column_id", "planned_start", "board_id")),
        )

    def _publish_domain_commands(self, payload: Dict[str, Any]) -> None:
        """Публикует доменную команду в топик MAIN или TRIGGER (см. domain_publish_route)."""
        event = payload.get("event")
        if event == "card:update":
            if not self._card_update_triggers_domain(payload):
                return
        elif event not in {"checklist_item:update", "card:add"}:
            return
        command = {
            "event": event,
            "payload": payload,
            # Уникальный id команды нужен, чтобы dedup в consumer не гасил
            # легитимные повторные события с одинаковым payload.
            "command_id": str(uuid.uuid4()),
        }
        topic = resolve_domain_commands_publish_topic(payload)
        self.publisher.publish(topic, command)

