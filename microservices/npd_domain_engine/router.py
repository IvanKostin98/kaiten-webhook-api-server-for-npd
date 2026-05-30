from typing import Any, Dict

from connection.kaiten.client import KaitenClient
from connection.redis.runtime import RedisRuntime
from core.config import settings
from microservices.npd_domain_engine.checklist_engine.router import ChecklistRouter
from microservices.npd_domain_engine.webhook_payload import card_id_from_payload, envelope_payload
from microservices.npd_domain_engine.responsible_engine.router import ResponsibleRouter
from microservices.npd_domain_engine.scheduling_engine.router import SchedulingRouter
from connection.redis.trigger_hold import TriggerHoldStore


class DomainPipelineRouter:
    """Последовательная обработка карточки под одним Redis-lock без гонок между сервисами."""

    _STOP_STATUSES = frozenset({"deferred", "locked", "error"})

    def __init__(self, kaiten_client: KaitenClient):
        """Инициализирует экземпляр класса."""
        self.checklist_router = ChecklistRouter(kaiten_client)
        self.scheduling_router = SchedulingRouter(kaiten_client)
        self.responsible_router = ResponsibleRouter(kaiten_client)
        self.redis_runtime = RedisRuntime(required=settings.redis_required)

    @classmethod
    def _should_abort(cls, result: Any) -> bool:
        """Прерывание цепочки при блокировках / отложенной обработке / ошибке роутера."""
        if not isinstance(result, dict):
            return False
        status = str(result.get("status") or "").strip().lower()
        return status in cls._STOP_STATUSES

    async def process(self, command: Dict[str, Any]) -> Dict[str, Any]:
        """Обработка доменной команды под одним Redis-lock по card_id.

        Для `card:update` сначала пересчёт сроков (в т.ч. при переходе в «В работе»),
        затем чеклист (goals_done / схлопывание / авто-«Готово»), затем ответственные —
        чтобы отложенный чеклист не блокировал проставление due_date.

        Для `checklist_item:update` порядок прежний: чеклист → сроки → ответственные.
        """
        payload = envelope_payload(command)
        event = payload.get("event")
        card_id = card_id_from_payload(payload)
        blocking = settings.redis_scheduling_lock_blocking_timeout_sec

        with self.redis_runtime.card_lock(
            card_id,
            scope="card-flow",
            blocking_timeout_sec=blocking,
        ) as acquired:
            if not acquired:
                return {"status": "locked", "event": event, "card_id": card_id}

            holds = TriggerHoldStore(self.redis_runtime)
            if card_id and holds.is_held(str(card_id)):
                return {
                    "status": "deferred",
                    "event": event,
                    "card_id": card_id,
                    "reason": "trigger_hold",
                }

            if event == "card:update":
                changes = ((payload.get("data") or {}).get("changes") or {})
                if "goals_done" in changes and card_id:
                    await self.checklist_router.manager._uncheck_top_level_parents_with_open_children(
                        str(card_id)
                    )

                scheduling_result = await self.scheduling_router.process(command, acquire_card_lock=False)
                if self._should_abort(scheduling_result):
                    return scheduling_result

                checklist_result = await self.checklist_router.process(command, acquire_card_lock=False)
                if self._should_abort(checklist_result):
                    return checklist_result
            else:
                checklist_result = await self.checklist_router.process(command, acquire_card_lock=False)
                if self._should_abort(checklist_result):
                    return checklist_result

                scheduling_result = await self.scheduling_router.process(command, acquire_card_lock=False)
                if self._should_abort(scheduling_result):
                    return scheduling_result

            responsible_result = await self.responsible_router.process(command, acquire_card_lock=False)
            if self._should_abort(responsible_result):
                return responsible_result

            return {
                "status": "processed",
                "event": event,
                "card_id": card_id or None,
                "results": {
                    "checklist": checklist_result,
                    "scheduling": scheduling_result,
                    "responsible": responsible_result,
                },
            }
