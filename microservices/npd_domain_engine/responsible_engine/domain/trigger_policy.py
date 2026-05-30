from dataclasses import dataclass
from typing import Optional

from microservices.npd_domain_engine.responsible_engine.domain.card_update_context import CardUpdateContext


@dataclass(frozen=True)
class TriggerDecision:
    """Результат оценки, нужно ли запускать назначение ответственных."""

    should_process: bool
    moved_to_work: bool
    needs_backfill_check: bool
    reason: str = ""


class ResponsibleTriggerPolicy:
    """Определяет, нужно ли запускать назначение ответственных."""

    def __init__(self, *, trigger_board_id: str, work_column_id: str):
        """Инициализирует экземпляр класса."""
        self.trigger_board_id = str(trigger_board_id)
        self.work_column_id = str(work_column_id)

    def evaluate(
        self,
        context: CardUpdateContext,
        moved_to_work: Optional[bool] = None,
        old_column_is_work: Optional[bool] = None,
    ) -> TriggerDecision:
        """Возвращает решение о запуске обработчика."""
        if context.board_id == self.trigger_board_id:
            return TriggerDecision(False, False, False, "trigger_board_excluded")

        if moved_to_work is None:
            moved_to_work = (
                bool(context.new_column_id)
                and context.new_column_id != context.old_column_id
                and context.new_column_id == self.work_column_id
            )

        if not old_column_is_work:
            old_column_is_work = context.old_column_id == self.work_column_id

        # Догон только по planned_start в «В работе». goals_done — зона scheduling, не волны ответственных.
        should_backfill = "planned_start" in context.changes

        if not moved_to_work and not should_backfill:
            return TriggerDecision(False, False, False, "not_relevant_changes")

        if not moved_to_work and should_backfill and not old_column_is_work:
            return TriggerDecision(False, False, False, "backfill_not_in_work")

        return TriggerDecision(True, moved_to_work, not moved_to_work, "")

