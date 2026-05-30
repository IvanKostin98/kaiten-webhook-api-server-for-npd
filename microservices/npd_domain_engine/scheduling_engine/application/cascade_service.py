from typing import Any, Dict, List, Optional, Set

from core.config import settings


class SchedulingCascadeService:
    """Сервис каскадной обработки задержек между связанными карточками."""

    def __init__(self, scheduler):
        """Инициализирует экземпляр класса."""
        self.scheduler = scheduler

    async def extract_successor_ids(
        self,
        card: Dict[str, Any],
        current_card_id: str,
        cache_context: Optional[Dict[str, Dict[str, Dict[str, Any]]]] = None,
    ) -> List[str]:
        """Возвращает идентификаторы карточек-последователей."""
        ids: List[str] = []
        seen: Set[str] = set()
        current_id = str(current_card_id)

        for successor in card.get("plannedSuccessors") or []:
            if not isinstance(successor, dict):
                continue
            sid = str(successor.get("id") or "").strip()
            if not sid or sid in seen:
                continue
            scard = await self.scheduler._get_card_cached(sid, cache_context=cache_context)
            if not scard or self.scheduler._is_card_fully_completed(scard):
                continue
            seen.add(sid)
            ids.append(sid)

        if ids:
            self.scheduler._debug_log("Business|CascadePlannedSuccessors|card={}|ids={}", current_id, ",".join(ids))
        else:
            self.scheduler._debug_log("Business|CascadeNoSuccessors|card={}|reason=no_planned_successors", current_id)
        return ids

    @staticmethod
    def cap_overdue_shift_business_days(overdue: int, debug_log) -> int:
        """Ограничивает максимальный сдвиг по просрочке."""
        cap = settings.scheduling_max_overdue_shift_business_days
        if cap <= 0 or overdue <= cap:
            return overdue
        debug_log("Business|OverdueShiftCapped|requested={}|cap={}", overdue, cap)
        return cap

