import re
from datetime import datetime, time, timezone
from typing import Any, Dict, List

from loguru import logger
from core.utils.card_phase import resolve_card_phase
from core.utils.field_ownership import (
    FIELD_DUE_DATE,
    PHASE_QUEUE,
    SERVICE_SCHEDULING,
    can_write_field,
)


class ScheduleApplyService:
    """Применяет рассчитанные сроки к пунктам и карточке."""

    def __init__(self, scheduler):
        """Инициализирует экземпляр класса."""
        self.scheduler = scheduler
        self._board_columns_cache: Dict[str, Dict[str, str]] = {}

    def _extract_base_number(self, item_text: str) -> str:
        """Извлекает базовый номер."""
        clean_text = item_text.replace('\\[', '[').replace('\\]', ']')
        match = re.match(r'^(\d+)[\.\)\s]*', clean_text.strip())
        return match.group(1) if match else ""

    def _has_same_base_number(self, item_text: str, base_number: str) -> bool:
        """Проверяет совпадение базового номера пункта."""
        clean_text = item_text.replace('\\[', '[').replace('\\]', ']')
        match = re.match(r'^(\d+)\.\d+', clean_text.strip())
        item_base = match.group(1) if match else None
        if item_base:
            return item_base == base_number
        match = re.match(r'^(\d+)[\.\)\s]', clean_text.strip())
        return match and match.group(1) == base_number

    async def apply_schedule(
        self,
        card_id: str,
        schedule: List[Any],
        *,
        cascade_queue_shift: bool = False,
    ) -> Dict[str, Any]:
        """Применяет расписание к пунктам карточки."""
        updated = 0
        failed: List[str] = []
        
        # Получаем карточку, чтобы найти подпункты и тоже обновить им сроки
        if hasattr(self.scheduler, "_get_card_fresh"):
            card = await self.scheduler._get_card_fresh(card_id)
        elif hasattr(self.scheduler, "_get_card_cached"):
            card = await self.scheduler._get_card_cached(card_id)
        else:
            card = await self.scheduler.kaiten_client.get_card(card_id)
        sub_items_to_update = []
        
        if card:
            phase = await resolve_card_phase(
                card,
                get_board=self.scheduler.kaiten_client.get_board,
                cache=self._board_columns_cache,
            )
            if (
                phase
                and not can_write_field(SERVICE_SCHEDULING, phase, FIELD_DUE_DATE)
                and not (cascade_queue_shift and phase == PHASE_QUEUE)
            ):
                logger.debug(
                    "⏭️ apply_schedule skip: card_id={} phase={} ownership_guard",
                    card_id,
                    phase,
                )
                return {"attempted": len(schedule), "updated": 0, "failed_items": []}
            for entry in schedule:
                base_number = self._extract_base_number(entry.item_text)
                if not base_number:
                    continue
                for checklist in card.get("checklists", []):
                    for item in checklist.get("items", []):
                        if self.scheduler._is_child_item(item):
                            item_text = self.scheduler._get_item_text(item)
                            if self._has_same_base_number(item_text, base_number):
                                sub_items_to_update.append({
                                    "checklist_id": str(checklist.get("id")),
                                    "item_id": str(item.get("id")),
                                    "due_date": entry.due_date
                                })

        for entry in schedule:
            endpoint = f"/cards/{card_id}/checklists/{entry.checklist_id}/items/{entry.item_id}"
            res = await self.scheduler.kaiten_client._make_request(
                "PATCH",
                endpoint,
                {"due_date": entry.due_date.isoformat(), "notify": False},
            )
            if res is None:
                failed.append(entry.item_id)
            else:
                updated += 1
                
        fresh_card = None
        if hasattr(self.scheduler, "_get_card_fresh"):
            fresh_card = await self.scheduler._get_card_fresh(card_id)
        elif hasattr(self.scheduler, "_get_card_cached"):
            fresh_card = await self.scheduler._get_card_cached(card_id)
        existing_child_ids = {
            str(item.get("id"))
            for checklist in (fresh_card or {}).get("checklists", [])
            for item in checklist.get("items", [])
            if self.scheduler._is_child_item(item)
        }
        subitems_applied = 0
        subitems_skipped_missing = 0
        for sub_item in sub_items_to_update:
            if existing_child_ids and str(sub_item["item_id"]) not in existing_child_ids:
                subitems_skipped_missing += 1
                continue
            endpoint = f"/cards/{card_id}/checklists/{sub_item['checklist_id']}/items/{sub_item['item_id']}"
            await self.scheduler.kaiten_client._make_request(
                "PATCH",
                endpoint,
                {"due_date": sub_item['due_date'].isoformat(), "notify": False},
            )
            subitems_applied += 1

        if failed:
            logger.warning(
                "⚠️ Не удалось обновить due_date для {} пунктов карточки {}: {}",
                len(failed),
                card_id,
                ",".join(failed[:10]),
            )
        return {"attempted": len(schedule), "updated": updated, "failed_items": failed}

    async def sync_card_due_date(
        self,
        card_id: str,
        schedule: List[Any],
        *,
        cascade_queue_shift: bool = False,
    ) -> None:
        """Синхронизирует итоговый срок карточки по расписанию."""
        if not schedule:
            return
        final_due = max(item.due_date for item in schedule)
        payload: Dict[str, Any] = {"due_date": final_due.isoformat(), "notify": False}

        card: Dict[str, Any] | None = None
        if hasattr(self.scheduler, "_get_card_cached"):
            card = await self.scheduler._get_card_cached(card_id)
        elif hasattr(self.scheduler, "kaiten_client"):
            card = await self.scheduler.kaiten_client.get_card(card_id)

        if card and hasattr(self.scheduler, "_is_card_fully_completed"):
            if bool(self.scheduler._is_card_fully_completed(card)):
                today = datetime.now(timezone.utc).date()
                final_due_date = final_due.date() if hasattr(final_due, "date") else final_due
                if final_due_date > today:
                    final_due = today
                    payload["due_date"] = final_due.isoformat()
        if card:
            phase = await resolve_card_phase(
                card,
                get_board=self.scheduler.kaiten_client.get_board,
                cache=self._board_columns_cache,
            )
        else:
            phase = ""
        if card and phase and not can_write_field(SERVICE_SCHEDULING, phase, FIELD_DUE_DATE):
            if not (cascade_queue_shift and phase == PHASE_QUEUE):
                logger.debug(
                    "⏭️ sync_card_due_date skip: card_id={} phase={} ownership_guard",
                    card_id,
                    phase,
                )
                return

        old_planned_end = (card or {}).get("planned_end")
        if old_planned_end and hasattr(self.scheduler, "_format_shifted_timeline_date"):
            payload["planned_end"] = self.scheduler._format_shifted_timeline_date(old_planned_end, final_due)
        else:
            # Kaiten timeline-поля обычно ожидают datetime-формат, не просто YYYY-MM-DD.
            payload["planned_end"] = datetime.combine(
                final_due,
                time(18, 0),
                tzinfo=timezone.utc,
            ).isoformat().replace("+00:00", "Z")
        if card:
            cur_dd = str(card.get("due_date") or "").split("T")[0]
            new_dd = str(payload.get("due_date") or "").split("T")[0]
            if cur_dd == new_dd:
                cpe = card.get("planned_end")
                npe = payload.get("planned_end")
                if cpe and npe:
                    cs = str(cpe).replace("Z", "+00:00")
                    ns = str(npe).replace("Z", "+00:00")
                    try:
                        if datetime.fromisoformat(cs) == datetime.fromisoformat(ns):
                            return
                    except ValueError:
                        if str(cpe) == str(npe):
                            return

        await self.scheduler.kaiten_client.update_card(card_id, payload)
        if hasattr(self.scheduler, "_drop_card_cache"):
            await self.scheduler._drop_card_cache(card_id)


