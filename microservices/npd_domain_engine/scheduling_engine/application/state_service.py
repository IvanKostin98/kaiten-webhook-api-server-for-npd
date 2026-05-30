import hashlib
import json
from typing import Any, Dict, List, Optional

from core.config import settings


class SchedulingStateService:
    """Хранит и сравнивает слепки состояния планирования в Redis."""

    def __init__(self, scheduler):
        """Инициализирует экземпляр класса."""
        self.scheduler = scheduler

    async def _get_card(self, card_id: str) -> Optional[Dict[str, Any]]:
        """Карточка из планировщика (с кэшем) или прямой запрос (тесты с заглушками)."""
        if hasattr(self.scheduler, "_get_card_cached"):
            return await self.scheduler._get_card_cached(card_id)
        return await self.scheduler.kaiten_client.get_card(card_id)

    def scheduling_state_redis_key(self, card_id: str) -> str:
        """Формирует Redis-ключ для состояния планирования карточки."""
        return f"{settings.redis_key_prefix}:scheduling-checklist-state:{card_id}"

    def get_stored_scheduling_state_digest(self, card_id: str) -> Optional[str]:
        """Возвращает сохраненный хеш состояния планирования."""
        client = self.scheduler.redis_runtime.client
        if client is None:
            return None
        try:
            raw = client.get(self.scheduling_state_redis_key(card_id))
            if raw is None:
                return None
            if isinstance(raw, bytes):
                return raw.decode("utf-8")
            return str(raw)
        except Exception:
            return None

    def store_scheduling_state_digest(self, card_id: str, digest: str) -> None:
        """Сохраняет хеш состояния планирования в Redis."""
        client = self.scheduler.redis_runtime.client
        if client is None or not digest:
            return
        ttl = settings.scheduling_checklist_state_ttl_sec
        if ttl <= 0:
            return
        try:
            client.set(self.scheduling_state_redis_key(card_id), digest, ex=ttl)
        except Exception:
            pass

    @staticmethod
    def date_token_for_digest_static(value: Any, parse_to_date) -> str:
        """Преобразует дату в строковый токен для хеширования."""
        parsed = parse_to_date(value)
        return parsed.isoformat() if parsed else ""

    def date_token_for_digest(self, value: Any) -> str:
        """Преобразует дату в токен через парсер планировщика."""
        return self.date_token_for_digest_static(value, self.scheduler._parse_to_date)

    @staticmethod
    def digest_card_scheduling_state_static(card: Dict[str, Any], parse_to_date, is_child_item) -> str:
        """Вычисляет хеш состояния планирования карточки."""
        rows: List[Any] = []
        card_ps = SchedulingStateService.date_token_for_digest_static(card.get("planned_start"), parse_to_date)
        card_due = SchedulingStateService.date_token_for_digest_static(card.get("due_date"), parse_to_date)
        for checklist in card.get("checklists") or []:
            cid = str(checklist.get("id") or "")
            for item in checklist.get("items") or []:
                if is_child_item(item):
                    continue
                rows.append(
                    [
                        cid,
                        str(item.get("id") or ""),
                        int(item.get("sort_order") or 0),
                        SchedulingStateService.date_token_for_digest_static(item.get("due_date"), parse_to_date),
                        bool(item.get("checked")),
                        bool(item.get("completed")),
                    ]
                )
        rows.sort(key=lambda row: (row[0], row[2], row[1]))
        payload = [card_ps, card_due, rows]
        raw = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
        return hashlib.sha256(raw.encode("utf-8")).hexdigest()

    def digest_card_scheduling_state(self, card: Dict[str, Any]) -> str:
        """Вычисляет хеш состояния карточки через текущий контекст."""
        return self.digest_card_scheduling_state_static(
            card,
            self.scheduler._parse_to_date,
            self.scheduler._is_child_item,
        )

    async def digest_scheduling_state_for_card(self, card_id: str) -> Optional[str]:
        """Вычисляет хеш состояния по идентификатору карточки."""
        card = await self._get_card(card_id)
        if not card:
            return None
        return self.digest_card_scheduling_state(card)

    async def should_skip_identical_scheduling_state(self, card_id: str) -> bool:
        """Проверяет, нужно ли пропустить повторную обработку."""
        stored = self.get_stored_scheduling_state_digest(card_id)
        if not stored:
            return False
        current = await self.digest_scheduling_state_for_card(card_id)
        if not current:
            return False
        return current == stored

    async def record_scheduling_state_after_mutation(self, card_id: str) -> None:
        """Фиксирует новый хеш после изменения карточки."""
        digest = await self.digest_scheduling_state_for_card(card_id)
        if digest:
            self.store_scheduling_state_digest(card_id, digest)

    async def completion_event_signature(self, card_id: str, item_id: str) -> Optional[str]:
        """Формирует сигнатуру события завершения пункта."""
        card = await self._get_card(card_id)
        item = self.scheduler._find_item_by_id(card, item_id)
        if not item:
            return None
        due = self.date_token_for_digest(item.get("due_date"))
        checked = "1" if bool(item.get("checked")) else "0"
        completed = "1" if bool(item.get("completed")) else "0"
        return f"{item_id}:{due}:{checked}:{completed}"

    def mark_completion_event_once(self, card_id: str, signature: str) -> bool:
        """Помечает событие завершения как уже обработанное."""
        client = self.scheduler.redis_runtime.client
        if client is None:
            return True
        key = f"{settings.redis_key_prefix}:scheduling-completion:{card_id}:{signature}"
        try:
            return bool(client.set(key, "1", ex=settings.redis_dedup_ttl_sec, nx=True))
        except Exception:
            return True

