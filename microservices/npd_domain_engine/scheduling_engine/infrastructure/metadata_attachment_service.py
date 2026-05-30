import time
from typing import Any, Dict, Optional, Tuple

from microservices.npd_domain_engine.checklist_engine.checklist_metadata import parse_checklist_metadata_from_comments


class SchedulingMetadataAttachmentService:
    """Подгружает метаданные пунктов из Redis/Postgres в карточку."""

    def __init__(self, scheduler):
        """Инициализирует экземпляр класса."""
        self.scheduler = scheduler

    async def get_card_stored_metadata(self, card_id: str) -> Dict[str, Dict[str, Any]]:
        """Возвращает сохраненные метаданные карточки."""
        sid = str(card_id)
        now = time.time()
        cached: Optional[Tuple[float, Dict[str, Dict[str, Any]]]] = self.scheduler._card_metadata_cache.get(sid)
        if cached and (now - cached[0]) < self.scheduler._card_metadata_cache_ttl_sec:
            return cached[1]

        metadata = await self.scheduler.metadata_store.load_card_metadata(sid)
        if not metadata:
            legacy_comments = await self.scheduler.kaiten_client._make_request("GET", f"/cards/{sid}/comments")
            legacy_meta = parse_checklist_metadata_from_comments(legacy_comments)
            if legacy_meta:
                await self.scheduler.metadata_store.save_card_metadata(sid, legacy_meta)
                metadata = legacy_meta
        self.scheduler._card_metadata_cache[sid] = (now, metadata)
        return metadata

    async def attach_stored_metadata_to_card(
        self,
        card_id: str,
        card: Optional[Dict[str, Any]],
    ) -> Optional[Dict[str, Any]]:
        """Подмешивает сохраненные метаданные в структуру карточки."""
        if not card:
            return card
        if not self.card_may_need_stored_metadata(card):
            return card

        metadata_by_item = await self.get_card_stored_metadata(str(card_id))
        if not metadata_by_item:
            return card
        for checklist in card.get("checklists", []):
            for item in checklist.get("items", []):
                item_id = str(item.get("id") or "")
                if not item_id:
                    continue
                if item_id in metadata_by_item:
                    item["_npd_comment_meta"] = dict(metadata_by_item[item_id])
        return card

    def card_may_need_stored_metadata(self, card: Dict[str, Any]) -> bool:
        """Проверяет, нужно ли догружать метаданные из хранилища."""
        for checklist in card.get("checklists", []):
            for item in checklist.get("items", []):
                if self.scheduler._is_child_item(item):
                    continue
                item_meta = item.get("_npd_comment_meta")
                if not isinstance(item_meta, dict):
                    return True
        return False

