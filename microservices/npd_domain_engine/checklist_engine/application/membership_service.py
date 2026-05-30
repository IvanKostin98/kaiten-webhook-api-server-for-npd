from typing import Any, Dict, List, Optional

from loguru import logger

from microservices.npd_domain_engine.checklist_engine.launch_wave import (
    LaunchWave,
    item_launch_wave,
)


class ChecklistMembershipService:
    """Определяет участников карточки на основе ответственных в чек-листе."""

    def __init__(self, manager):
        """Инициализирует экземпляр класса."""
        self.manager = manager

    async def get_needed_users_for_card(
        self,
        card_id: str,
        all_responsibles: Dict[str, List[str]],
        metadata_by_item_id: Optional[Dict[str, Dict[str, Any]]] = None,
        launch_wave: Optional[LaunchWave] = None,
    ) -> List[str]:
        """Возвращает список пользователей, нужных для карточки (опционально одной волны)."""
        try:
            card_full = await self.manager.kaiten_client.get_card(card_id)
            if not card_full:
                return []

            checklists = card_full.get("checklists", [])
            if not checklists:
                return []

            needed_users: List[str] = []
            for checklist in checklists:
                for item in checklist.get("items", []):
                    if launch_wave is not None:
                        if self.manager._is_child_item(item):
                            continue
                        item_wave = item_launch_wave(
                            item,
                            metadata_by_item_id,
                            is_child_item=self.manager._is_child_item,
                        )
                        if item_wave != launch_wave:
                            continue
                    found_type = self.manager._resolve_item_responsible_type(
                        item,
                        metadata_by_item_id=metadata_by_item_id,
                    )
                    if not found_type:
                        continue
                    user_ids = self.manager._resolve_responsible_user_ids(found_type, all_responsibles)
                    needed_users.extend(user_ids)

            return list(set(needed_users))
        except Exception as exc:
            logger.error(f"❌ Ошибка определения нужных пользователей: {exc}")
            return []

