from typing import Any, Dict, Optional

from loguru import logger


class ResponsibleCardRepository:
    """Дает доступ к данным карточки для responsible-engine."""

    def __init__(self, kaiten_client):
        """Инициализирует экземпляр класса."""
        self.kaiten_client = kaiten_client

    async def get_card(self, card_id: str) -> Optional[Dict[str, Any]]:
        """Возвращает карточку."""
        sid = str(card_id or "").strip()
        if not sid:
            return None
        try:
            return await self.kaiten_client.get_card(sid)
        except Exception as exc:
            logger.error("❌ Ошибка получения карточки {}: {}", sid, exc)
            return None

    async def resolve_parent_card_id(self, card_id: str) -> Optional[str]:
        """Определяет идентификатор родительской карточки."""
        card_info = await self.get_card(card_id)
        if not card_info:
            return None
        parents_ids = card_info.get("parents_ids", [])
        if not parents_ids:
            return None
        return str(parents_ids[0])

