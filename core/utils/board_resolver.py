import asyncio
from typing import Dict, Any, Optional
from loguru import logger

from connection.kaiten.client import KaitenClient

async def resolve_actual_board_id(
    card_id: str, payload: Dict[str, Any], kaiten_client: Optional[KaitenClient]
) -> Optional[str]:
    """
    Определяет актуальный board_id карточки, чтобы не обращаться к удаленным доскам.
    Приоритет:
    1. changes.board_id (если доска только что изменилась)
    2. Актуальный board_id из API (GET /cards/{card_id})
    3. old.board_id (fallback)
    """
    data = payload.get("data", {})
    cached_board_id = data.get("_npd_resolved_board_id")
    if cached_board_id:
        return str(cached_board_id)
    changes = data.get("changes", {})
    
    # 1. Если доска изменилась прямо сейчас
    if "board_id" in changes:
        resolved = str(changes["board_id"])
        data["_npd_resolved_board_id"] = resolved
        return resolved
        
    # 2. Если текущее состояние карточки есть в data
    if data.get("board_id"):
        resolved = str(data["board_id"])
        data["_npd_resolved_board_id"] = resolved
        return resolved
        
    # 3. Делаем запрос к API за актуальной карточкой
    if card_id and kaiten_client is not None:
        try:
            card_info = await kaiten_client.get_card(str(card_id))
            if card_info and card_info.get("board_id"):
                resolved = str(card_info["board_id"])
                data["_npd_resolved_board_id"] = resolved
                return resolved
        except Exception as e:
            logger.warning(f"⚠️ Не удалось получить актуальную карточку {card_id} для resolve_actual_board_id: {e}")
            
    # 4. Fallback на old
    old_data = data.get("old", {})
    if old_data.get("board_id"):
        resolved = str(old_data["board_id"])
        data["_npd_resolved_board_id"] = resolved
        return resolved
        
    return None
