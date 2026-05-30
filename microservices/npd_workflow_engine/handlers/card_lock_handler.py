from typing import Dict, Any, Optional
from loguru import logger
import re

from microservices.npd_workflow_engine.handlers.base_handler import BaseHandler
from core.config import settings

class CardLockHandler(BaseHandler):
    """Проверяет правила перемещения карточки и блокирует неверные сценарии."""
    
    async def handle(self, payload: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """Проверяет, допустимо ли перемещение карточки между колонками."""
        if payload.get("event") != "card:update":
            return None

        card_data = self._extract_card_data(payload)
        if not card_data:
            return None

        card_id = card_data.get("id")
        card_title = card_data.get("title")
        board_id = card_data.get("board_id")
        new_column_id = card_data.get("new_column_id")
        old_column_id = card_data.get("old_column_id")
        data = payload.get("data", {})
        changes = data.get("changes", {})

        # Проверяем условия
        if not card_id:
            return {"action": "skipped", "reason": "no_card_id"}

        # Ранний выход: событие не про смену колонки.
        if new_column_id is None or str(new_column_id) == str(old_column_id):
            return {"action": "ignored", "reason": "no_column_change"}

        # Частый быстрый путь: карточка явно не на триггерной доске и board_id не менялся.
        # В этом случае не ходим в GET /cards ради resolve_actual_board_id.
        if (
            "board_id" not in changes
            and not data.get("board_id")
            and board_id is not None
            and str(board_id) != str(settings.trigger_board_id)
        ):
            return {"action": "skipped", "reason": "wrong_board"}
            
        from core.utils.board_resolver import resolve_actual_board_id
        actual_board_id = await resolve_actual_board_id(str(card_id), payload, self.kaiten_client) or board_id

        if str(actual_board_id) != settings.trigger_board_id:
            return {"action": "skipped", "reason": "wrong_board"}

        # Получаем информацию о существующей доске
        existing_board_id = await self._get_existing_board_id(card_id)
        
        # Применяем правила workflow
        return await self._apply_workflow_rules(card_id, card_title, new_column_id, old_column_id, existing_board_id)

    def _extract_card_data(self, payload: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """Извлекаем данные карточки (игнорируем архивированные)"""
        data = payload.get("data", {})
        old_data = data.get("old", {})
        changes = data.get("changes", {})
        
        # Если карточка архивируется - пропускаем
        if changes.get("archived") is True:
            return None
            
        if not old_data.get("id"):
            return None
            
        return {
            "id": old_data.get("id"),
            "title": old_data.get("title"),
            "board_id": old_data.get("board_id"),
            "new_column_id": changes.get("column_id"),
            "old_column_id": old_data.get("column_id"),
        }

    async def _get_existing_board_id(self, card_id: str) -> Optional[str]:
        """Возвращает идентификатор уже связанной доски."""
        card_info = await self.kaiten_client.get_card(card_id)
        if not card_info or not card_info.get('description'):
            logger.warning(f"⚠️ Не удалось получить карточку {card_id} (возможно архивирована)")
            return None
        
        description = card_info['description']
        # Ищем паттерн ссылки на доску в описании
        web_base = re.escape(settings.kaiten_web_base_url.rstrip("/"))
        pattern = rf"{web_base}/space/\d+/boards/(\d+)"
        match = re.search(pattern, description)
        
        return match.group(1) if match else None

    async def _apply_workflow_rules(self, card_id: str, card_title: str, new_column_id: str, 
                                  old_column_id: str, existing_board_id: Optional[str]) -> Dict[str, Any]:
        """Применяет правила workflow для смены колонок."""
        
        # Карточку переместили в "В работе"
        if str(new_column_id) == settings.work_column_id:
            if existing_board_id:
                logger.info(f"🔄 Карточка '{card_title}' вернулась в 'В работе', доска уже существует: {existing_board_id}")
                return {"action": "board_exists", "board_id": existing_board_id, "prevent_creation": True}
            else:
                logger.info(f"🚀 Карточка '{card_title}' перемещена в 'В работе' - создание доски разрешено")
                return {"action": "allow_board_creation", "card_id": card_id, "card_title": card_title}
        
        # Карточку переместили ИЗ "В работе" В backlog
        elif (str(old_column_id) == settings.work_column_id and 
              self._is_backlog_column(new_column_id)):
            logger.info(f"↩️ Карточка '{card_title}' перемещена из 'В работе' в backlog - возвращаем обратно")
            await self._move_card_to_column(card_id, settings.work_column_id)
            return {"action": "moved_back_to_work", "reason": "prevent_duplicate_boards"}
        
        # Карточку переместили из "В работе" в "Готово" - разрешено
        elif (str(new_column_id) == settings.done_column_id and 
              str(old_column_id) == settings.work_column_id):
            logger.info(f"✅ Карточка '{card_title}' перемещена в 'Готово' из 'В работе' - разрешено")
            return {"action": "moved_to_done", "board_id": existing_board_id}
        
        # Карточку переместили ИЗ "Готово" В backlog - возвращаем в "Готово"
        elif (str(old_column_id) == settings.done_column_id and 
              self._is_backlog_column(new_column_id)):
            logger.info(f"↩️ Карточка '{card_title}' перемещена из 'Готово' в backlog - возвращаем в 'Готово'")
            await self._move_card_to_column(card_id, settings.done_column_id)
            return {"action": "moved_back_to_done", "reason": "work_completed"}

        return {"action": "ignored", "reason": "no_trigger_condition"}

    def _is_backlog_column(self, column_id: str) -> bool:
        """Проверяет, относится ли колонка к backlog."""
        backlog_columns = getattr(settings, 'backlog_column_ids', [])
        return str(column_id) in backlog_columns

    async def _move_card_to_column(self, card_id: str, column_id: str):
        """Перемещаем карточку в указанную колонку"""
        update_data = {
            "column_id": int(column_id),
            "notify": False
        }
        success = await self.kaiten_client.update_card(card_id, update_data)
        if success:
            logger.info(f"✅ Карточка {card_id} перемещена в колонку {column_id}")
        else:
            logger.error(f"❌ Ошибка перемещения карточки {card_id} в колонку {column_id}")