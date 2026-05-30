from typing import Dict, Any, List, Optional
from loguru import logger
import asyncio

from microservices.npd_workflow_engine.handlers.base_handler import BaseHandler
from core.config import settings

class UnionTableForCommentsHandler(BaseHandler):
    """Добавляет в новую карточку комментарий со сводной DP-таблицей."""
    
    async def handle(self, payload: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """Выполняет обработку события создания карточки на триггерной доске."""
        if payload.get("event") != "card:add":
            return None

        card_data = payload.get("data", {})
        board_id = card_data.get("board_id")
        card_id = card_data.get("id")
        
        # Проверяем, что карточка создана на триггерной доске
        if str(board_id) != settings.trigger_board_id:
            return None

        logger.info(f"🎯 Карточка создана на триггерной доске: {card_id}")
        
        # Быстрая синхронная обработка
        success = await self._add_dp_table_to_card_fast(card_id)
        
        return {
            "action": "dp_table_added",
            "card_id": card_id,
            "success": success
        }

    async def _add_dp_table_to_card_fast(self, card_id: str) -> bool:
        """Быстро добавляет DP-таблицу в комментарий карточки."""
        try:
            # Используем заранее подготовленные данные (кешируем)
            table_content = await self._get_cached_dp_table()
            if not table_content:
                logger.warning("⚠️ Не удалось получить данные DP")
                return False

            # Добавляем комментарий с таблицей
            success = await self._add_comment_to_card(card_id, table_content)
            
            if success:
                logger.info(f"✅ Таблица DP добавлена в карточку {card_id}")
            else:
                logger.error(f"❌ Ошибка добавления таблицы DP в карточку {card_id}")
                
            return success

        except Exception as e:
            logger.error(f"❌ Ошибка добавления таблицы DP: {e}")
            return False

    # Кешируем данные DP чтобы не парсить каждый раз
    _cached_dp_table = None
    _cache_timestamp = 0

    async def _get_cached_dp_table(self) -> str:
        """Возвращает кэшированную DP-таблицу или пересчитывает ее."""
        # Кешируем на 10 минут
        import time
        current_time = time.time()
        
        if (self._cached_dp_table and 
            current_time - self._cache_timestamp < 600):  # 10 минут
            return self._cached_dp_table
        
        # Обновляем кеш
        dp_data = await self._get_dp_data_from_cards_fast()
        if not dp_data:
            return "Нет данных DP"
        
        self._cached_dp_table = self._format_dp_table(dp_data)
        self._cache_timestamp = current_time
        
        logger.info(f"🔄 Кеш таблицы DP обновлен, записей: {len(dp_data)}")
        return self._cached_dp_table

    async def _get_dp_data_from_cards_fast(self) -> List[Dict[str, str]]:
        """Собирает DP-данные из карточек источника."""
        try:
            source_board_id = str(settings.dp_source_board_id or "").strip()
            if not source_board_id:
                logger.warning("⚠️ DP_SOURCE_BOARD_ID не задан, сбор данных DP пропущен")
                return []
            
            # Получаем ВСЕ карточки доски с описаниями параллельно
            cards_with_descriptions = await self._get_cards_with_descriptions(source_board_id)
            if not cards_with_descriptions:
                return []

            # Обрабатываем ВСЕ карточки
            dp_data = []
            for card in cards_with_descriptions:
                description = card.get('description', '')
                if description:
                    card_dp_data = self._parse_dp_table(description)
                    if card_dp_data:
                        dp_data.extend(card_dp_data)

            logger.info(f"📊 Собрано {len(dp_data)} записей DP из {len(cards_with_descriptions)} карточек")
            return dp_data

        except Exception as e:
            logger.error(f"❌ Ошибка получения данных DP: {e}")
            return []

    async def _get_cards_with_descriptions(self, board_id: str) -> List[Dict[str, Any]]:
        """Получает карточки с описаниями параллельно"""
        try:
            # Получаем все карточки доски
            cards = await self.kaiten_client._make_request("GET", f"/cards?board_id={board_id}&limit=100")
            if not cards:
                return []

            # Параллельно получаем полные данные всех карточек
            tasks = []
            for card in cards:
                card_id = card.get('id')
                if card_id:
                    tasks.append(self.kaiten_client.get_card(card_id))

            # Ждем завершения всех запросов
            results = await asyncio.gather(*tasks, return_exceptions=True)
            
            # Фильтруем успешные результаты
            cards_with_desc = []
            for result in results:
                if isinstance(result, dict) and result.get('id'):
                    cards_with_desc.append(result)

            logger.info(f"✅ Получено {len(cards_with_desc)} карточек с описаниями")
            return cards_with_desc

        except Exception as e:
            logger.error(f"❌ Ошибка получения карточек с описаниями: {e}")
            return []

    def _parse_dp_table(self, text: str) -> List[Dict[str, str]]:
        """Парсит данные из таблицы в тексте описания"""
        entries = []
        lines = text.split('\n')
        
        for line in lines:
            line = line.strip()
            if not line or line.startswith('|---'):
                continue
                
            if line.startswith('|') and line.endswith('|'):
                parts = [part.strip() for part in line.split('|') if part.strip()]
                if len(parts) >= 2:
                    entry_type = parts[0].strip()
                    entry_name = parts[1].strip()
                    
                    if entry_type and entry_name and len(entry_name) > 2:
                        entries.append({
                            'type': entry_type,
                            'name': entry_name
                        })
                    
        return entries

    def _format_dp_table(self, dp_data: List[Dict[str, str]]) -> str:
        """Формирует markdown-таблицу из DP-данных."""
        if not dp_data:
            return "Нет данных DP"
        
        # Группируем по типу
        grouped_data = {}
        for entry in dp_data:
            dp_type = entry['type']
            if dp_type not in grouped_data:
                grouped_data[dp_type] = set()
            grouped_data[dp_type].add(entry['name'])
        
        # Создаем компактную таблицу
        table_lines = [
            "## 👥 Ответственные за проект",
            "",
            "| Роль | Ответственные |",
            "|------|---------------|"
        ]
        
        for dp_type in sorted(grouped_data.keys()):
            names = sorted(grouped_data[dp_type])
            names_str = ", ".join(names)
            table_lines.append(f"| **{dp_type}** | {names_str} |")
        
        table_lines.extend(["", "> Автоматически сгенерировано"])
        
        return "\n".join(table_lines)

    async def _add_comment_to_card(self, card_id: str, comment_text: str) -> bool:
        """Добавляет комментарий к карточке (с защитой от дублирования)"""
        try:
            # Проверяем, нет ли уже такого комментария (защита от дублирования)
            existing_comments = await self.kaiten_client._make_request("GET", f"/cards/{card_id}/comments")
            
            if existing_comments:
                # Проверяем первые 50 символов таблицы (заголовок)
                table_signature = comment_text[:50]
                for comment in existing_comments:
                    comment_text_existing = comment.get("text", "")
                    if comment_text_existing.startswith(table_signature):
                        logger.info(f"⏭️ Комментарий с таблицей DP уже существует в карточке {card_id}, пропускаем дубликат")
                        return True  # Считаем успехом, т.к. таблица уже есть
            
            # Добавляем комментарий
            comment_data = {
                "text": comment_text,
                "notify": False
            }
            
            result = await self.kaiten_client._make_request("POST", f"/cards/{card_id}/comments", comment_data)
            return result is not None
            
        except Exception as e:
            logger.error(f"❌ Ошибка добавления комментария: {e}")
            return False