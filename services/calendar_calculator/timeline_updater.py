import asyncio
from datetime import datetime, timedelta, timezone
from typing import Set, Optional
from loguru import logger

from connection.postgres.connection import ConnectionPG_methods
from connection.postgres.query import QueryPG
from core.utils.card_phase import resolve_card_phase
from core.utils.field_ownership import (
    FIELD_DUE_DATE,
    FIELD_PLANNED_END,
    PHASE_QUEUE,
    SERVICE_TIMELINE,
    can_write_field,
)


class TimelineUpdater:
    """Сервис для обновления timeline в доске с учетом праздников и выходных"""
    
    def __init__(self, kaiten_client):
        self.kaiten_client = kaiten_client
        self.query_pg = QueryPG()
        self._holidays_cache: Optional[Set[datetime.date]] = None
        self._board_columns_cache: dict[str, dict[str, str]] = {}
    
    async def update_board_timelines(self, board_id: str):
        """Обновляет timeline в указанной доске с учетом праздников и выходных"""
        logger.info(f"🔄 Начинаем обновление timeline в доске {board_id} с учетом праздников...")
        
        try:
            # Загружаем праздники из БД
            holidays = await self._get_holidays()
            logger.info(f"📅 Загружено {len(holidays)} праздников из БД")
            
            # Получаем все карточки доски
            board_cards = await self.kaiten_client.get_board_cards(board_id)
            if not board_cards:
                logger.warning(f"⚠️ Нет карточек в доске {board_id}")
                return
            
            logger.info(f"📋 Найдено {len(board_cards)} карточек в доске {board_id}")
            
            # Сортируем карточки по sort_order для последовательной обработки
            sorted_cards = sorted(board_cards, key=lambda c: c.get('sort_order', 999))
            logger.info(f"📋 Карточки отсортированы по порядку")
            
            updated_count = 0
            current_start_date = datetime.now().date()  # Первая карточка от сегодня
            
            # Обрабатываем карточки последовательно
            for card_index, card in enumerate(sorted_cards, 1):
                card_id = str(card.get('id'))
                card_title = card.get('title', 'Unknown')
                
                # Получаем полную информацию о карточке
                full_card = await self.kaiten_client.get_card(card_id)
                if not full_card:
                    logger.warning(f"⚠️ Не удалось получить карточку {card_id}")
                    continue

                if not await self._is_backlog_card(full_card):
                    logger.debug(
                        "⏭️ Карточка '{}' (id={}) не в колонке очереди, timeline пропускаем",
                        card_title,
                        card_id,
                    )
                    continue
                
                # В Kaiten API timeline это planned_start и planned_end
                planned_start = full_card.get('planned_start')
                planned_end = full_card.get('planned_end')
                
                if not planned_start or not planned_end:
                    logger.debug(f"⏭️ Карточка '{card_title}' без planned_start/planned_end, пропускаем")
                    continue
                
                # Создаем объект timeline для обработки
                timeline = {
                    'start': planned_start,
                    'end': planned_end
                }
                
                is_first_card = (card_index == 1)
                
                logger.debug(f"📅 Карточка '{card_title}': planned_start={planned_start}, planned_end={planned_end}")
                
                # Обновляем timeline с учетом праздников и последовательности
                new_end_date = await self._update_card_timeline(
                    card_id, card_title, timeline, holidays, 
                    current_start_date, is_first_card
                )
                
                if new_end_date:
                    updated_count += 1
                    # current_start_date больше не используется для остальных карточек
                    # так как они сохраняют свои исходные planned_start
            
            logger.info(f"✅ Обновлено {updated_count} карточек в доске {board_id}")
            
        except Exception as e:
            logger.error(f"❌ Ошибка обновления timeline в template доске: {e}")
    
    async def _update_card_timeline(self, card_id: str, card_title: str, 
                                   timeline: dict, holidays: Set[datetime.date],
                                   start_date: datetime.date, is_first_card: bool) -> Optional[datetime.date]:
        """Обновляет timeline карточки с учетом праздников и выходных"""
        try:
            timeline_start = timeline.get('start')
            timeline_end = timeline.get('end')
            
            if not timeline_start or not timeline_end:
                logger.debug(f"⏭️ Карточка '{card_title}' без planned_start/planned_end, пропускаем")
                return None
            
            # Парсим даты И ВРЕМЯ (сохраняем оригинальное время!)
            if isinstance(timeline_start, str):
                planned_start_dt = datetime.fromisoformat(timeline_start.replace('Z', '+00:00'))
            else:
                planned_start_dt = datetime.fromtimestamp(timeline_start, tz=timezone.utc)
            
            if isinstance(timeline_end, str):
                planned_end_dt = datetime.fromisoformat(timeline_end.replace('Z', '+00:00'))
            else:
                planned_end_dt = datetime.fromtimestamp(timeline_end, tz=timezone.utc)
            
            # Извлекаем ТОЛЬКО даты для расчетов
            planned_start = planned_start_dt.date()
            planned_end = planned_end_dt.date()
            
            # Сохраняем ВРЕМЯ из оригинальных значений
            original_start_time = planned_start_dt.time()
            original_end_time = planned_end_dt.time()
            
            # Сохраняем календарную длину интервала [planned_start, planned_end] как разницу дат.
            # (planned_end - planned_start).days уже соответствует смещению конца относительно начала;
            # лишний +1 искажал planned_end на один день.
            duration_days = (planned_end - planned_start).days
            new_planned_end_calculated = start_date + timedelta(days=duration_days)

            logger.info(f"🔍 Карточка '{card_title}' (ID: {card_id}):")
            logger.info(f"   Исходный planned_start: {planned_start} {original_start_time}")
            logger.info(f"   Исходный planned_end: {planned_end} {original_end_time}")
            
            # ШАГ 1: Для первой карточки - обновляем planned_start на сегодня
            if is_first_card:
                logger.info(f"📅 ПЕРВАЯ КАРТОЧКА: Обновляем planned_start на сегодня ({start_date})")
                
                # Создаем новые datetime с ОРИГИНАЛЬНЫМ временем
                new_start_dt = datetime.combine(start_date, original_start_time, tzinfo=timezone.utc)
                new_end_dt = datetime.combine(new_planned_end_calculated, original_end_time, tzinfo=timezone.utc)
                
                # Запрос 1: Обновляем только planned_start
                if not await self._card_still_in_backlog(card_id):
                    logger.info(
                        "⏭️ Карточка '{}' (id={}) уже не в очереди перед planned_start update, пропускаем",
                        card_title,
                        card_id,
                    )
                    return None
                update_success = await self.kaiten_client.update_card(card_id, {
                    "planned_start": new_start_dt.isoformat().replace('+00:00', 'Z'),
                    "planned_end": new_end_dt.isoformat().replace('+00:00', 'Z'),
                    "notify": False
                })
                
                if not update_success:
                    logger.warning(f"⚠️ Не удалось обновить planned_start для '{card_title}'")
                    return None
                
                logger.info(f"✅ planned_start обновлен, ждем 2 секунды пока Kaiten пересчитает planned_end...")
                await asyncio.sleep(2)
                
                # Запрос 2: Получаем обновленную карточку с новым planned_end
                updated_card = await self.kaiten_client.get_card(card_id)
                if not updated_card:
                    logger.warning(f"⚠️ Не удалось получить обновленную карточку '{card_title}'")
                    return None
                
                new_planned_end_str = updated_card.get('planned_end')
                if not new_planned_end_str:
                    logger.warning(f"⚠️ planned_end отсутствует после обновления '{card_title}'")
                    return None
                
                if isinstance(new_planned_end_str, str):
                    planned_end = datetime.fromisoformat(new_planned_end_str.replace('Z', '+00:00')).date()
                else:
                    planned_end = datetime.fromtimestamp(new_planned_end_str).date()
                
                planned_start = start_date  # Обновляем для дальнейших расчетов
                logger.info(f"✅ Kaiten пересчитал planned_end: {planned_end}")
            
            # ШАГ 2: Считаем праздники в промежутке [planned_start, planned_end]
            holidays_count = self._count_holidays_in_range(planned_start, planned_end, holidays)
            logger.info(f"📅 Праздников в промежутке [{planned_start}, {planned_end}]: {holidays_count}")
            
            # ШАГ 3: Добавляем праздники к planned_end
            new_planned_end = planned_end + timedelta(days=holidays_count)
            logger.info(f"📅 planned_end с учетом праздников: {new_planned_end}")
            
            # ШАГ 4: Проверяем, не попала ли дата на выходной (суббота/воскресенье)
            new_planned_end = self._adjust_for_weekend(new_planned_end)
            logger.info(f"📅 Итоговый planned_end (с учетом выходных): {new_planned_end}")
            
            # ШАГ 5: Если planned_end изменился - обновляем его в Kaiten
            if new_planned_end != planned_end:
                logger.info(f"📅 planned_end изменился ({planned_end} → {new_planned_end}), обновляем...")
                
                # Создаем новый datetime с ОРИГИНАЛЬНЫМ временем
                new_end_dt = datetime.combine(new_planned_end, original_end_time, tzinfo=timezone.utc)
                
                if not await self._card_still_in_backlog(card_id):
                    logger.info(
                        "⏭️ Карточка '{}' (id={}) уже не в очереди перед planned_end update, пропускаем",
                        card_title,
                        card_id,
                    )
                    return None
                update_payload = {"notify": False}
                if can_write_field(SERVICE_TIMELINE, PHASE_QUEUE, FIELD_PLANNED_END):
                    update_payload["planned_end"] = new_end_dt.isoformat().replace('+00:00', 'Z')
                if can_write_field(SERVICE_TIMELINE, PHASE_QUEUE, FIELD_DUE_DATE):
                    update_payload["due_date"] = new_planned_end.isoformat()
                update_success = await self.kaiten_client.update_card(card_id, update_payload)
                
                if update_success:
                    logger.info(f"✅ Карточка '{card_title}': planned_end и due_date обновлены = {new_planned_end}")
                else:
                    logger.warning(f"⚠️ Не удалось обновить planned_end/due_date для '{card_title}'")
            else:
                # Если planned_end не изменился, только устанавливаем due_date
                logger.info(f"📅 planned_end не изменился, устанавливаем только due_date")
                
                update_payload = {"notify": False}
                if can_write_field(SERVICE_TIMELINE, PHASE_QUEUE, FIELD_DUE_DATE):
                    update_payload["due_date"] = new_planned_end.isoformat()
                due_date_success = await self.kaiten_client.update_card(card_id, update_payload)
                
                if due_date_success:
                    logger.info(f"✅ Карточка '{card_title}': due_date установлен = {new_planned_end}")
                else:
                    logger.warning(f"⚠️ Не удалось установить due_date для '{card_title}'")
            
            return new_planned_end
            
        except Exception as e:
            logger.error(f"❌ Ошибка обновления timeline для карточки '{card_title}': {e}")
            return None

    async def _is_backlog_card(self, card: dict) -> bool:
        """Проверяет, что карточка находится в колонке очереди по названию."""
        phase = await resolve_card_phase(
            card,
            get_board=self.kaiten_client.get_board,
            cache=self._board_columns_cache,
        )
        return phase == PHASE_QUEUE

    async def _card_still_in_backlog(self, card_id: str) -> bool:
        """Двойная проверка колонки карточки перед записью timeline."""
        latest = await self.kaiten_client.get_card(str(card_id))
        if not latest:
            return False
        return await self._is_backlog_card(latest)
    
    def _adjust_for_weekend(self, date: datetime.date) -> datetime.date:
        """Сдвигает дату на понедельник, если она выпала на выходной"""
        weekday = date.weekday()  # 0=понедельник, 5=суббота, 6=воскресенье
        
        if weekday == 5:  # Суббота
            adjusted = date + timedelta(days=2)
            logger.info(f"   ⚠️ Дата {date} (суббота) → сдвигаем на понедельник {adjusted}")
            return adjusted
        elif weekday == 6:  # Воскресенье
            adjusted = date + timedelta(days=1)
            logger.info(f"   ⚠️ Дата {date} (воскресенье) → сдвигаем на понедельник {adjusted}")
            return adjusted
        else:
            return date
    
    def _count_holidays_in_range(self, start_date: datetime.date, end_date: datetime.date, 
                                 holidays: Set[datetime.date]) -> int:
        """Подсчитывает количество праздников в указанном диапазоне дат"""
        count = 0
        current_date = start_date
        
        while current_date <= end_date:
            if current_date in holidays:
                count += 1
            current_date += timedelta(days=1)
        
        return count
    
    async def _get_holidays(self) -> Set[datetime.date]:
        """Получает список праздников из БД (с кешированием)"""
        if self._holidays_cache is not None:
            return self._holidays_cache
        
        try:
            df = await ConnectionPG_methods.PG_dql(self.query_pg.query_calendar)
            
            if df.empty:
                logger.warning("⚠️ Не найдено праздников в БД")
                self._holidays_cache = set()
                return self._holidays_cache
            
            # Преобразуем даты в datetime.date
            holidays = set()
            for date_str in df['Дата']:
                try:
                    date_obj = datetime.strptime(str(date_str), '%Y-%m-%d').date()
                    holidays.add(date_obj)
                except (ValueError, TypeError) as e:
                    logger.warning(f"⚠️ Ошибка парсинга даты '{date_str}': {e}")
                    continue
            
            self._holidays_cache = holidays
            return holidays
            
        except Exception as e:
            logger.error(f"❌ Ошибка получения праздников из БД: {e}")
            return set()
