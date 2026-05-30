from typing import Dict, Any, Optional
from loguru import logger
import time
import asyncio

from microservices.npd_workflow_engine.handlers.base_handler import BaseHandler
from microservices.npd_domain_engine.checklist_engine.checklist_manager import ChecklistManager
from microservices.npd_domain_engine.responsible_engine.application.responsible_assignment_service import (
    ResponsibleAssignmentService,
)
from microservices.npd_domain_engine.scheduling_engine.checklist_scheduler import ChecklistScheduler
from microservices.npd_workflow_engine.handlers.card_lock_handler import CardLockHandler
from microservices.npd_workflow_engine.handlers.board_migration_handler import BoardMigrationHandler
from connection.redis.runtime import RedisRuntime
from connection.redis.trigger_hold import TriggerHoldStore
from services.calendar_calculator.timeline_updater import TimelineUpdater
from core.config import settings

class CardMoveHandler(BaseHandler):
    """Обработчик создания досок при перемещении карточек в колонку 'В работе'"""

    def __init__(self, kaiten_client):
        """Инициализирует экземпляр класса."""
        super().__init__(kaiten_client)
        self.redis_runtime = RedisRuntime(required=settings.redis_required)
        self._metadata_prepared_boards: set[str] = set()
    
    async def handle(self, payload: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """Выполняет обработку события перемещения карточки по колонкам."""
        if payload.get("event") != "card:update":
            return None
        old_data = payload.get("data", {}).get("old", {})
        changes = payload.get("data", {}).get("changes", {})
        logger.debug(
            "🧭 Старт обработки card:update: card_id={}, старая_колонка={}, новая_колонка={}",
            old_data.get("id"),
            old_data.get("column_id"),
            changes.get("column_id"),
        )

        # Сначала проверяем правила блокировок
        lock_handler = CardLockHandler(self.kaiten_client)
        lock_result = await lock_handler.handle(payload)
        logger.debug("🧭 Результат проверки блокировок: {}", lock_result)
        
        # Если создание доски разрешено - создаем
        if lock_result and lock_result.get("action") == "allow_board_creation":
            card_id = lock_result.get("card_id")
            card_title = lock_result.get("card_title")
            logger.info("🧭 Создание доски разрешено: card_id={}, title='{}'", card_id, card_title)
            holds = TriggerHoldStore(self.redis_runtime)
            cid = str(card_id)
            holds.hold_cards([cid])
            try:
                with self.redis_runtime.card_lock(cid, scope="workflow-board-create") as acquired:
                    if not acquired:
                        logger.warning(f"⚠️ Блокировка создания доски занята для card_id={card_id}")
                        return {"action": "board_creation_locked", "card_id": card_id}
                    board_result = await self._process_board_copy(card_title, card_id)
            finally:
                holds.release_cards([cid])

            # Ответственные будут назначены при переходе карточек в "В работе"
            # через CardResponsibleHandler
            
            return board_result
        
        # Для всех остальных случаев возвращаем результат блокировок
        return lock_result

    async def _process_board_copy(self, card_title: str, card_id: str) -> Optional[Dict[str, Any]]:
        """Основной процесс копирования доски"""
        try:
            timestamp_ms = int(time.time() * 1000)
            # Гарантируем уникальность имени доски даже при массовом параллельном создании.
            board_title = f"{card_title} - {card_id} - {timestamp_ms}"
            flow_id = f"{card_id}:{timestamp_ms}"
            
            logger.info("🧭 Запускаем процесс копирования доски: flow_id={}, board_title='{}'", flow_id, board_title)
            
            # ШАГ 1: Создаем копию доски
            logger.info("🧭 Шаг 1/9: создаем копию доски (flow_id={}, template_board_id={})", flow_id, settings.template_board_id)
            new_board_id = await self.kaiten_client.create_board_copy(
                space_id=settings.source_space_id,
                title=board_title,
                source_board_id=settings.template_board_id
            )
            
            if not new_board_id:
                logger.error(f"❌ Ошибка создания копии доски для карточки '{card_title}'")
                return None

            logger.info("✅ Шаг 1/9 завершен: копия доски создана (flow_id={}, new_board_id={})", flow_id, new_board_id)
            
            # ШАГ 2: Перемещаем доску
            logger.info("🧭 Шаг 2/9: переносим доску между пространствами (flow_id={}, from={}, to={})", flow_id, settings.source_space_id, settings.target_space_id)
            move_success = await self.kaiten_client.move_board_to_space(
                board_id=new_board_id,
                target_space_id=settings.target_space_id,
                source_space_id=settings.source_space_id
            )
            
            if not move_success:
                logger.error("❌ Ошибка перемещения доски")
                return None
                
            logger.info("✅ Шаг 2/9 завершен: доска перенесена (flow_id={})", flow_id)
            
            # ШАГ 3: Обновляем позицию
            logger.info("🧭 Шаг 3/9: обновляем позицию доски (flow_id={}, board_id={})", flow_id, new_board_id)
            position_success = await self.kaiten_client.update_board_position(
                board_id=new_board_id,
                space_id=settings.target_space_id,
                left=0,
                top=1000,
                sort_order=2000
            )
            
            if not position_success:
                logger.error("❌ Ошибка обновления позиции")
                return None
                
            logger.info("✅ Шаг 3/9 завершен: позиция доски обновлена (flow_id={})", flow_id)
            
            # ШАГ 4: Очищаем исходное пространство
            logger.info("🧭 Шаг 4/9: чистим исходное пространство (flow_id={}, board_id={})", flow_id, new_board_id)
            await self._cleanup_source_board(new_board_id)
            logger.info("✅ Шаг 4/9 завершен: очистка исходного пространства выполнена (flow_id={})", flow_id)
            
            # ШАГ 4.5: Обновляем timeline в СКОПИРОВАННОЙ доске с учетом праздников и выходных
            logger.info("🧭 Шаг 4.5: обновляем timeline доски (flow_id={}, board_id={})", flow_id, new_board_id)
            timeline_updater = TimelineUpdater(self.kaiten_client)
            await timeline_updater.update_board_timelines(new_board_id)
            logger.info("✅ Шаг 4.5 завершен: timeline обновлен (flow_id={})", flow_id)

            # ШАГ 4.6: Предрасчет сроков пунктов чек-листа для всех карточек времянки.
            # Делаем это заранее, чтобы при миграции в MAIN_BOARD переносились уже готовые due_date.
            logger.info("🧭 Шаг 4.6: предрасчет сроков чек-листов (flow_id={}, board_id={})", flow_id, new_board_id)
            await self._precalculate_checklist_due_dates_for_board(new_board_id)
            logger.info("✅ Шаг 4.6 завершен: предрасчет сроков выполнен (flow_id={})", flow_id)
            
            # ШАГ 5: Обновляем карточку с информацией о созданной доске
            logger.info("🧭 Шаг 5/9: обновляем проектную карточку (flow_id={}, project_card_id={})", flow_id, card_id)
            await self._update_project_card(card_id, new_board_id, board_title)
            logger.info("✅ Шаг 5/9 завершен: проектная карточка обновлена (flow_id={})", flow_id)
            
            # ШАГ 6: Подготовка первой карточки (1.1) на временной доске: metadata, иерархия чеклиста,
            # участники — без смены колонки (все карточки остаются в «Очередь» до миграции).
            logger.info("🧭 Шаг 6/9: bootstrap первой карточки в очереди (flow_id={}, board_id={})", flow_id, new_board_id)
            await self._bootstrap_first_card_on_temp_board(new_board_id, card_id)
            logger.info("✅ Шаг 6/9 завершен: первая карточка подготовлена без перехода в «В работе» (flow_id={})", flow_id)
            
            # ШАГ 7: ЗАПУСКАЕМ МИГРАЦИЮ через отдельный хендлер
            logger.info("🧭 Шаг 7/9: миграция карточек в MAIN_BOARD (flow_id={}, source_board_id={})", flow_id, new_board_id)
            migration_handler = BoardMigrationHandler(self.kaiten_client)
            
            try:
                migration_result = await migration_handler.migrate_board_cards(
                    source_board_id=new_board_id,
                    parent_card_id=str(card_id),
                    parent_card_title=str(card_title),
                )
            except TypeError:
                # Совместимость тестовых заглушек и старых реализаций без parent_* параметров.
                migration_result = await migration_handler.migrate_board_cards(
                    source_board_id=new_board_id,
                )
            logger.info("✅ Шаг 7/9 завершен: миграция выполнена (flow_id={}, result={})", flow_id, migration_result)
            
            if not migration_result.get("success", False):
                logger.error(f"❌ Миграция не удалась: {migration_result.get('error')}")
                # Можно решить что делать в случае ошибки

            # ШАГ 8: Родительские связи и ссылка на проект ставятся в процессе миграции
            # внутри BoardMigrationHandler (на каждую карточку после переноса в MAIN_BOARD).
            logger.info("✅ Шаг 8/9 завершен: связи обработаны в миграции (flow_id={})", flow_id)

            # ШАГ 9: УДАЛЯЕМ ПУСТУЮ ДОСКУ
            logger.info("🧭 Шаг 9/9: удаляем временную доску (flow_id={}, board_id={})", flow_id, new_board_id)
            delete_success = await migration_handler.delete_empty_board(new_board_id)
            logger.info("✅ Шаг 9/9 завершен: удаление временной доски, успех={} (flow_id={})", delete_success, flow_id)
            
            if not delete_success:
                logger.warning(f"⚠️ Не удалось удалить доску {new_board_id}")
            
            logger.info("🎉 Процесс завершен: flow_id={}, project_card_id={}, new_board_id={}", flow_id, card_id, new_board_id)
            
            return {
                "action": "board_copied_and_moved", 
                "project_card_id": card_id,
                "new_board_id": new_board_id,
                "new_board_title": board_title,
                "migration_result": migration_result,
                "board_deleted": delete_success
            }

        except Exception as e:
            logger.error(f"❌ Ошибка процесса: {e}")
            return None

    async def _cleanup_source_board(self, board_id: str):
        """Удаляем доску из исходного пространства после перемещения"""
        try:
            board_info = await self.kaiten_client.get_board(board_id)
            if not board_info:
                logger.warning(f"⚠️ Не удалось получить доску {board_id} (возможно удалена)")
                return
            if board_info:
                current_space_id = board_info.get('space_id')
                
                if str(current_space_id) == settings.source_space_id:
                    delete_success = await self.kaiten_client.delete_board(board_id, current_space_id)
                    if delete_success:
                        logger.debug(f"🗑️ Доска {board_id} удалена из исходного пространства")
                    else:
                        logger.debug(f"⚠️ Ошибка удаления доски {board_id} из исходного пространства")
                else:
                    logger.debug(f"ℹ️ Доска {board_id} уже перемещена в пространство {current_space_id}")
        except Exception as e:
            logger.error(f"❌ Ошибка очистки доски {board_id}: {e}")
    
    async def _set_parent_relations(self, parent_card_id: str, parent_card_title: str, board_id: str):
        """Устанавливает родительские связи для всех карточек доски и добавляет ссылки в описание (параллельно)"""
        try:
            logger.info(f"🔗 Установка родительских связей для карточек доски {board_id}")
            
            # Ждем создания карточек в доске
            logger.info("⏳ Ждем 5 секунд перед установкой связей...")
            await asyncio.sleep(5)
            
            # Получаем все карточки доски
            board_cards = await self.kaiten_client.get_board_cards(board_id)
            
            if not board_cards:
                logger.warning(f"⚠️ В доске {board_id} не найдено карточек для установки связей")
                return
            await self._set_parent_relations_for_cards(parent_card_id, parent_card_title, board_cards)
            
        except Exception as e:
            logger.error(f"❌ Ошибка установки родительских связей: {e}")

    async def _set_parent_relations_for_cards(
        self,
        parent_card_id: str,
        parent_card_title: str,
        cards: list[Dict[str, Any]],
    ) -> None:
        """Ставит parent-связи и ссылку на проект для заданного списка карточек."""
        if not cards:
            logger.warning("⚠️ Список карточек для parent-связей пуст")
            return

        logger.info(
            "🧭 CardMove|ParentRelationsStart|parent_card_id={}|cards_count={}",
            parent_card_id,
            len(cards),
        )

        parent_card_info = await self.kaiten_client.get_card(parent_card_id)
        parent_space_id = parent_card_info.get('space_id') if parent_card_info else settings.target_space_id
        parent_card_url = f"{settings.kaiten_web_base_url}/space/{parent_space_id}/boards/card/{parent_card_id}"

        tasks = []
        card_info = []

        for card in cards:
            child_card_id = str(card.get('id') or "").strip()
            if not child_card_id:
                continue
            card_title = card.get('title', 'Unknown')
            card_info.append((child_card_id, card_title))

            tasks.append(
                self.kaiten_client.add_parent_to_card(
                    child_card_id=child_card_id,
                    parent_card_id=parent_card_id
                )
            )

            current_description = card.get('description', '') or ''
            if '---' in current_description:
                parts = current_description.split('---')
                clean_description = '---'.join(parts[:-1]).strip() if len(parts) > 1 else current_description
            else:
                clean_description = current_description

            parent_link = f"\n\n---\n\n**📎 Проект:** [{parent_card_title}]({parent_card_url})"
            new_description = (clean_description + parent_link).strip()

            tasks.append(
                self.kaiten_client.update_card(
                    child_card_id,
                    {"description": new_description, "notify": False}
                )
            )

        if not tasks:
            logger.warning("⚠️ Нет валидных карточек для установки parent-связей")
            return
        logger.debug(
            "🧭 CardMove|ParentRelationsTasksPrepared|parent_card_id={}|cards_to_process={}|tasks_total={}",
            parent_card_id,
            len(card_info),
            len(tasks),
        )

        results = await asyncio.gather(*tasks, return_exceptions=True)

        success_count = 0
        for i in range(0, len(results), 2):
            parent_result = results[i]
            child_card_id, card_title = card_info[i // 2]
            if parent_result and not isinstance(parent_result, Exception):
                success_count += 1
                logger.debug(f"✅ Связь установлена для карточки '{card_title}' ({child_card_id})")
            else:
                logger.warning(f"⚠️ Не удалось установить связь для карточки '{card_title}' ({child_card_id})")

        logger.info(
            "🧭 CardMove|ParentRelationsDone|parent_card_id={}|success_count={}|total_cards={}",
            parent_card_id,
            success_count,
            len(card_info),
        )

    async def _update_project_card(self, card_id: str, board_id: str, board_title: str):
        """Обновляем карточку проекта с информацией о созданной доске"""
        try:
            # Сначала получаем текущее описание карточки
            card_info = await self.kaiten_client.get_card(card_id)
            current_description = card_info.get('description', '') if card_info else ''
            
            board_url = f"{settings.kaiten_web_base_url}/space/{settings.main_space_id}/boards/{settings.main_space_id}"
            board_info = f"🚀 **Создана доска проекта**: [Открыть доску с карточками]({board_url})\n\n"
            
            # Если есть текущее описание, добавляем информацию о доске через 2 переноса строки
            if current_description:
                new_description = f"{current_description}\n\n{board_info}"
            else:
                new_description = board_info
            
            update_data = {
                "description": new_description,
                "notify": False
            }
            
            await self.kaiten_client.update_card(card_id, update_data)
            logger.debug(f"🔗 Карточка обновлена ссылкой на доску (добавлено в описание)")
            
        except Exception as e:
            logger.error(f"❌ Ошибка обновления карточки: {e}")

    async def _bootstrap_first_card_on_temp_board(self, board_id: str, parent_card_id: str):
        """Готовит первую карточку по sort_order: метаданные чеклиста, иерархия, участники.

        Колонку не меняем — «В работе» задаётся на основной доске после миграции (BoardMigrationHandler).
        """
        try:
            logger.info("🧭 CardMove|FirstCardStart|board_id={}|parent_card_id={}", board_id, parent_card_id)
            if not hasattr(self, "_metadata_prepared_boards"):
                self._metadata_prepared_boards = set()
            # Ждем пока карточки создадутся
            await asyncio.sleep(3)
            
            # Получаем карточки доски
            cards = await self.kaiten_client.get_board_cards(board_id)
            if not cards:
                logger.warning(f"⚠️ Нет карточек в доске {board_id}")
                return
            logger.info("🧭 CardMove|FirstCardBoardCardsLoaded|board_id={}|cards_count={}", board_id, len(cards))

            checklist_manager = ChecklistManager(self.kaiten_client)
            if str(board_id) not in self._metadata_prepared_boards:
                await self._prepare_metadata_for_board_cards(board_id, cards, checklist_manager)
            
            # Находим первую карточку (с минимальным sort_order)
            first_card = min(cards, key=lambda c: c.get('sort_order', 999))
            first_card_id = first_card.get('id')
            first_card_title = first_card.get('title', 'Unknown')
            logger.info("🧭 CardMove|FirstCardSelected|board_id={}|card_id={}|title='{}'", board_id, first_card_id, first_card_title)

            # Колонку не проверяем: временная доска, затем единый перенос в очередь MAIN_BOARD.

            await asyncio.sleep(2)

            # Получаем ответственных из родительской карточки
            prepared_metadata = await checklist_manager._prepare_project_card_metadata(str(first_card_id))
            sanitized_count = int(prepared_metadata.get("sanitized_items") or 0)
            metadata_by_item_id = prepared_metadata.get("metadata_by_item_id") or {}
            metadata_synced = bool(prepared_metadata.get("metadata_synced"))
            if sanitized_count:
                logger.info(f"🧹 Очистили {sanitized_count} пунктов в первой карточке {first_card_id}")
            if metadata_synced:
                logger.info(f"🗂️ Синхронизировали metadata чек-листа в Redis/Postgres для карточки {first_card_id}")
            
            parent_card = await self.kaiten_client.get_card(parent_card_id)
            if not parent_card:
                logger.warning(f"⚠️ Не удалось получить родительскую карточку {parent_card_id}")
                return
            
            assignment_service = ResponsibleAssignmentService(self.kaiten_client)
            await assignment_service.assign_by_parent(
                str(first_card_id),
                str(parent_card_id),
                initial_move_to_work=True,
            )
            logger.info("🧭 CardMove|FirstCardDone|board_id={}|first_card_id={}", board_id, first_card_id)
            
        except Exception as e:
            logger.error(f"❌ Ошибка подготовки первой карточки на временной доске: {e}")

    async def _prepare_metadata_for_board_cards(
        self,
        board_id: str,
        cards: list[Dict[str, Any]],
        checklist_manager: ChecklistManager,
    ) -> None:
        """Подготавливает метаданные для карточек доски после копирования."""
        prepared_cards = 0
        sanitized_items = 0
        failed_cards = 0
        for card in cards:
            card_id = str(card.get("id") or "").strip()
            if not card_id:
                continue
            try:
                prepared = await checklist_manager._prepare_project_card_metadata(card_id)
                prepared_cards += 1
                sanitized_items += int(prepared.get("sanitized_items") or 0)
            except Exception as exc:
                failed_cards += 1
                logger.warning("⚠️ Ошибка подготовки metadata для карточки {}: {}", card_id, exc)
        logger.info(
            "🧹 Подготовка metadata доски {}: cards_prepared={} sanitized_items={} failed_cards={}",
            board_id,
            prepared_cards,
            sanitized_items,
            failed_cards,
        )

    async def _precalculate_checklist_due_dates_for_board(self, board_id: str) -> None:
        """Последовательно предрассчитывает due_date пунктов чек-листа для всех карточек доски."""
        cards = await self.kaiten_client.get_board_cards(board_id)
        if not cards:
            logger.warning("⚠️ Нет карточек для предрасчета сроков чек-листа в доске {}", board_id)
            return

        checklist_manager = ChecklistManager(self.kaiten_client)
        scheduler = ChecklistScheduler(self.kaiten_client, redis_runtime=self.redis_runtime)
        prepared_ok = 0
        schedule_ok = 0
        schedule_skipped = 0
        schedule_failed = 0

        for card in cards:
            card_id = str(card.get("id") or "").strip()
            if not card_id:
                continue
            try:
                await checklist_manager._prepare_project_card_metadata(card_id)
                prepared_ok += 1
                start_date = await scheduler._resolve_card_start_date(card_id)
                recalculated = await scheduler.recalculate_from_card_start(card_id, start_date)
                if recalculated:
                    schedule_ok += 1
                else:
                    schedule_skipped += 1
            except Exception as exc:
                schedule_failed += 1
                logger.warning(
                    "⚠️ Ошибка предрасчета due_date пунктов чек-листа для карточки {}: {}",
                    card_id,
                    exc,
                )

        logger.info(
            "📅 Предрасчет сроков чек-листа доски {}: metadata_prepared={} schedule_ok={} schedule_skipped={} schedule_failed={}",
            board_id,
            prepared_ok,
            schedule_ok,
            schedule_skipped,
            schedule_failed,
        )
        self._metadata_prepared_boards.add(str(board_id))