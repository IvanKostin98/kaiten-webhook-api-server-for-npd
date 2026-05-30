from typing import Dict, Any, List, Optional
from loguru import logger
import re
import asyncio
import uuid
from datetime import datetime, date, time, timezone

from microservices.npd_workflow_engine.handlers.base_handler import BaseHandler
from core.alerts import publish_alert
from core.config import settings
from core.utils.card_phase import resolve_card_phase
from core.utils.field_ownership import (
    FIELD_DUE_DATE,
    PHASE_DONE,
    detect_phase_from_column_title,
    SERVICE_CHECKLIST,
    can_write_field,
)
from microservices.npd_domain_engine.checklist_engine.checklist_metadata import (
    extract_trailing_json_obj,
    parse_checklist_metadata_from_comments,
    sanitize_item_text_for_project,
)
from microservices.npd_domain_engine.checklist_engine.checklist_metadata_store import ChecklistMetadataStore
from microservices.npd_domain_engine.checklist_engine.infrastructure.metadata_storage_gateway import (
    ChecklistMetadataStorageGateway,
)
from microservices.npd_domain_engine.checklist_engine.application.hierarchy_service import ChecklistHierarchyService
from microservices.npd_domain_engine.checklist_engine.application.membership_service import ChecklistMembershipService
from microservices.npd_domain_engine.checklist_engine.application.metadata_preparation_service import (
    ChecklistMetadataPreparationService,
)
from microservices.npd_domain_engine.checklist_engine.application.responsible_extraction_service import (
    ResponsibleExtractionService,
)
from microservices.npd_domain_engine.checklist_engine.launch_wave import LaunchWave
from microservices.npd_domain_engine.scheduling_engine.checklist_scheduler import ChecklistScheduler
from microservices.npd_workflow_engine.internal_domain_command import (
    build_programmatic_card_column_change_payload,
    publish_programmatic_card_column_change_domain_command,
)


class ChecklistManager(BaseHandler):
    """Унифицированный обработчик для управления чек-листами и участниками"""

    def __init__(
        self,
        kaiten_client,
        enable_scheduling: bool = True,
        metadata_store: Optional[ChecklistMetadataStore] = None,
    ):
        """Инициализирует экземпляр класса."""
        super().__init__(kaiten_client)
        self.enable_scheduling = enable_scheduling
        self.metadata_store = metadata_store or ChecklistMetadataStore()
        self.checklist_scheduler = ChecklistScheduler(
            kaiten_client,
            metadata_store=self.metadata_store,
        )
        self.metadata_storage_gateway = ChecklistMetadataStorageGateway(self.metadata_store)
        self.responsible_extraction_service = ResponsibleExtractionService(self)
        self.membership_service = ChecklistMembershipService(self)
        self.hierarchy_service = ChecklistHierarchyService(self)
        self.metadata_preparation_service = ChecklistMetadataPreparationService(self)
        self._users_uid_to_id_cache: Dict[str, str] = {}
        self._users_uid_cache_fetched_at = 0.0
        self._users_uid_cache_ttl_sec = 300.0
    
    async def handle(self, payload: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """Выполняет обработку входящего webhook-события."""
        event_type = payload.get("event")
        
        if event_type == "checklist_item:update":
            return await self._handle_item_update(payload)
        elif event_type == "card:update":
            return await self._handle_card_update(payload)
        
        return None

    async def _handle_item_update(self, payload: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """Обработка обновления пункта чек-листа"""
        item_data = payload.get("data", {})
        changes = item_data.get("changes", {})
        is_completed = item_data.get("completed") is True or item_data.get("checked") is True
        just_completed = changes.get("completed") is True or changes.get("checked") is True

        schedule_result = None
        # Пересчет дат последующих пунктов, если срок текущего пункта изменен вручную.
        if self.enable_scheduling:
            schedule_result = await self.checklist_scheduler.handle_checklist_item_update(payload)
            # Если это дублирующее событие (эхо от нашего же PATCH), обычно прерываем обработку.
            # Но при фактическом завершении пункта даем пройти иерархической post-обработке,
            # чтобы не терять collapse/rollback подпунктов в гонках.
            if (
                schedule_result
                and schedule_result.get("action") == "scheduling_state_echo_skipped"
                and not (is_completed and just_completed)
            ):
                return schedule_result
        
        hierarchy_result = None
        if is_completed and just_completed:
            if self._is_child_item(item_data):
                # Схлопывание иерархии при завершении дочернего пункта
                hierarchy_result = await self._collapse_hierarchy_on_completion(item_data)
            else:
                # Если завершили основной пункт, проверяем есть ли у него незавершенные дочерние
                hierarchy_result = await self._prevent_main_item_completion_if_children_pending(item_data)
                
        # Возвращаем комбинированный результат или любой из них
        if schedule_result and hierarchy_result:
            return {"schedule": schedule_result, "hierarchy": hierarchy_result}
        return hierarchy_result or schedule_result

    async def _prevent_main_item_completion_if_children_pending(self, item_data: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """Отменяет завершение основного пункта, если есть незавершенные дочерние"""
        try:
            card_id = item_data.get("card_id")
            item_id = item_data.get("id")
            item_text = item_data.get("text", "") or item_data.get("title", "")
            
            base_number = self._extract_item_number(item_text)
            if not base_number:
                return None
                
            card_full = await self.kaiten_client.get_card(card_id)
            if not card_full:
                return None
                
            has_children = False
            checklist_id = None
            
            for checklist in card_full.get('checklists', []):
                for item in checklist.get('items', []):
                    if str(item.get('id')) == str(item_id):
                        checklist_id = checklist.get('id')
                        
                    text = item.get('text', '') or item.get('title', '')
                    if self._has_same_base_number(text, base_number) and self._is_child_item(item):
                        has_children = True
                            
            if has_children and checklist_id:
                logger.info(f"⚠️ Попытка завершить основной пункт '{item_text}', но у него есть подпункты. Отменяем.")
                
                endpoint = f"/cards/{card_id}/checklists/{checklist_id}/items/{item_id}"
                await self.kaiten_client._make_request(
                    "PATCH", endpoint,
                    {"checked": False, "completed": False, "notify": False}
                )
                
                return {
                    "action": "main_item_completion_prevented",
                    "card_id": card_id,
                    "item_id": item_id
                }
                
            return None
        except Exception as e:
            logger.error(f"❌ Ошибка при проверке завершения основного пункта: {e}")
            return None

    async def _handle_card_update(self, payload: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """Обработка обновления карточки"""
        try:
            data = payload.get("data", {})
            changes = data.get("changes", {})
            schedule_result = None

            # Пересчет дат пунктов по дате старта карточки (переход в "В работе" / changed planned_start).
            if self.enable_scheduling:
                schedule_result = await self.checklist_scheduler.handle_card_update(payload)
                # Для goals_done не выходим раньше времени: после scheduling нужно
                # гарантированно выполнить post-step (collapse/move_to_done).
                if schedule_result and not changes.get("goals_done"):
                    return schedule_result
            
            # Проверка завершенных дочерних пунктов при изменении goals_done
            if changes.get("goals_done"):
                card_id = data.get("old", {}).get("id")
                if card_id:
                    if not self._should_process_goals_done_event(str(card_id), changes, payload):
                        # В ряде кейсов webhook goals_done приходит как duplicate,
                        # но в карточке все еще есть отмеченные подпункты, которые требуют
                        # отката/схлопывания. В таком случае не скипаем обработку.
                        has_checked_children = await self._has_checked_child_items(str(card_id))
                        if not has_checked_children:
                            defer_attempt = int(payload.get("_defer_attempt") or 0)
                            done_result = await self._check_and_move_to_done(str(card_id), defer_attempt=defer_attempt)
                            if isinstance(done_result, dict) and str(done_result.get("status") or "").lower() == "deferred":
                                return done_result
                            logger.debug(f"🔁 Пропускаем дубликат goals_done для карточки {card_id}")
                            return {
                                "action": "goals_done_duplicate_skipped",
                                "card_id": str(card_id),
                            }
                    logger.debug(f"🔍 Обнаружено изменение goals_done для карточки {card_id}")
                    await self._uncheck_top_level_parents_with_open_children(str(card_id))
                    result = await self._find_and_process_completed_child_items(str(card_id))
                    
                    # Проверяем, все ли чек-листы выполнены и перемещаем в "Готово"
                    defer_attempt = int(payload.get("_defer_attempt") or 0)
                    done_result = await self._check_and_move_to_done(str(card_id), defer_attempt=defer_attempt)
                    if isinstance(done_result, dict) and str(done_result.get("status") or "").lower() == "deferred":
                        return done_result
                    if result is not None:
                        return result
                    if schedule_result is not None:
                        return schedule_result
                    if done_result is not None:
                        return done_result
                    return None
                        
            if schedule_result is not None:
                return schedule_result
            return None
        except Exception as e:
            logger.error(f"❌ Ошибка обработки card:update: {e}")
            return None

    def _base_number_has_child_items(self, card: Dict[str, Any], base_number: str) -> bool:
        """True, если у top-level блока с данным номером ещё есть подпункты."""
        if not base_number:
            return False
        for checklist in card.get("checklists", []):
            for item in checklist.get("items", []):
                item_text = item.get("text", "") or item.get("title", "")
                if self._is_child_item(item) and self._has_same_base_number(item_text, base_number):
                    return True
        return False

    async def _has_checked_child_items(self, card_id: str) -> bool:
        """Проверяет, есть ли в карточке отмеченные подпункты."""
        try:
            card_full = await self.kaiten_client.get_card(card_id)
            if not card_full:
                return False
            for checklist in card_full.get("checklists", []):
                for item in checklist.get("items", []):
                    if self._is_child_item(item) and bool(item.get("checked") or item.get("completed")):
                        return True
            return False
        except Exception:
            return False

    async def _uncheck_top_level_parents_with_open_children(self, card_id: str) -> int:
        """Снимает галочку с top-level пунктов, у которых ещё есть подпункты (goals_done path)."""
        unchecked = 0
        try:
            card_full = await self.kaiten_client.get_card(card_id)
            if not card_full:
                return 0
            for checklist in card_full.get("checklists", []):
                checklist_id = checklist.get("id")
                for item in checklist.get("items", []):
                    if self._is_child_item(item):
                        continue
                    if not bool(item.get("checked") or item.get("completed")):
                        continue
                    item_id = item.get("id")
                    item_text = item.get("text", "") or item.get("title", "")
                    base_number = self._extract_item_number(item_text)
                    if not base_number or not self._base_number_has_child_items(card_full, base_number):
                        continue
                    endpoint = f"/cards/{card_id}/checklists/{checklist_id}/items/{item_id}"
                    await self.kaiten_client._make_request(
                        "PATCH",
                        endpoint,
                        {"checked": False, "completed": False, "notify": False},
                    )
                    unchecked += 1
                    logger.info(
                        "⚠️ Снята галочка с top-level пункта '{}' (card_id={}): есть незакрытые подпункты",
                        item_text[:80],
                        card_id,
                    )
            return unchecked
        except Exception as exc:
            logger.warning(
                "⚠️ Не удалось проверить top-level пункты перед схлопыванием: card_id={} err={}",
                card_id,
                exc,
            )
            return unchecked

    def _should_process_goals_done_event(self, card_id: str, changes: Dict[str, Any], payload: Dict[str, Any]) -> bool:
        """Проверяет, что событие goals_done не является дубликатом."""
        scheduler = getattr(self, "checklist_scheduler", None)
        runtime = getattr(scheduler, "redis_runtime", None)
        if runtime is None or not hasattr(runtime, "dedup_once"):
            return True
        dedup_payload = {
            "card_id": str(card_id),
            "goals_done": changes.get("goals_done"),
            "changes_keys": sorted(list((changes or {}).keys())),
            "event": payload.get("event"),
            "old_goals_done": ((payload.get("data") or {}).get("old") or {}).get("goals_done"),
            "new_goals_done": ((payload.get("data") or {}).get("new") or {}).get("goals_done"),
        }
        try:
            is_new = bool(runtime.dedup_once("checklist-goals-done", dedup_payload))
            return is_new
        except Exception:
            return True
    
    async def _find_and_process_completed_child_items(self, card_id: str) -> Optional[Dict[str, Any]]:
        """Находит и обрабатывает завершенные дочерние пункты."""
        try:
            card_full = await self.kaiten_client.get_card(card_id)
            if not card_full:
                return None

            completed_child_items = []
            processed_base_numbers = set()
            
            for checklist in card_full.get('checklists', []):
                for item in checklist.get('items', []):
                    if item.get('checked') and self._is_child_item(item):
                        item_text = item.get('text', '') or item.get('title', '')
                        base_number = self._extract_base_number(item_text)
                        # Для одного базового пункта (например, "1") схлопывание нужно запускать только один раз.
                        # Иначе одни и те же webhook-события провоцируют повторные no-op и лишние GET /cards.
                        if not base_number or base_number in processed_base_numbers:
                            continue
                        processed_base_numbers.add(base_number)
                        completed_child_items.append({
                            'card_id': card_id,
                            'checklist_id': checklist.get('id'),
                            'item_id': item.get('id'),
                            'item_text': item_text
                        })

            if not completed_child_items:
                logger.debug(f"ℹ️ В карточке {card_id} нет завершенных дочерних пунктов")
                return None

            logger.info(
                "🎯 Найдено {} завершенных дочерних пунктов в карточке {}",
                len(completed_child_items),
                card_id,
            )
            
            results = []
            for completed_item in completed_child_items:
                logger.debug(f"🔄 Обрабатываем завершенный пункт: '{completed_item['item_text']}'")
                
                # _collapse_hierarchy_on_completion схлопывает блок при первом завершённом подпункте
                item_data = {
                    "card_id": completed_item['card_id'],
                    "id": completed_item['item_id'],
                    "text": completed_item['item_text']
                }
                
                result = await self._collapse_hierarchy_on_completion(item_data)
                
                results.append({
                    'item_id': completed_item['item_id'],
                    'success': result.get("success", False)
                })

            return {
                "action": "hierarchy_collapsed_multiple",
                "card_id": card_id,
                "results": results
            }

        except Exception as e:
            logger.error(f"❌ Ошибка поиска завершенных пунктов: {e}")
            return None

    async def _final_sort_checklists(self, card_id: str):
        """Финальная сортировка всех пунктов чек-листа в карточке"""
        try:
            logger.debug(f"🔢 Выполняем сортировку для карточки {card_id}")
            
            card_full = await self.kaiten_client.get_card(card_id)
            if not card_full:
                return False

            checklists = card_full.get('checklists', [])
            if not checklists:
                return True

            sorted_count = 0
            for checklist in checklists:
                checklist_id = checklist.get('id')
                items = checklist.get('items', [])
                
                if len(items) <= 1:
                    continue
                
                sorted_items = self._sort_checklist_items(items)
                success = await self._apply_sorted_order(card_id, checklist_id, sorted_items)
                if success:
                    sorted_count += 1

            logger.debug(f"✅ Сортировка завершена: отсортировано {sorted_count} чек-листов")
            return sorted_count > 0

        except Exception as e:
            logger.error(f"❌ Ошибка сортировки чек-листов: {e}")
            return False

    def _sort_checklist_items(self, items: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """Сортирует пункты чек-листа по номеру как числа"""
        def extract_number_tuple(item_text: str) -> tuple:
            """Извлекает номер пункта в виде кортежа чисел."""
            if not item_text:
                return (float('inf'),)
            
            clean_text = item_text.replace('\\[', '[').replace('\\]', ']')
            match = re.match(r'^(\d+(?:\.\d+)*)', clean_text.strip())
            if match:
                numbers = match.group(1).split('.')
                return tuple(float(num) for num in numbers)
            
            return (float('inf'),)

        items_copy = items.copy()
        items_copy.sort(key=lambda item: extract_number_tuple(
            item.get('text', '') or item.get('title', '')
        ))
        
        return items_copy

    async def _apply_sorted_order(self, card_id: str, checklist_id: str, sorted_items: List[Dict[str, Any]]) -> bool:
        """Применяет новый порядок сортировки пунктов."""
        try:
            base_sort_order = 1000.0
            success_count = 0
            for index, item in enumerate(sorted_items):
                item_id = item.get('id')
                sort_order = base_sort_order + (index * 1000.0)
                update_data = {
                    "sort_order": sort_order,
                    "notify": False
                }
                endpoint = f"/cards/{card_id}/checklists/{checklist_id}/items/{item_id}"
                try:
                    result = await self.kaiten_client._make_request("PATCH", endpoint, update_data)
                    if result is not None:
                        success_count += 1
                except Exception:
                    continue

            return success_count == len(sorted_items)

        except Exception as e:
            logger.error(f"❌ Ошибка применения сортировки: {e}")
            return False

    async def _collapse_hierarchy_on_completion(self, item_data: Dict[str, Any]) -> Dict[str, Any]:
        """Схлопывает иерархию при завершении любого дочернего пункта (не ждём остальные подпункты)."""
        card_id = item_data.get("card_id")
        completed_item_id = item_data.get("id")
        completed_item_text = item_data.get("text", "") or item_data.get("title", "")
        
        base_number = self._extract_base_number(completed_item_text)
        if not base_number:
            return {"action": "hierarchy_collapse_skipped", "reason": "no_base_number"}

        # Защита от раннего схлопывания: если scheduling-правила запрещают
        # текущее завершение (stage/launch_type), схлопывание откладываем.
        scheduler = getattr(self, "checklist_scheduler", None)
        if scheduler is not None and hasattr(scheduler, "_validate_completion_order"):
            try:
                validation = await scheduler._validate_completion_order(str(card_id), str(completed_item_id))
            except Exception:
                validation = {"allowed": True, "blocked_by": []}
            if not bool((validation or {}).get("allowed", True)):
                rolled_back = False
                if hasattr(scheduler, "_rollback_item_completion"):
                    try:
                        await scheduler._rollback_item_completion(str(card_id), str(completed_item_id))
                        rolled_back = True
                    except Exception as exc:
                        logger.warning(
                            "⚠️ Не удалось откатить инициирующий подпункт {} перед отменой схлопывания: {}",
                            completed_item_id,
                            exc,
                        )
                if rolled_back:
                    blocked_by = "; ".join((validation or {}).get("blocked_by") or []) or "unknown"
                    try:
                        logger.log(
                            "BUSINESS",
                            "Business|ОткатПодпунктаПередСхлопыванием|карточка={}|пункт={}|блокирует={}",
                            card_id,
                            completed_item_id,
                            blocked_by,
                        )
                    except Exception:
                        logger.info(
                            "Business|ОткатПодпунктаПередСхлопыванием|карточка={}|пункт={}|блокирует={}",
                            card_id,
                            completed_item_id,
                            blocked_by,
                        )
                logger.debug(
                    "⏳ Схлопывание для base={} отложено: завершение пункта {} заблокировано stage/launch_type: {}. rollback={}",
                    base_number,
                    completed_item_id,
                    "; ".join((validation or {}).get("blocked_by") or []),
                    "ok" if rolled_back else "skip",
                )
                return {
                    "action": "hierarchy_collapse_skipped",
                    "reason": "stage_order_blocked",
                    "rolled_back": rolled_back,
                }

        # Добавляем небольшую задержку, чтобы дать возможность другим вебхукам сохраниться в БД Kaiten
        await asyncio.sleep(0.5)

        card_full = await self.kaiten_client.get_card(card_id)
        if not card_full:
            return {"action": "hierarchy_collapse_skipped", "reason": "card_not_found"}

        logger.info(
            "🎯 Завершён подпункт {} (base={}). Схлопываем иерархию без ожидания остальных подпунктов.",
            completed_item_id,
            base_number,
        )

        # Блокировка в Redis, чтобы предотвратить параллельное схлопывание одного и того же блока
        redis_runtime = self.checklist_scheduler.redis_runtime
        with redis_runtime.card_lock(f"collapse_{card_id}_{base_number}", scope="hierarchy", blocking_timeout_sec=2) as acquired:
            if not acquired:
                logger.debug(f"⏳ Другой процесс уже схлопывает блок {base_number}. Пропускаем.")
                return {"action": "hierarchy_collapse_skipped", "reason": "already_collapsing"}
                
            success = await self._collapse_hierarchy(
                card_id,
                completed_item_id,
                completed_item_text,
                base_number=base_number,
            )

            return {
                "action": "hierarchy_collapsed",
                "card_id": card_id,
                "completed_item_id": completed_item_id,
                "success": success
            }

    async def _collapse_hierarchy(
        self,
        card_id: str,
        completed_item_id: str,
        completed_item_text: str,
        *,
        base_number: Optional[str] = None,
    ) -> bool:
        """Основная логика схлопывания иерархии"""
        try:
            resolved_base = base_number or self._extract_base_number(completed_item_text)
            if not resolved_base:
                logger.error(f"❌ Не удалось извлечь базовый номер: '{completed_item_text}'")
                return False

            return await self._collapse_hierarchy_by_id(
                card_id,
                completed_item_id,
                completed_item_text,
                resolved_base,
            )
            
        except Exception as e:
            logger.error(f"❌ Ошибка схлопывания иерархии: {e}")
            return False

    async def _collapse_hierarchy_by_id(self, card_id: str, completed_item_id: str, completed_item_text: str, base_number: str) -> bool:
        """Схлопывает иерархию по идентификатору завершенного пункта."""
        try:
            card_full = await self.kaiten_client.get_card(card_id)
            if not card_full:
                return False

            items_to_delete = []
            completed_item_found = False
            original_main_item_id = None
            max_due_date = None
            
            logger.debug(f"🔄 Ищем пункт по ID: '{completed_item_id}'")
            
            # Сначала найдем максимальный due_date среди всех подпунктов этого base_number
            for checklist in card_full.get('checklists', []):
                for item in checklist.get('items', []):
                    item_text = item.get('text', '') or item.get('title', '')
                    if self._has_same_base_number(item_text, base_number):
                        due = item.get('due_date')
                        if due:
                            if not max_due_date or due > max_due_date:
                                max_due_date = due
            
            for checklist in card_full.get('checklists', []):
                checklist_id = checklist.get('id')
                items = checklist.get('items', [])
                
                for item in items:
                    item_id = str(item.get('id'))
                    item_text = item.get('text', '') or item.get('title', '')
                    
                    if self._has_same_base_number(item_text, base_number):
                        if item_id == str(completed_item_id):
                            completed_item_found = True
                            logger.debug(f"🎯 Найден завершенный пункт: '{item_text}'")
                            promote_due = self._resolve_promoted_due_date(item, max_due_date)
                            success = await self._promote_to_main_item(
                                card_id,
                                checklist_id,
                                item_id,
                                item_text,
                                base_number,
                                promote_due,
                            )
                            if not success:
                                return False
                        else:
                            if not self._is_child_item(item) and original_main_item_id is None:
                                original_main_item_id = str(item_id)
                            items_to_delete.append((checklist_id, item.get('id')))

            # Если мы не нашли завершенный пункт по ID, возможно он уже был удален или переименован.
            # В таком случае попробуем найти любой подпункт с таким же базовым номером и превратить его в основной.
            if not completed_item_found:
                logger.info(f"ℹ️ Не удалось найти пункт по ID {completed_item_id}. Ищем любой другой подпункт для схлопывания.")
                for checklist in card_full.get('checklists', []):
                    checklist_id = checklist.get('id')
                    items = checklist.get('items', [])
                    for item in items:
                        item_id = str(item.get('id'))
                        item_text = item.get('text', '') or item.get('title', '')
                        if self._has_same_base_number(item_text, base_number) and self._is_child_item(item):
                            completed_item_found = True
                            completed_item_id = item_id
                            logger.debug(f"🎯 Найден альтернативный пункт для схлопывания: '{item_text}'")
                            promote_due = self._resolve_promoted_due_date(item, max_due_date)
                            success = await self._promote_to_main_item(
                                card_id,
                                checklist_id,
                                item_id,
                                item_text,
                                base_number,
                                promote_due,
                            )
                            if not success:
                                return False
                            # Удаляем этот пункт из списка на удаление, так как мы его только что переименовали
                            items_to_delete = [i for i in items_to_delete if i[1] != int(item_id)]
                            break
                    if completed_item_found:
                        break

            if not completed_item_found:
                same_base_items = []
                for checklist in card_full.get('checklists', []):
                    for item in checklist.get('items', []):
                        item_text = item.get('text', '') or item.get('title', '')
                        if self._has_same_base_number(item_text, base_number):
                            same_base_items.append(item)
                # Конкурентный вебхук мог уже завершить схлопывание — это допустимый no-op.
                logger.info(
                    "ℹ️ Схлопывание пропущено: подходящий пункт не найден (base_number: {}, same_base_items: {})",
                    base_number,
                    len(same_base_items),
                )
                return True

            # Последовательное удаление пунктов (после переименования основного пункта)
            deleted_item_ids = []
            for checklist_id, item_id in items_to_delete:
                if str(item_id) == completed_item_id:
                    continue
                sid = str(item_id)
                try:
                    if await self._delete_checklist_item(card_id, checklist_id, item_id):
                        deleted_item_ids.append(sid)
                except Exception:
                    continue
            deleted_count = len(deleted_item_ids)

            if original_main_item_id and completed_item_id:
                await self._relink_metadata_after_promotion(
                    card_id=card_id,
                    source_item_id=original_main_item_id,
                    target_item_id=completed_item_id,
                )
            if deleted_item_ids:
                await self._remove_metadata_for_items(card_id, deleted_item_ids)

            await self._mark_item_hierarchy_collapsed(card_id, completed_item_id)

            logger.info(f"✅ Иерархия схлопнута: удалено {deleted_count} пунктов")
            return True

        except Exception as e:
            logger.error(f"❌ Ошибка схлопывания: {e}")
            return False

    @staticmethod
    def _resolve_promoted_due_date(item: Dict[str, Any], fallback_due: Optional[str]) -> Optional[str]:
        """Возвращает due_date для схлопнутого пункта без отката раннего завершения в будущее."""
        raw_due = str(item.get("due_date") or fallback_due or "").strip()
        if not raw_due:
            return None
        # При раннем завершении пункт не должен снова получить будущую дату после promotion.
        if bool(item.get("checked") or item.get("completed")):
            date_part = raw_due[:10]
            if len(date_part) == 10:
                today = datetime.now(timezone.utc).date().isoformat()
                if date_part > today:
                    return today
        return raw_due

    async def _promote_to_main_item(self, card_id: str, checklist_id: str, item_id: str, item_text: str, base_number: str, due_date: Optional[str] = None) -> bool:
        """Превращает дочерний пункт в основной"""
        try:
            clean_text = self._create_clean_main_item_text(item_text, base_number)
            
            update_data = {
                "text": clean_text,
                "notify": False
            }
            if due_date:
                update_data["due_date"] = due_date
            
            endpoint = f"/cards/{card_id}/checklists/{checklist_id}/items/{item_id}"
            result = await self.kaiten_client._make_request("PATCH", endpoint, update_data)
            
            if result:
                logger.debug(f"✅ Пункт преобразован: '{clean_text}' (срок: {due_date})")
                return True
            else:
                logger.error("❌ Ошибка преобразования пункта")
                return False
                
        except Exception as e:
            logger.error(f"❌ Ошибка преобразования: {e}")
            return False

    async def _extract_responsibles_from_card(self, card: Dict[str, Any]) -> Dict[str, List[str]]:
        """Извлекает ответственных из полей карточки."""
        return await self.responsible_extraction_service.extract_from_card(card)

    async def _get_users_uid_map(self) -> Dict[str, str]:
        """Возвращает карту пользователей по `uid`."""
        return await self.responsible_extraction_service.get_users_uid_map()

    async def _get_needed_users_for_card(
        self,
        card_id: str,
        all_responsibles: Dict[str, List[str]],
        metadata_by_item_id: Optional[Dict[str, Dict[str, Any]]] = None,
        launch_wave: Optional[LaunchWave] = None,
    ) -> List[str]:
        """Возвращает пользователей, которых нужно добавить в карточку."""
        return await self.membership_service.get_needed_users_for_card(
            card_id=card_id,
            all_responsibles=all_responsibles,
            metadata_by_item_id=metadata_by_item_id,
            launch_wave=launch_wave,
        )

    async def _create_checklist_hierarchy(
        self,
        card_id: str,
        all_responsibles: Dict[str, List[str]],
        metadata_by_item_id: Optional[Dict[str, Dict[str, Any]]] = None,
        launch_wave: Optional[LaunchWave] = None,
    ) -> bool:
        """Создает иерархию пунктов чек-листа."""
        return await self.hierarchy_service.create_checklist_hierarchy(
            card_id=card_id,
            all_responsibles=all_responsibles,
            metadata_by_item_id=metadata_by_item_id,
            launch_wave=launch_wave,
        )

    async def _create_subitems_for_responsibles(self, card_id: str, checklist_id: str, original_item: Dict[str, Any], 
                                          user_ids: List[str]) -> bool:
        """Создает подпункты для ответственных ролей."""
        return await self.hierarchy_service.create_subitems_for_responsibles(
            card_id=card_id,
            checklist_id=checklist_id,
            original_item=original_item,
            user_ids=user_ids,
        )

    async def _create_subitem(self, card_id: str, checklist_id: str, original_text: str, 
                            subitem_number: str, user_id: str, due_date: Optional[str] = None) -> bool:
        """Создает подпункт."""
        return await self.hierarchy_service.create_subitem(
            card_id=card_id,
            checklist_id=checklist_id,
            original_text=original_text,
            subitem_number=subitem_number,
            user_id=user_id,
            due_date=due_date,
        )

    async def _get_board_cards(self, board_id: str) -> List[Dict[str, Any]]:
        """Получает карточки через целевое пространство"""
        try:
            space_boards = await self.kaiten_client._make_request("GET", f"/spaces/{settings.target_space_id}/boards")
            if not space_boards:
                return []
            
            all_cards = []
            for board in space_boards:
                board_cards = await self._get_cards_for_board(board.get('id'))
                if board_cards:
                    all_cards.extend(board_cards)
            
            filtered_cards = [
                card for card in all_cards 
                if str(card.get('board_id')) == str(board_id)
            ]
            
            return filtered_cards
            
        except Exception as e:
            logger.error(f"❌ Ошибка получения карточек: {e}")
            return []

    async def _get_cards_for_board(self, board_id: str) -> List[Dict[str, Any]]:
        """Получает карточки для конкретной доски"""
        try:
            cards = await self.kaiten_client._make_request("GET", f"/cards?board_id={board_id}&limit=100")
            if cards:
                return cards
            
            return await self._find_cards_by_board_search(board_id)
            
        except Exception as e:
            logger.error(f"❌ Ошибка получения карточек для доски: {e}")
            return []

    async def _find_cards_by_board_search(self, board_id: str) -> List[Dict[str, Any]]:
        """Ищет карточки через поиск по всем карточкам"""
        try:
            all_cards = await self.kaiten_client._make_request("GET", f"/cards?limit=500")
            if not all_cards:
                return []
            
            board_cards = [
                card for card in all_cards 
                if str(card.get('board_id')) == str(board_id)
            ]
            
            return board_cards
            
        except Exception as e:
            logger.error(f"❌ Ошибка поиска карточек: {e}")
            return []

    async def _get_checklist_items(self, card_id: str, checklist_id: str) -> List[Dict[str, Any]]:
        """Получает все пункты чек-листа"""
        try:
            card_full = await self.kaiten_client.get_card(card_id)
            if not card_full:
                return []
                
            for checklist in card_full.get('checklists', []):
                if str(checklist.get('id')) == str(checklist_id):
                    return checklist.get('items', [])
            return []
        except Exception as e:
            logger.error(f"❌ Ошибка получения пунктов чек-листа: {e}")
            return []

    async def _find_user_by_uuid(self, uuid: str) -> Optional[Dict[str, Any]]:
        """Находит пользователя по `uuid`."""
        try:
            users = await self.kaiten_client._make_request("GET", f"/users?limit=100")
            if users:
                for user in users:
                    if user.get('uid') == uuid:
                        return user
            return None
        except Exception as e:
            logger.error(f"❌ Ошибка поиска пользователя: {e}")
            return None

    async def _add_members_to_card(self, card_id: str, user_ids: List[str]) -> bool:
        """Добавляет участников в карточку последовательно."""
        try:
            success_count = 0
            for user_id in user_ids:
                endpoint = f"/cards/{card_id}/users"
                add_user_data = {
                    "user_id": int(user_id),
                    "notify": False
                }
                try:
                    result = await self.kaiten_client._make_request("POST", endpoint, add_user_data)
                    if result is not None:
                        success_count += 1
                except Exception:
                    continue

            return success_count > 0
                    
        except Exception as e:
            logger.error(f"❌ Ошибка добавления участников: {e}")
            return False

    async def _assign_responsible_to_item(self, card_id: str, checklist_id: str, item_id: str, user_id: str) -> bool:
        """Присваивает ответственного к конкретному пункту чек-листа"""
        try:
            update_data = {
                "responsible_id": int(user_id),
                "notify": False
            }
            
            endpoint = f"/cards/{card_id}/checklists/{checklist_id}/items/{item_id}"
            result = await self.kaiten_client._make_request("PATCH", endpoint, update_data)
            
            return result is not None
                
        except Exception as e:
            logger.error(f"❌ Ошибка присвоения ответственного: {e}")
            return False

    async def _update_item_text(self, card_id: str, checklist_id: str, item_id: str, new_text: str) -> bool:
        """Обновляет текст пункта чек-листа."""
        try:
            endpoint = f"/cards/{card_id}/checklists/{checklist_id}/items/{item_id}"
            result = await self.kaiten_client._make_request(
                "PATCH",
                endpoint,
                {"text": new_text, "notify": False},
            )
            return result is not None
        except Exception as e:
            logger.error(f"❌ Ошибка обновления текста пункта: {e}")
            return False

    def _resolve_item_responsible_type(
        self,
        item: Dict[str, Any],
        fallback_text: Optional[str] = None,
        metadata_by_item_id: Optional[Dict[str, Dict[str, Any]]] = None,
    ) -> Optional[str]:
        """Определяет тип ответственного для пункта."""
        item_id = str(item.get("id") or "")
        if metadata_by_item_id and item_id:
            from_meta = str(
                (metadata_by_item_id.get(item_id) or {}).get("responsible") or ""
            ).strip()
            if from_meta:
                return from_meta

        item_text = fallback_text
        if item_text is None:
            item_text = item.get("text", "") or item.get("title", "")
        if not item_text:
            return None
        return self._find_responsible_type_in_text(item_text)

    async def _catch_up_responsible_launch_waves(self, card_id: str) -> None:
        """Догоняет следующую волну ответственных после схлопывания (без ожидания user webhook)."""
        try:
            from microservices.npd_domain_engine.responsible_engine.application.responsible_assignment_service import (
                catch_up_launch_waves_after_checklist_change,
            )

            await catch_up_launch_waves_after_checklist_change(
                self.kaiten_client,
                card_id,
                metadata_store=self.metadata_store,
            )
        except Exception as exc:
            logger.warning(
                "⚠️ Догон волны ответственных после изменения чеклиста не выполнен: card_id={} err={}",
                card_id,
                exc,
            )

    async def _load_metadata_from_storage(self, card_id: str) -> Dict[str, Dict[str, Any]]:
        """Загружает метаданные из хранилища."""
        return await self.metadata_storage_gateway.load(card_id)

    async def _save_metadata_to_storage(
        self,
        card_id: str,
        metadata_by_item_id: Dict[str, Dict[str, Any]],
    ) -> bool:
        """Сохраняет метаданные в хранилище."""
        return await self.metadata_storage_gateway.save(card_id, metadata_by_item_id)

    async def _load_legacy_metadata_from_comments(self, card_id: str) -> Dict[str, Dict[str, Any]]:
        """Загружает исторические метаданные из комментариев карточки."""
        try:
            comments = await self.kaiten_client._make_request("GET", f"/cards/{card_id}/comments")
            return parse_checklist_metadata_from_comments(comments)
        except Exception:
            return {}

    async def _prepare_project_card_metadata(self, card_id: str) -> Dict[str, Any]:
        """Готовит метаданные проектной карточки."""
        return await self.metadata_preparation_service.prepare_project_card_metadata(card_id)

    async def _delete_checklist_item(self, card_id: str, checklist_id: str, item_id: str) -> bool:
        """Удаляет пункт чек-листа"""
        try:
            endpoint = f"/cards/{card_id}/checklists/{checklist_id}/items/{item_id}"
            result = await self.kaiten_client._make_request("DELETE", endpoint)
            return result is not None
        except Exception as e:
            logger.error(f"❌ Ошибка удаления пункта: {e}")
            return False

    async def _mark_item_hierarchy_collapsed(self, card_id: str, item_id: str) -> None:
        """Помечает promoted пункт, чтобы launch wave не пересоздавал подпункты."""
        try:
            target_id = str(item_id or "").strip()
            if not target_id:
                return
            metadata_by_item_id = await self._load_metadata_from_storage(card_id)
            if metadata_by_item_id is None:
                metadata_by_item_id = {}
            entry = dict(metadata_by_item_id.get(target_id) or {})
            entry["hierarchy_collapsed"] = True
            metadata_by_item_id[target_id] = entry
            await self._save_metadata_to_storage(card_id, metadata_by_item_id)
        except Exception as exc:
            logger.warning(
                "⚠️ Не удалось пометить пункт {} как схлопнутый (card_id={}): {}",
                item_id,
                card_id,
                exc,
            )

    async def _relink_metadata_after_promotion(
        self,
        card_id: str,
        source_item_id: str,
        target_item_id: str,
    ) -> None:
        """Переносит метаданные после промоушена подпункта в основной."""
        try:
            metadata_by_item_id = await self._load_metadata_from_storage(card_id)
            if not metadata_by_item_id:
                return
            source_id = str(source_item_id or "").strip()
            target_id = str(target_item_id or "").strip()
            if not source_id or not target_id:
                return
            if target_id in metadata_by_item_id:
                metadata_by_item_id[target_id]["hierarchy_collapsed"] = True
                metadata_by_item_id.pop(source_id, None)
                await self._save_metadata_to_storage(card_id, metadata_by_item_id)
                return
            source_meta = metadata_by_item_id.get(source_id)
            if not isinstance(source_meta, dict):
                return
            metadata_by_item_id[target_id] = dict(source_meta)
            metadata_by_item_id[target_id]["hierarchy_collapsed"] = True
            metadata_by_item_id.pop(source_id, None)
            await self._save_metadata_to_storage(card_id, metadata_by_item_id)
            logger.debug(
                "🗂️ Metadata перенесена с пункта {} на {} в карточке {}",
                source_id,
                target_id,
                card_id,
            )
        except Exception as exc:
            logger.warning(
                "⚠️ Не удалось перенести metadata при схлопывании карточки {}: {}",
                card_id,
                exc,
            )

    async def _remove_metadata_for_items(self, card_id: str, item_ids: List[str]) -> None:
        """Удаляет метаданные для удаленных пунктов."""
        try:
            metadata_by_item_id = await self._load_metadata_from_storage(card_id)
            if not metadata_by_item_id:
                return
            changed = False
            for raw_item_id in item_ids:
                item_id = str(raw_item_id or "").strip()
                if item_id and item_id in metadata_by_item_id:
                    metadata_by_item_id.pop(item_id, None)
                    changed = True
            if not changed:
                return
            await self._save_metadata_to_storage(card_id, metadata_by_item_id)
            logger.debug(
                "🧹 Удалили metadata для {} пунктов в карточке {}",
                len(item_ids),
                card_id,
            )
        except Exception as exc:
            logger.warning(
                "⚠️ Не удалось удалить metadata удаленных пунктов карточки {}: {}",
                card_id,
                exc,
            )

    # === УТИЛИТЫ ===
    
    def _is_child_item(self, item: Dict[str, Any]) -> bool:
        """Проверяет дочерний пункт."""
        item_text = item.get('text', '') or item.get('title', '')
        clean_text = item_text.replace('\\[', '[').replace('\\]', ']')
        return bool(re.search(r'^\d+\.\d+', clean_text.strip()))

    def _extract_base_number(self, item_text: str) -> Optional[str]:
        """Извлекает базовый номер."""
        clean_text = item_text.replace('\\[', '[').replace('\\]', ']')
        match = re.match(r'^(\d+)\.\d+', clean_text.strip())
        return match.group(1) if match else None

    def _has_same_base_number(self, item_text: str, base_number: str) -> bool:
        """Проверяет совпадение базового номера пункта."""
        clean_text = item_text.replace('\\[', '[').replace('\\]', ']')
        item_base = self._extract_base_number(clean_text)
        if item_base:
            return item_base == base_number
        
        match = re.match(r'^(\d+)[\.\)\s]', clean_text.strip())
        return match and match.group(1) == base_number

    def _find_responsible_type_in_text(self, text: str) -> Optional[str]:
        """Ищет тип ответственного в тексте пункта."""
        if not text:
            return None
        
        clean_text = text.replace('\\[', '[').replace('\\]', ']')
        matches = re.findall(r'\[([^\]]+)\]', clean_text)
        
        for match in matches:
            token = str(match).strip()
            if token:
                return token

        meta = self._extract_trailing_json_obj(clean_text)
        if isinstance(meta, dict):
            token = str(meta.get("Ответственный", "")).strip()
            if token:
                return token
        
        return None

    def _create_clean_main_item_text(self, child_text: str, base_number: str) -> str:
        """Формирует текст основного пункта без служебного JSON."""
        clean_text = self._sanitize_item_text_for_project(child_text)
        clean_text = re.sub(r'^\d+\.\d+\.?\s*', f"{base_number} ", clean_text)
        return re.sub(r'\s{2,}', ' ', clean_text).strip()

    def _create_subitem_text(self, original_text: str, subitem_number: str) -> str:
        """Формирует текст подпункта."""
        clean_text = self._sanitize_item_text_for_project(original_text)
        clean_text = re.sub(r'^\d+[\.\)\s]*', '', clean_text)
        return f"{subitem_number}. {clean_text.strip()}"

    def _extract_item_number(self, item_text: str) -> str:
        """Извлекает пункт номер."""
        clean_text = item_text.replace('\\[', '[').replace('\\]', ']')
        match = re.match(r'^(\d+)[\.\)\s]*', clean_text.strip())
        return match.group(1) if match else "1"

    @staticmethod
    def _normalize_responsible_type(value: str) -> str:
        """Нормализует наименование типа ответственного."""
        return re.sub(r"\s+", " ", str(value or "").strip()).lower()

    @staticmethod
    def _compact_responsible_type(value: str) -> str:
        """Возвращает сокращенное обозначение типа ответственного."""
        return re.sub(r"[^a-zа-яё0-9]+", "", str(value or "").lower())

    def _resolve_responsible_user_ids(self, token: str, all_responsibles: Dict[str, List[str]]) -> List[str]:
        """Возвращает `user_id` для указанного типа ответственного."""
        norm_token = self._normalize_responsible_type(token)
        compact_token = self._compact_responsible_type(token)
        if not norm_token:
            return []
        for key, user_ids in all_responsibles.items():
            if self._normalize_responsible_type(key) == norm_token:
                return user_ids or []
        if compact_token:
            for key, user_ids in all_responsibles.items():
                if self._compact_responsible_type(key) == compact_token:
                    return user_ids or []
        return []

    async def _sanitize_project_card_checklists(self, card_id: str) -> int:
        """Очищает тексты пунктов проектной карточки от служебного JSON."""
        prepared = await self._prepare_project_card_metadata(card_id)
        return int(prepared.get("sanitized_items") or 0)

    @staticmethod
    def _extract_trailing_json_obj(text: str) -> Optional[Dict[str, Any]]:
        """Извлекает завершающий JSON-объект из текста."""
        return extract_trailing_json_obj(text)

    def _sanitize_item_text_for_project(self, text: str) -> str:
        """Удаляет служебный JSON из текста пункта проекта."""
        return sanitize_item_text_for_project(text)
    
    # === АВТОМАТИЧЕСКОЕ ПЕРЕМЕЩЕНИЕ В "ГОТОВО" ===
    
    async def _check_and_move_to_done(self, card_id: str, defer_attempt: int = 0) -> Optional[Dict[str, Any]]:
        """Проверяет выполнение всех чек-листов и перемещает карточку в 'Готово'"""
        try:
            await self._uncheck_top_level_parents_with_open_children(card_id)

            card = await self.kaiten_client.get_card(card_id)
            if not card:
                return None

            goals_total = card.get('goals_total', 0)
            goals_done = card.get('goals_done', 0)

            from microservices.npd_domain_engine.checklist_engine import checklist_item_utils as item_utils

            checklist_complete = item_utils.is_card_top_level_checklist_complete(card)

            # Перемещаем, только если все top-level пункты реально завершены
            if goals_total > 0 and checklist_complete:
                await self._find_and_process_completed_child_items(card_id)
                board_id = card.get('board_id')
                if not board_id:
                    return None
                
                # Получаем колонки доски
                board_info = await self.kaiten_client.get_board(str(board_id))
                if not board_info:
                    return None
                
                # Ищем колонку "Готово"
                done_column = None
                for column in board_info.get('columns', []):
                    if column.get('title', '').lower() == 'готово':
                        done_column = column
                        break
                
                if not done_column:
                    return None

                # Перед "Готово" только проверяем готовность дат чек-листа.
                # Важное правило: пункты поджимаются в момент пользовательского клика,
                # поэтому здесь не делаем массовый PATCH старых пунктов.
                waits_sec = [2, 5, 10]
                checklist_dates_ready = not self._has_pending_top_level_due_clamp(card)
                if not checklist_dates_ready:
                    if defer_attempt < len(waits_sec):
                        wait_sec = waits_sec[defer_attempt]
                        logger.info(
                            "⏳ DoneMoveWaitRetryDeferred: card_id={}, wait_sec={}, defer_attempt={}, reason=top_level_due_gt_today",
                            card_id,
                            wait_sec,
                            defer_attempt + 1,
                        )
                        return {
                            "status": "deferred",
                            "reason": "done_move_wait_retry",
                            "action": "done_move_wait_retry_deferred",
                            "card_id": str(card_id),
                            "wait_sec": wait_sec,
                            "retry_step": defer_attempt + 1,
                        }
                if not checklist_dates_ready:
                    blockers = self._collect_pending_top_level_due_clamp_items(card)
                    logger.warning(
                        "⚠️ Пропускаем перемещение карточки {} в 'Готово': не все due_date пунктов чек-листа поджаты. blockers={}",
                        card_id,
                        blockers,
                    )
                    publish_alert(
                        level="error",
                        title="Done move blocked by checklist due_date",
                        message=(
                            f"Карточка {card_id} не переведена в 'Готово' после ожиданий 2/5/10 сек: "
                            f"есть top-level пункты с due_date > today."
                        ),
                        service="npd-checklist-engine",
                        context={
                            "card_id": str(card_id),
                            "waits_sec": waits_sec,
                            "blockers": blockers,
                        },
                    )
                    return {
                        "action": "done_move_blocked_after_retries",
                        "card_id": str(card_id),
                        "blockers": blockers,
                    }
                
                # Перемещаем карточку
                current_column = card.get('column_id')
                if str(current_column) != str(done_column.get('id')):
                    update_data = {
                        "column_id": int(done_column.get('id')),
                        "notify": False
                    }
                    success = await self.kaiten_client.update_card(card_id, update_data)
                    if success:
                        logger.info(f"✅ Все чек-листы выполнены ({goals_done}/{goals_total}). Карточка {card_id} перемещена в 'Готово'")
                        await self._sync_card_dates_after_done_move(card_id)
                        await self._move_planned_successors_to_work(card_id)
                        return {"action": "card_moved_to_done", "card_id": str(card_id)}
                else:
                    # Successors уже переводились при первом move в «Готово».
                    # Повторные defer/goals_done не должны снова дергать Kaiten и Kafka.
                    await self._sync_card_dates_after_done_move(card_id)
                    return {"action": "card_already_done_synced", "card_id": str(card_id)}
            return None
                    
        except Exception as e:
            logger.error(f"❌ Ошибка автоперемещения в 'Готово': {e}")
            return None

    async def _dispatch_successor_to_work_domain(
        self,
        *,
        card_id: str,
        board_id: str,
        old_column_id: str,
        new_column_id: str,
    ) -> bool:
        """Сразу прогоняет доменный пайплайн successor (сроки + ответственные), без ожидания Kafka."""
        payload = build_programmatic_card_column_change_payload(
            card_id=str(card_id),
            board_id=str(board_id),
            old_column_id=str(old_column_id),
            new_column_id=str(new_column_id),
        )
        command = {
            "event": "card:update",
            "payload": payload,
            "command_id": str(uuid.uuid4()),
        }
        try:
            from microservices.npd_domain_engine.router import DomainPipelineRouter

            router = DomainPipelineRouter(self.kaiten_client)
            result = await router.process(command)
            status = str((result or {}).get("status") or "").strip().lower()
            if status == "processed":
                logger.info(
                    "Process|SuccessorMovedToWorkDomainInline|card_id={}|columns={}→{}",
                    card_id,
                    old_column_id,
                    new_column_id,
                )
                return True
            logger.warning(
                "Process|SuccessorMovedToWorkDomainInlineIncomplete|card_id={}|status={}|reason={}",
                card_id,
                status or "none",
                (result or {}).get("reason") or "unknown",
            )
        except Exception as exc:
            logger.error(
                "❌ Inline domain pipeline для successor {} ({}→{}): {}",
                card_id,
                old_column_id,
                new_column_id,
                exc,
            )
        return bool(
            publish_programmatic_card_column_change_domain_command(
                card_id=str(card_id),
                board_id=str(board_id),
                old_column_id=str(old_column_id),
                new_column_id=str(new_column_id),
            )
        )

    async def _move_planned_successors_to_work(self, card_id: str) -> None:
        """Перемещает последующие карточки из очереди в `В работе` после перехода в `Готово`."""
        try:
            card = await self.kaiten_client.get_card(str(card_id))
            if not card:
                return
            board_id = str(card.get("board_id") or "").strip()
            if not board_id:
                return
            board = await self.kaiten_client.get_board(board_id)
            if not board:
                return
            work_column_id = self._resolve_work_column_id(board.get("columns", []) or [])
            if not work_column_id:
                logger.warning(
                    "⚠️ move_successors_to_work skip: не найдена колонка 'В работе' для карточки {}",
                    card_id,
                )
                return
            successors = card.get("plannedSuccessors", []) or []
            if not successors:
                return
            moved = 0
            skipped = 0
            for successor in successors:
                successor_id = str((successor or {}).get("id") or "").strip()
                if not successor_id:
                    skipped += 1
                    continue
                successor_card = await self.kaiten_client.get_card(successor_id)
                if not successor_card:
                    skipped += 1
                    continue
                successor_column_id = str(successor_card.get("column_id") or "").strip()
                successor_board_id = str(successor_card.get("board_id") or "").strip()
                if not successor_column_id or not successor_board_id:
                    skipped += 1
                    continue
                successor_board = board if successor_board_id == board_id else await self.kaiten_client.get_board(successor_board_id)
                if not successor_board:
                    skipped += 1
                    continue
                successor_column_title = self._resolve_column_title_by_id(
                    successor_board.get("columns", []) or [],
                    successor_column_id,
                )
                phase = detect_phase_from_column_title(successor_column_title)
                if phase != "queue":
                    skipped += 1
                    continue
                target_work_column_id = work_column_id
                if successor_board_id != board_id:
                    target_work_column_id = self._resolve_work_column_id(successor_board.get("columns", []) or [])
                    if not target_work_column_id:
                        skipped += 1
                        continue
                if str(successor_column_id) == str(target_work_column_id):
                    skipped += 1
                    continue
                moved_ok = await self.kaiten_client.update_card(
                    successor_id,
                    {"column_id": int(target_work_column_id), "notify": False},
                )
                if moved_ok:
                    moved += 1
                    try:
                        dispatched = await self._dispatch_successor_to_work_domain(
                            card_id=str(successor_id),
                            board_id=str(successor_board_id),
                            old_column_id=str(successor_column_id),
                            new_column_id=str(target_work_column_id),
                        )
                        if dispatched:
                            logger.info(
                                "Process|SuccessorMovedToWorkDomainQueued|trigger_card_id={}|successor_id={}|columns={}→{}",
                                card_id,
                                successor_id,
                                successor_column_id,
                                target_work_column_id,
                            )
                    except Exception as pub_exc:
                        logger.error(
                            "❌ Ошибка публикации домена после move successor {} в 'В работе': {}",
                            successor_id,
                            pub_exc,
                        )
                else:
                    skipped += 1
            logger.info(
                "Process|DoneSuccessorsMove|trigger_card_id={}|moved={}|skipped={}|successors_total={}",
                card_id,
                moved,
                skipped,
                len(successors),
            )
        except Exception as exc:
            logger.error("❌ Ошибка автоперемещения последующих карточек для {}: {}", card_id, exc)

    @staticmethod
    def _resolve_work_column_id(columns: List[Dict[str, Any]]) -> str:
        """Возвращает id колонки `В работе` по названию."""
        for column in columns:
            column_id = str(column.get("id") or "").strip()
            title = str(column.get("title") or "").strip().lower()
            if not column_id or not title:
                continue
            if ("работе" in title) or ("work" in title) or ("working" in title):
                return column_id
        return ""

    @staticmethod
    def _resolve_column_title_by_id(columns: List[Dict[str, Any]], column_id: str) -> str:
        """Возвращает заголовок колонки по ее идентификатору."""
        lookup_id = str(column_id or "").strip()
        if not lookup_id:
            return ""
        for column in columns:
            current_id = str(column.get("id") or "").strip()
            if current_id == lookup_id:
                return str(column.get("title") or "")
        return ""

    def _has_pending_top_level_due_clamp(self, card: Dict[str, Any]) -> bool:
        """Проверяет, остались ли завершенные top-level пункты с due_date > today."""
        today = datetime.now(timezone.utc).date()
        for checklist in card.get("checklists", []):
            for item in checklist.get("items", []):
                if self._is_child_item(item):
                    continue
                if not bool(item.get("checked") or item.get("completed")):
                    continue
                due = self._parse_to_date(item.get("due_date"))
                if due is not None and due > today:
                    return True
        return False

    def _collect_pending_top_level_due_clamp_items(self, card: Dict[str, Any]) -> List[Dict[str, Any]]:
        """Возвращает top-level пункты с due_date > today для диагностики."""
        today = datetime.now(timezone.utc).date()
        blockers: List[Dict[str, Any]] = []
        for checklist in card.get("checklists", []):
            checklist_id = str(checklist.get("id") or "")
            for item in checklist.get("items", []):
                if self._is_child_item(item):
                    continue
                if not bool(item.get("checked") or item.get("completed")):
                    continue
                due = self._parse_to_date(item.get("due_date"))
                if due is None or due <= today:
                    continue
                blockers.append(
                    {
                        "checklist_id": checklist_id,
                        "item_id": str(item.get("id") or ""),
                        "text": self._item_text(item)[:160],
                        "due_date": due.isoformat(),
                    }
                )
        return blockers

    @staticmethod
    def _item_text(item: Dict[str, Any]) -> str:
        """Возвращает человекочитаемый текст пункта чек-листа."""
        return str(item.get("text") or item.get("title") or "").strip()

    async def _sync_card_dates_after_done_move(self, card_id: str) -> bool:
        """Синхронизирует due_date/planned_end карточки после перехода в `Готово`."""
        card = await self.kaiten_client.get_card(card_id)
        if not card:
            return False
        phase = await resolve_card_phase(
            card,
            get_board=self.kaiten_client.get_board,
        )
        if phase != PHASE_DONE or not can_write_field(SERVICE_CHECKLIST, phase, FIELD_DUE_DATE):
            logger.debug(
                "⏭️ sync_card_dates_after_done_move skip: card_id={} phase={} ownership_guard",
                card_id,
                phase or "unknown",
            )
            return False
        max_due = self._max_top_level_due_date(card)
        if max_due is None:
            return False
        payload = self._build_done_move_dates_payload(card, max_due)
        result = await self.kaiten_client.update_card(str(card_id), payload)
        return bool(result)

    def _max_top_level_due_date(self, card: Dict[str, Any]) -> Optional[date]:
        """Возвращает максимальную due_date верхнеуровневых пунктов чек-листа."""
        max_due: Optional[date] = None
        for checklist in card.get("checklists", []):
            for item in checklist.get("items", []):
                if self._is_child_item(item):
                    continue
                due = self._parse_to_date(item.get("due_date"))
                if due is None:
                    continue
                if max_due is None or due > max_due:
                    max_due = due
        return max_due

    def _build_done_move_dates_payload(self, card: Dict[str, Any], due: date) -> Dict[str, Any]:
        """Формирует payload синхронизации due_date/planned_end перед 'Готово'."""
        payload: Dict[str, Any] = {"due_date": due.isoformat(), "notify": False}
        old_planned_end = str(card.get("planned_end") or "").strip()
        if old_planned_end:
            old_dt = self._parse_to_datetime(old_planned_end)
            if old_dt is not None:
                payload["planned_end"] = datetime.combine(
                    due,
                    old_dt.timetz(),
                ).isoformat().replace("+00:00", "Z")
                return payload
        payload["planned_end"] = datetime.combine(
            due,
            time(18, 0),
            tzinfo=timezone.utc,
        ).isoformat().replace("+00:00", "Z")
        return payload

    @staticmethod
    def _parse_to_date(value: Any) -> Optional[date]:
        """Преобразует входное значение в дату."""
        if value is None:
            return None
        if isinstance(value, date) and not isinstance(value, datetime):
            return value
        if isinstance(value, datetime):
            return value.date()
        raw = str(value).strip()
        if not raw:
            return None
        token = raw[:10]
        try:
            return date.fromisoformat(token)
        except ValueError:
            return None

    @staticmethod
    def _parse_to_datetime(value: Any) -> Optional[datetime]:
        """Преобразует значение в datetime."""
        if value is None:
            return None
        if isinstance(value, datetime):
            return value
        raw = str(value).strip()
        if not raw:
            return None
        if raw.endswith("Z"):
            raw = raw[:-1] + "+00:00"
        try:
            return datetime.fromisoformat(raw)
        except ValueError:
            return None