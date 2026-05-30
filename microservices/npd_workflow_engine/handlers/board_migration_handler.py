from typing import Dict, Any, Optional, List
from loguru import logger
import asyncio
import re
from datetime import datetime as dt_module

from microservices.npd_workflow_engine.handlers.base_handler import BaseHandler
from microservices.npd_workflow_engine.internal_domain_command import (
    publish_programmatic_card_column_change_domain_command,
)
from core.config import settings
from connection.redis.runtime import RedisRuntime
from connection.redis.trigger_hold import TriggerHoldStore


class BoardMigrationHandler(BaseHandler):
    """Обработчик для миграции всех карточек с временной доски на основную (оптимизированный)"""
    
    async def handle(self, payload: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """Возвращает заглушку для событийного интерфейса обработчика."""
        return None  # Этот хендлер вызывается вручную
    
    async def migrate_board_cards(
        self,
        source_board_id: str,
        parent_card_id: Optional[str] = None,
        parent_card_title: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Оптимизированная миграция - батчами и с меньшими задержками"""
        redis_runtime = RedisRuntime(required=settings.redis_required)
        holds = TriggerHoldStore(redis_runtime)
        held_ids: List[str] = []
        try:
            logger.info(f"🚀 НАЧИНАЕМ БЫСТРУЮ МИГРАЦИЮ с доски {source_board_id}")

            parent_card_url = None
            if parent_card_id and parent_card_title:
                parent_card_info = await self.kaiten_client.get_card(parent_card_id)
                if not parent_card_info:
                    return {"success": False, "error": "Parent card not found"}
                parent_board_id = parent_card_info.get("board_id")
                parent_board_info = await self.kaiten_client.get_board(str(parent_board_id))
                parent_space_id = parent_board_info.get("space_id") if parent_board_info else settings.target_space_id
                parent_card_url = f"{settings.kaiten_web_base_url}/space/{parent_space_id}/boards/card/{parent_card_id}"
            
            # Получаем все карточки с исходной доски
            source_cards = await self.kaiten_client.get_board_cards(source_board_id)
            if not source_cards:
                return {"success": False, "error": "No cards to migrate"}

            held_ids = [str(c.get("id")) for c in source_cards if c.get("id")]
            if parent_card_id:
                held_ids.append(str(parent_card_id))
            holds.hold_cards(held_ids)
            
            logger.info(f"📋 Найдено {len(source_cards)} карточек для миграции")

            main_board_columns = await self._get_board_columns(settings.main_board_id)
            if not main_board_columns:
                return {"success": False, "error": "Failed to get board columns"}

            queue_column_id = self._resolve_main_board_column_by_keyword(
                main_board_columns, ("очередь", "queue")
            )
            if not queue_column_id:
                queue_column_id = self._resolve_main_board_column_by_keyword(
                    main_board_columns, ("бэклог", "backlog")
                )
            work_column_id = self._resolve_main_board_column_by_keyword(
                main_board_columns, ("работе", "work", "working")
            )

            if not queue_column_id:
                return {"success": False, "error": "Queue column not found on main board"}

            logger.info(
                "🗺️ Миграция в MAIN_BOARD: все карточки → очередь (column_id={}); затем «1.1 …» → «В работе» (work_column_id={})",
                queue_column_id,
                work_column_id or "none",
            )

            # Последовательная миграция: параллельный gather давал пачку 429 на Kaiten API.
            total_migrated = 0
            failed_cards = []
            migrated_infos: List[Dict[str, str]] = []
            batch_size = max(1, int(settings.migration_batch_size or 1))

            for card_num, source_card in enumerate(source_cards, 1):
                if card_num > 1 and (card_num - 1) % batch_size == 0:
                    logger.info(
                        "⏸️ Пауза между батчами миграции (обработано {} из {})",
                        card_num - 1,
                        len(source_cards),
                    )
                    await asyncio.sleep(2)

                batch_num = ((card_num - 1) // batch_size) + 1
                batches_total = ((len(source_cards) - 1) // batch_size) + 1
                logger.info(
                    "📦 Миграция карточки {}/{} (батч {}/{})",
                    card_num,
                    len(source_cards),
                    batch_num,
                    batches_total,
                )

                try:
                    result = await self._migrate_single_card(
                        source_card=source_card,
                        target_queue_column_id=str(queue_column_id),
                        parent_card_id=parent_card_id,
                        parent_card_title=parent_card_title,
                        parent_card_url=parent_card_url,
                    )
                except Exception as exc:
                    failed_cards.append(f"Error: {exc}")
                    continue

                if isinstance(result, dict) and result.get("success"):
                    total_migrated += 1
                    cid = result.get("card_id")
                    if cid:
                        migrated_infos.append(
                            {
                                "card_id": str(cid),
                                "card_title": str(result.get("card_title") or ""),
                            }
                        )
                elif isinstance(result, dict):
                    failed_cards.append(result.get("card_title", "Unknown"))

            promoted_card_id: Optional[str] = None
            if migrated_infos and work_column_id:
                promoted_card_id = await self._promote_first_phase_card_after_migration(
                    migrated_infos,
                    str(work_column_id),
                )

            # Проверяем финальный результат
            result = {
                "success": total_migrated > 0,
                "migrated": total_migrated,
                "total": len(source_cards),
                "failed_count": len(failed_cards),
                "failed_cards": failed_cards[:10],  # Только первые 10 для логов
                "source_board_id": source_board_id,
                "parent_card_id": parent_card_id,
                "promoted_card_id": promoted_card_id,
                "queue_column_id": str(queue_column_id),
                "work_column_id": str(work_column_id) if work_column_id else None,
            }
            
            logger.info(f"🎉 МИГРАЦИЯ ЗАВЕРШЕНА: {total_migrated}/{len(source_cards)} карточек")
            
            if failed_cards:
                logger.warning(f"⚠️ Не удалось мигрировать: {len(failed_cards)} карточек")
                for failed in failed_cards[:5]:
                    logger.warning(f"   ❌ {failed}")
            
            return result
            
        except Exception as e:
            logger.error(f"❌ Критическая ошибка миграции: {e}")
            return {"success": False, "error": str(e)}
        finally:
            if held_ids:
                holds.release_cards(held_ids)
    
    @staticmethod
    def _planned_end_to_due_date_str(planned_end: Any) -> Optional[str]:
        """Дата карточки из planned_end (как в ответе Kaiten)."""
        if not planned_end:
            return None
        if isinstance(planned_end, str):
            return planned_end.split("T")[0]
        return dt_module.fromtimestamp(planned_end).date().isoformat()

    async def _migrate_single_card(
        self,
        source_card: Dict,
        target_queue_column_id: str,
        parent_card_id: Optional[str] = None,
        parent_card_title: Optional[str] = None,
        parent_card_url: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Переносит карточку на основную доску в колонку «Очередь».

        Перевод этапа «1.1 …» в «В работе» выполняется отдельным шагом после всех переносов.
        """
        try:
            card_id = str(source_card.get("id"))
            card_title = source_card.get("title", "Unknown")

            target_column_id = str(target_queue_column_id).strip()
            if not target_column_id:
                return {"success": False, "card_title": card_title, "error": "No target queue column"}

            due_date_str = self._planned_end_to_due_date_str(source_card.get("planned_end"))
            full_card: Optional[Dict[str, Any]] = None
            if due_date_str is None or bool(parent_card_title and parent_card_url):
                full_card = await self.kaiten_client.get_card(card_id)
                if due_date_str is None and full_card:
                    due_date_str = self._planned_end_to_due_date_str(full_card.get("planned_end"))

            update_data = {
                "board_id": int(settings.main_board_id),
                "column_id": int(target_column_id),
                "notify": False,
            }
            if due_date_str:
                update_data["due_date"] = due_date_str

            move_success = await self.kaiten_client.update_card(card_id, update_data)

            if not move_success:
                return {"success": False, "card_title": card_title, "error": "Move failed"}

            if parent_card_title and parent_card_url:
                await self._add_parent_link(card_id, full_card, parent_card_title, parent_card_url)

            parent_success = None
            if parent_card_id:
                await asyncio.sleep(0.5)
                parent_success = await self.kaiten_client.add_parent_to_card(
                    child_card_id=card_id,
                    parent_card_id=parent_card_id,
                )
                if parent_success:
                    logger.info(
                        "🔗 Назначена родительская связь: child_card_id={}, parent_card_id={}, child_title='{}'",
                        card_id,
                        parent_card_id,
                        card_title,
                    )
                else:
                    logger.warning(
                        "⚠️ Не удалось назначить родительскую связь: child_card_id={}, parent_card_id={}, child_title='{}'",
                        card_id,
                        parent_card_id,
                        card_title,
                    )

            return {
                "success": True,
                "card_id": card_id,
                "card_title": card_title,
                "parent_set": parent_success,
                "responsibles_assigned": False,
            }

        except Exception as e:
            return {"success": False, "card_title": source_card.get("title", "Unknown"), "error": str(e)}

    @staticmethod
    def _resolve_main_board_column_by_keyword(columns: List[Dict], keywords: tuple) -> Optional[str]:
        """Находит id колонки по подстроке в названии (нижний регистр)."""
        for column in columns:
            title = str(column.get("title", "")).lower()
            if any(kw in title for kw in keywords):
                cid = str(column.get("id") or "").strip()
                return cid or None
        return None

    async def _promote_first_phase_card_after_migration(
        self,
        migrated_infos: List[Dict[str, str]],
        work_column_id: str,
    ) -> Optional[str]:
        """После миграции переводит карточку «1.1 …» из очереди в колонку «В работе»."""
        pattern = re.compile(r"^\s*1\.1(?:\s|[\.\)\]])")
        candidates = [row for row in migrated_infos if pattern.match(row.get("card_title") or "")]
        if not candidates:
            logger.warning(
                "⚠️ После миграции не найдена карточка с заголовком «1.1 …» — перенос в «В работе» пропущен",
            )
            return None

        best_id: Optional[str] = None
        best_order: Optional[int] = None
        for row in candidates:
            cid = str(row.get("card_id") or "").strip()
            if not cid:
                continue
            card = await self.kaiten_client.get_card(cid)
            sort_order = int((card or {}).get("sort_order") or 0)
            if best_order is None or sort_order < best_order:
                best_order = sort_order
                best_id = cid

        if not best_id:
            return None

        card_before = await self.kaiten_client.get_card(best_id)
        old_column_id = str((card_before or {}).get("column_id") or "").strip()
        board_id = str((card_before or {}).get("board_id") or "").strip()

        ok = await self.kaiten_client.update_card(
            best_id,
            {"column_id": int(work_column_id), "notify": False},
        )
        if ok:
            logger.info(
                "✅ Карточка этапа 1.1 переведена в «В работе» после миграции: card_id={}",
                best_id,
            )
            if board_id and old_column_id:
                publish_programmatic_card_column_change_domain_command(
                    card_id=best_id,
                    board_id=board_id,
                    old_column_id=old_column_id,
                    new_column_id=str(work_column_id),
                )
            else:
                logger.warning(
                    "⚠️ InternalDomainCardColumnChange skipped (missing board/column snapshot): card_id={}",
                    best_id,
                )
            return best_id

        logger.warning("⚠️ Не удалось перевести карточку 1.1 в «В работе»: card_id={}", best_id)
        return None

    async def _add_parent_link(
        self,
        card_id: str,
        card_info: Optional[Dict[str, Any]],
        parent_card_title: str,
        parent_card_url: str,
    ) -> None:
        """Добавляет ссылку на родительскую карточку в описание."""
        try:
            if not card_info:
                return

            current_description = card_info.get("description", "") or ""
            if "---" in current_description:
                parts = current_description.split("---")
                clean_description = "---".join(parts[:-1]).strip() if len(parts) > 1 else current_description
            else:
                clean_description = current_description

            parent_link = f"\n\n---\n\n**📎 Проект:** [{parent_card_title}]({parent_card_url})"
            update_data = {
                "description": (clean_description + parent_link).strip(),
                "notify": False,
            }
            await self.kaiten_client.update_card(card_id, update_data)
            logger.info(
                "🔗 Добавлена ссылка на проект в описание: card_id={}, parent_title='{}'",
                card_id,
                parent_card_title,
            )
        except Exception as exc:
            logger.error(f"❌ Ошибка добавления ссылки для карточки {card_id}: {exc}")
    
    async def _get_board_columns(self, board_id: str) -> List[Dict[str, Any]]:
        """Получает колонки доски с кешированием"""
        try:
            board_info = await self.kaiten_client.get_board(board_id)
            return board_info.get('columns', []) if board_info else []
        except Exception as e:
            logger.error(f"❌ Ошибка получения колонок доски {board_id}: {e}")
            return []
    
    def _create_column_mapping(self, source_columns: List[Dict], main_columns: List[Dict]) -> Dict[str, str]:
        """Создает карту соответствия колонок"""
        column_mapping = {}
        
        try:
            for source_col in source_columns:
                source_col_id = str(source_col.get('id'))
                source_col_name = source_col.get('title', '').lower()
                
                # Быстрый поиск по ключевым словам
                if 'очередь' in source_col_name:
                    target_keyword = 'очередь'
                elif any(x in source_col_name for x in ['работе', 'work']):
                    target_keyword = 'работе'
                elif any(x in source_col_name for x in ['готово', 'done']):
                    target_keyword = 'готово'
                else:
                    continue
                
                # Ищем соответствующую колонку
                for main_col in main_columns:
                    main_col_name = main_col.get('title', '').lower()
                    if target_keyword in main_col_name:
                        column_mapping[source_col_id] = str(main_col.get('id'))
                        break
            
            return column_mapping
            
        except Exception as e:
            logger.error(f"❌ Ошибка создания карты колонок: {e}")
            return {}
    
    async def delete_empty_board(self, board_id: str) -> bool:
        """Удаляет пустую доску из любого пространства"""
        try:
            logger.info(f"🗑️ Удаляем доску {board_id}...")
            
            # Ждем немного, чтобы убедиться что все операции завершились
            await asyncio.sleep(10)
            
            # ВАЖНО: Проверяем что на доске нет карточек перед удалением
            remaining_cards = await self.kaiten_client.get_board_cards(board_id)
            
            if remaining_cards and len(remaining_cards) > 0:
                # Доверяем API Kaiten - если карточки есть, значит они не перенесены
                logger.error(f"🚫 НЕ УДАЛЯЕМ ДОСКУ {board_id}: на доске осталось {len(remaining_cards)} карточек!")
                # Показываем первые 5 карточек для отладки
                for i, card in enumerate(remaining_cards[:5]):
                    card_title = card.get('title', 'Unknown')
                    logger.error(f"   ❌ Карточка #{i+1}: '{card_title}'")
                return False
            else:
                logger.info(f"✅ На доске {board_id} нет карточек, можно удалять")
            
            # ПРОСТО УДАЛЯЕМ ДОСКУ КАК В kaiten_client.py
            delete_success = await self.kaiten_client.delete_board(board_id, settings.target_space_id)
            
            if delete_success:
                logger.info(f"✅ Доска {board_id} удалена")
                return True
            else:
                logger.error(f"❌ Не удалось удалить доску {board_id}")
                
                # Проверяем может уже удалена
                await asyncio.sleep(3)
                try:
                    board_check = await self.kaiten_client.get_board(board_id)
                    if not board_check:
                        logger.info(f"ℹ️ Доска {board_id} все-таки удалена")
                        return True
                except Exception:
                    logger.info(f"ℹ️ Доска {board_id} недоступна")
                    return True
                    
                return False
                
        except Exception as e:
            logger.error(f"❌ Ошибка при удалении доски: {e}")
            return False