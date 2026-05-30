import re
from typing import Any, Dict, List, Optional

from loguru import logger

from microservices.npd_domain_engine.checklist_engine.launch_wave import (
    LaunchWave,
    item_launch_wave,
)


class ChecklistHierarchyService:
    """Сервис построения иерархии пунктов чек-листа и назначения ответственных."""

    def __init__(self, manager):
        """Инициализирует экземпляр класса."""
        self.manager = manager

    @staticmethod
    def _extract_child_number_prefix(item_text: str) -> str:
        """Возвращает префикс номера подпункта в формате `X.Y`."""
        raw = str(item_text or "").replace("\\[", "[").replace("\\]", "]").strip()
        match = re.match(r"^(\d+\.\d+)", raw)
        return str(match.group(1)) if match else ""

    async def create_checklist_hierarchy(
        self,
        card_id: str,
        all_responsibles: Dict[str, List[str]],
        metadata_by_item_id: Optional[Dict[str, Dict[str, Any]]] = None,
        launch_wave: Optional[LaunchWave] = None,
    ) -> bool:
        """Создает иерархию чек-листа для карточки проекта (опционально только для одной волны)."""
        try:
            card_full = await self.manager.kaiten_client.get_card(card_id)
            if not card_full:
                return False

            checklists = card_full.get("checklists", [])
            if not checklists:
                return False

            processed_count = 0
            for checklist in checklists:
                checklist_id = checklist.get("id")
                items = checklist.get("items", [])
                top_level_items = [item for item in items if not self.manager._is_child_item(item)]

                for item in top_level_items:
                    if launch_wave is not None:
                        item_wave = item_launch_wave(
                            item,
                            metadata_by_item_id,
                            is_child_item=self.manager._is_child_item,
                        )
                        if item_wave != launch_wave:
                            continue

                    item_id = str(item.get("id") or "").strip()
                    item_meta = (metadata_by_item_id or {}).get(item_id) or {}
                    if item_meta.get("hierarchy_collapsed"):
                        continue
                    if bool(item.get("checked") or item.get("completed")):
                        continue

                    item_text = item.get("text", "") or item.get("title", "")
                    clean_text = self.manager._sanitize_item_text_for_project(item_text)
                    if clean_text and clean_text != item_text:
                        await self.manager._update_item_text(card_id, checklist_id, item.get("id"), clean_text)
                        item_text = clean_text

                    raw_responsible_type = self.manager._resolve_item_responsible_type(
                        item,
                        fallback_text=item_text,
                        metadata_by_item_id=metadata_by_item_id,
                    )
                    if not (item_text and raw_responsible_type):
                        continue

                    user_ids = self.manager._resolve_responsible_user_ids(raw_responsible_type, all_responsibles)
                    if len(user_ids) > 1:
                        success = await self.create_subitems_for_responsibles(
                            card_id,
                            checklist_id,
                            item,
                            user_ids,
                        )
                        if success:
                            processed_count += 1
                    elif len(user_ids) == 1:
                        success = await self.manager._assign_responsible_to_item(
                            card_id,
                            checklist_id,
                            item.get("id"),
                            user_ids[0],
                        )
                        if success:
                            processed_count += 1

            return processed_count > 0
        except Exception as exc:
            logger.error(f"❌ Ошибка создания иерархии: {exc}")
            return False

    async def create_subitems_for_responsibles(
        self,
        card_id: str,
        checklist_id: str,
        original_item: Dict[str, Any],
        user_ids: List[str],
    ) -> bool:
        """Создает подпункты для выбранных ответственных."""
        try:
            original_item_id = original_item.get("id")
            original_text = original_item.get("text", "") or original_item.get("title", "")
            original_due_date = original_item.get("due_date")
            checklist_items = await self.manager._get_checklist_items(card_id, checklist_id)

            original_position = -1
            for index, item in enumerate(checklist_items):
                if str(item.get("id")) == str(original_item_id):
                    original_position = index
                    break
            if original_position == -1:
                return False

            base_number = self.manager._extract_item_number(original_text)
            existing_subitems: set[tuple[str, str]] = set()
            for item in checklist_items:
                if not self.manager._is_child_item(item):
                    continue
                number_prefix = self._extract_child_number_prefix(item.get("text") or item.get("title") or "")
                if not number_prefix:
                    continue
                responsible_id = str(item.get("responsible_id") or "").strip()
                if not responsible_id:
                    continue
                existing_subitems.add((number_prefix, responsible_id))

            tasks = []
            skipped_existing = 0
            for index, user_id in enumerate(user_ids):
                subitem_number = f"{base_number}.{index + 1}"
                subitem_key = (subitem_number, str(user_id))
                if subitem_key in existing_subitems:
                    skipped_existing += 1
                    continue
                tasks.append(
                    (subitem_number, user_id, original_due_date)
                )
            created_count = 0
            for _subitem_number, user_id, due_date in tasks:
                try:
                    result = await self.create_subitem(
                        card_id,
                        checklist_id,
                        original_text,
                        _subitem_number,
                        user_id,
                        due_date,
                    )
                    if result:
                        created_count += 1
                except Exception:
                    continue
            await self._sync_subitems_metadata(
                card_id=card_id,
                checklist_id=checklist_id,
                original_item=original_item,
                expected_subitems=[(f"{base_number}.{idx + 1}", str(uid)) for idx, uid in enumerate(user_ids)],
            )
            # Считаем операцию успешной, если подпункты созданы или уже существовали.
            return (created_count + skipped_existing) > 0
        except Exception as exc:
            logger.error(f"❌ Ошибка создания подпунктов: {exc}")
            return False

    async def _sync_subitems_metadata(
        self,
        card_id: str,
        checklist_id: str,
        original_item: Dict[str, Any],
        expected_subitems: List[tuple[str, str]],
    ) -> None:
        """Копирует metadata `days/launch_type` с основного пункта на подпункты."""
        if not expected_subitems:
            return
        original_item_id = str(original_item.get("id") or "").strip()
        if not original_item_id:
            return
        if not hasattr(self.manager, "_load_metadata_from_storage") or not hasattr(self.manager, "_save_metadata_to_storage"):
            return

        metadata_by_item_id = await self.manager._load_metadata_from_storage(card_id)
        if not metadata_by_item_id:
            return
        source_meta = metadata_by_item_id.get(original_item_id)
        if not isinstance(source_meta, dict):
            return
        source_days = source_meta.get("days")
        source_launch = source_meta.get("launch_type")
        if source_days is None and not source_launch:
            return

        checklist_items = await self.manager._get_checklist_items(card_id, checklist_id)
        expected = set(expected_subitems)
        changed = False

        for item in checklist_items:
            item_id = str(item.get("id") or "").strip()
            if not item_id:
                continue
            child_number = self._extract_child_number_prefix(item.get("text") or item.get("title") or "")
            responsible_id = str(item.get("responsible_id") or "").strip()
            if (child_number, responsible_id) not in expected:
                continue

            current = metadata_by_item_id.get(item_id) or {}
            new_meta = dict(current)
            if new_meta.get("days") is None and source_days is not None:
                new_meta["days"] = source_days
            if (not new_meta.get("launch_type")) and source_launch:
                new_meta["launch_type"] = source_launch
            if "responsible" not in new_meta:
                new_meta["responsible"] = str(current.get("responsible") or "").strip()

            if new_meta != current:
                metadata_by_item_id[item_id] = new_meta
                changed = True

        if changed:
            await self.manager._save_metadata_to_storage(card_id, metadata_by_item_id)

    async def create_subitem(
        self,
        card_id: str,
        checklist_id: str,
        original_text: str,
        subitem_number: str,
        user_id: str,
        due_date: Optional[str] = None,
    ) -> bool:
        """Создает подпункт."""
        try:
            subitem_text = self.manager._create_subitem_text(original_text, subitem_number)
            create_data = {
                "text": subitem_text,
                "responsible_id": int(user_id),
                "notify": False,
            }
            if due_date:
                create_data["due_date"] = due_date
                
            endpoint = f"/cards/{card_id}/checklists/{checklist_id}/items"
            result = await self.manager.kaiten_client._make_request("POST", endpoint, create_data)
            return result is not None
        except Exception as exc:
            logger.error(f"❌ Ошибка создания подпункта: {exc}")
            return False

