import re
from typing import Any, Dict, List, Optional

from loguru import logger

from microservices.npd_domain_engine.checklist_engine.checklist_manager import ChecklistManager
from microservices.npd_domain_engine.checklist_engine.checklist_metadata import extract_trailing_json_obj
from microservices.npd_domain_engine.checklist_engine.checklist_metadata_store import ChecklistMetadataStore
from microservices.npd_domain_engine.checklist_engine.launch_wave import (
    LaunchWave,
    explain_assignment_wave_idle,
    resolve_assignment_wave,
)


class ResponsibleAssignmentService:
    """Назначает ответственных в дочерней карточке по родительской (по волнам типа запуска)."""

    def __init__(self, kaiten_client, metadata_store: Optional[ChecklistMetadataStore] = None):
        """Инициализирует экземпляр класса."""
        self.kaiten_client = kaiten_client
        self.metadata_store = metadata_store or ChecklistMetadataStore()

    @staticmethod
    def _extract_main_number(item_text: str) -> str:
        """Извлекает основной номер пункта (например, `1` из `1.2 ...`)."""
        text = str(item_text or "").replace("\\[", "[").replace("\\]", "]").strip()
        match = re.match(r"^(\d+)", text)
        return str(match.group(1)) if match else ""

    @staticmethod
    def _is_child_item_text(item_text: str) -> bool:
        """Определяет, что текст соответствует подпункту вида `X.Y`."""
        text = str(item_text or "").replace("\\[", "[").replace("\\]", "]").strip()
        return bool(re.match(r"^\d+\.\d+", text))

    def _unchecked_top_level_without_children(self, card_full: Dict[str, Any]) -> bool:
        """True, если есть unchecked top-level без подпунктов и без responsible_id."""
        for checklist in card_full.get("checklists", []):
            for item in checklist.get("items", []):
                if self._is_child_item_text(str(item.get("text") or item.get("title") or "")):
                    continue
                if item.get("checked") or item.get("completed"):
                    continue
                if item.get("responsible_id"):
                    continue
                item_number = self._extract_main_number(str(item.get("text") or item.get("title") or ""))
                if not item_number:
                    continue
                has_children = any(
                    self._is_child_item_text(str(ch.get("text") or ch.get("title") or ""))
                    and self._extract_main_number(str(ch.get("text") or ch.get("title") or "")) == item_number
                    for cl in card_full.get("checklists", [])
                    for ch in cl.get("items", [])
                )
                if not has_children:
                    return True
        return False

    @staticmethod
    def _parent_card_id_from_card(card_full: Dict[str, Any]) -> Optional[str]:
        """Первый родитель из `parents_ids`, если есть."""
        parents = card_full.get("parents_ids") or []
        if not parents:
            return None
        return str(parents[0]).strip() or None

    def _wave_callbacks(self, checklist_manager: ChecklistManager) -> Dict[str, Any]:
        """Колбэки для `launch_wave` на базе ChecklistManager."""
        return {
            "is_child_item": checklist_manager._is_child_item,
            "has_same_base_number": checklist_manager._has_same_base_number,
            "extract_main_number": checklist_manager._extract_item_number,
            "resolve_responsible_type": checklist_manager._resolve_item_responsible_type,
            "resolve_user_ids": checklist_manager._resolve_responsible_user_ids,
        }

    async def _load_metadata_map(self, card_id: str, checklist_manager: ChecklistManager) -> Dict[str, Dict[str, Any]]:
        """Metadata чек-листа из хранилища."""
        stored = await checklist_manager._load_metadata_from_storage(str(card_id))
        return stored if isinstance(stored, dict) else {}

    async def _resolve_active_wave(
        self,
        card_full: Dict[str, Any],
        metadata_by_item_id: Dict[str, Dict[str, Any]],
        responsibles: Dict[str, List[str]],
        checklist_manager: ChecklistManager,
        *,
        initial_move_to_work: bool,
    ) -> Optional[LaunchWave]:
        """Волна, для которой сейчас выполняем расплитовку и назначение."""
        return resolve_assignment_wave(
            card_full,
            metadata_by_item_id,
            all_responsibles=responsibles,
            initial_move_to_work=initial_move_to_work,
            **self._wave_callbacks(checklist_manager),
        )

    async def card_needs_sync(self, card_id: str, card_full: Dict[str, Any]) -> bool:
        """Нужен ли догон: есть активная волна с незавершённой настройкой пунктов."""
        try:
            for checklist in card_full.get("checklists", []):
                for item in checklist.get("items", []):
                    item_text = str(item.get("text") or item.get("title") or "")
                    if item_text and extract_trailing_json_obj(item_text):
                        return True

            if not any(
                cl.get("items")
                for cl in card_full.get("checklists", [])
                if isinstance(cl, dict)
            ):
                return False

            checklist_manager = ChecklistManager(
                self.kaiten_client,
                metadata_store=self.metadata_store,
            )
            prepared = await checklist_manager._prepare_project_card_metadata(str(card_id))
            metadata_by_item_id = prepared.get("metadata_by_item_id") or {}

            if not metadata_by_item_id and not await self.metadata_store.has_card_metadata(str(card_id)):
                for checklist in card_full.get("checklists", []):
                    for item in checklist.get("items", []):
                        if not self._is_child_item_text(str(item.get("text") or item.get("title") or "")):
                            return True

            parent_id = self._parent_card_id_from_card(card_full)
            responsibles: Dict[str, List[str]] = {}
            if parent_id:
                parent_card = await self.kaiten_client.get_card(parent_id)
                if parent_card:
                    responsibles = await checklist_manager._extract_responsibles_from_card(parent_card) or {}

            wave_kw = self._wave_callbacks(checklist_manager)
            wave = resolve_assignment_wave(
                card_full,
                metadata_by_item_id,
                all_responsibles=responsibles,
                initial_move_to_work=False,
                **wave_kw,
            )
            if wave is not None:
                return True

            idle_reason = explain_assignment_wave_idle(
                card_full,
                metadata_by_item_id,
                all_responsibles=responsibles,
                **wave_kw,
            )
            if idle_reason.startswith("previous_wave_not_closed"):
                return False
            if idle_reason.startswith("all_waves_skip_setup") or idle_reason in (
                "no_items_need_setup",
                "no_launch_waves_in_card",
            ):
                return self._unchecked_top_level_without_children(card_full)
            if idle_reason.startswith("unexpected_should_return"):
                return True

            if not metadata_by_item_id:
                return self._unchecked_top_level_without_children(card_full)
            return False
        except Exception as exc:
            logger.warning(
                "⚠️ Не удалось проверить необходимость синхронизации карточки {}: {}",
                card_id,
                exc,
            )
            return True

    async def assign_by_parent(
        self,
        card_id: str,
        parent_card_id: str,
        *,
        initial_move_to_work: bool = False,
    ) -> Optional[Dict[str, Any]]:
        """Назначает ответственных и расплитовку для текущей волны типа запуска."""
        parent_card = await self.kaiten_client.get_card(parent_card_id)
        if not parent_card:
            logger.warning(f"⚠️ Не удалось получить родительскую карточку {parent_card_id}")
            return None

        checklist_manager = ChecklistManager(
            self.kaiten_client,
            metadata_store=self.metadata_store,
        )
        prepared_metadata = await checklist_manager._prepare_project_card_metadata(card_id)
        sanitized_count = int(prepared_metadata.get("sanitized_items") or 0)
        metadata_by_item_id = prepared_metadata.get("metadata_by_item_id") or {}
        metadata_synced = bool(prepared_metadata.get("metadata_synced"))
        if sanitized_count:
            logger.info(f"🧹 Очистили {sanitized_count} пунктов от служебного JSON в карточке {card_id}")
        if metadata_synced:
            logger.info(f"🗂️ Синхронизировали metadata чек-листа в Redis/Postgres для карточки {card_id}")

        responsibles = await checklist_manager._extract_responsibles_from_card(parent_card)
        if not responsibles:
            logger.debug(f"ℹ️ Нет ответственных для назначения в карточке {card_id}")
            return {
                "action": "checklist_text_sanitized_only",
                "card_id": card_id,
                "parent_card_id": parent_card_id,
                "sanitized_items": sanitized_count,
                "metadata_storage_synced": metadata_synced,
                "metadata_comment_updated": metadata_synced,
                "success": False,
            }

        card_full = await self.kaiten_client.get_card(card_id)
        if not card_full:
            logger.warning(f"⚠️ Не удалось получить карточку {card_id} для волнового назначения")
            return None

        launch_wave = await self._resolve_active_wave(
            card_full,
            metadata_by_item_id,
            responsibles,
            checklist_manager,
            initial_move_to_work=initial_move_to_work,
        )
        if launch_wave is None:
            idle_reason = explain_assignment_wave_idle(
                card_full,
                metadata_by_item_id,
                all_responsibles=responsibles,
                **self._wave_callbacks(checklist_manager),
            )
            logger.info(
                "Process|LaunchWaveAssignmentIdle|card_id={}|initial_move_to_work={}|reason={}",
                card_id,
                initial_move_to_work,
                idle_reason,
            )
            return {
                "action": "responsibles_launch_wave_idle",
                "card_id": card_id,
                "parent_card_id": parent_card_id,
                "sanitized_items": sanitized_count,
                "metadata_storage_synced": metadata_synced,
                "success": True,
            }

        logger.info(
            "Process|LaunchWaveAssignment|card_id={}|wave={}|initial_move_to_work={}",
            card_id,
            launch_wave.label(),
            initial_move_to_work,
        )

        needed_users = await checklist_manager._get_needed_users_for_card(
            card_id,
            responsibles,
            metadata_by_item_id=metadata_by_item_id,
            launch_wave=launch_wave,
        )
        if needed_users:
            logger.info(f"👥 Добавляем {len(needed_users)} участников в карточку (волна {launch_wave.label()})")
            await checklist_manager._add_members_to_card(card_id, needed_users)

        success = await checklist_manager._create_checklist_hierarchy(
            card_id,
            responsibles,
            metadata_by_item_id=metadata_by_item_id,
            launch_wave=launch_wave,
        )
        if success:
            await checklist_manager._final_sort_checklists(card_id)
            logger.info(
                "✅ Волна {}: ответственные и иерархия для карточки {}",
                launch_wave.label(),
                card_id,
            )
        else:
            logger.warning(
                "⚠️ Волна {}: не удалось обновить иерархию чек-листа карточки {}",
                launch_wave.label(),
                card_id,
            )

        return {
            "action": "responsibles_assigned_on_work",
            "card_id": card_id,
            "parent_card_id": parent_card_id,
            "launch_wave": launch_wave.label(),
            "sanitized_items": sanitized_count,
            "metadata_storage_synced": metadata_synced,
            "metadata_comment_updated": metadata_synced,
            "success": success,
        }


async def catch_up_launch_waves_after_checklist_change(
    kaiten_client,
    card_id: str,
    *,
    metadata_store: Optional[ChecklistMetadataStore] = None,
) -> Optional[Dict[str, Any]]:
    """Пробует открыть следующую волну типа запуска после PATCH чеклиста (схлопывание и т.п.)."""
    cid = str(card_id or "").strip()
    if not cid:
        return None
    service = ResponsibleAssignmentService(kaiten_client, metadata_store=metadata_store)
    card_full = await kaiten_client.get_card(cid)
    if not card_full:
        return None
    parent_id = ResponsibleAssignmentService._parent_card_id_from_card(card_full)
    if not parent_id:
        return None
    if not await service.card_needs_sync(cid, card_full):
        return None
    return await service.assign_by_parent(cid, parent_id, initial_move_to_work=False)
