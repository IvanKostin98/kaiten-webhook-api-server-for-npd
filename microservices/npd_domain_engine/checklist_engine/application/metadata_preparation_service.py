from typing import Any, Dict, List

from loguru import logger

from microservices.npd_domain_engine.checklist_engine.checklist_metadata import extract_item_metadata_from_text
from microservices.npd_domain_engine.checklist_engine.domain.models import PreparedCardMetadata


class ChecklistMetadataPreparationService:
    """Подготавливает и нормализует метаданные проектных карточек."""

    def __init__(self, manager):
        """Инициализирует экземпляр класса."""
        self.manager = manager

    async def prepare_project_card_metadata(self, card_id: str) -> Dict[str, Any]:
        """Подготавливает метаданные для проектной карточки."""
        try:
            card_full = await self.manager.kaiten_client.get_card(card_id)
            if not card_full:
                return self._as_dict(PreparedCardMetadata(card_id=str(card_id)))

            existing_meta = await self.manager._load_metadata_from_storage(card_id)
            if not existing_meta:
                legacy_meta = await self.manager._load_legacy_metadata_from_comments(card_id)
                if legacy_meta:
                    existing_meta = legacy_meta
                    await self.manager._save_metadata_to_storage(card_id, legacy_meta)

            metadata_by_item_id: Dict[str, Dict[str, Any]] = {}
            pending_text_updates: List[Dict[str, str]] = []
            for checklist in card_full.get("checklists", []):
                checklist_id = checklist.get("id")
                for item in checklist.get("items", []):
                    if self.manager._is_child_item(item):
                        continue
                    item_id = str(item.get("id") or "").strip()
                    item_text = item.get("text", "") or item.get("title", "")
                    if not item_id or not item_text:
                        continue

                    extracted_meta = extract_item_metadata_from_text(item_text)
                    fallback_meta = existing_meta.get(item_id, {})
                    merged_meta = {
                        "responsible": str(
                            extracted_meta.get("responsible")
                            or fallback_meta.get("responsible")
                            or ""
                        ).strip(),
                        "launch_type": str(
                            extracted_meta.get("launch_type")
                            or fallback_meta.get("launch_type")
                            or "последовательно"
                        ).strip().lower(),
                        "days": (
                            extracted_meta.get("days")
                            if extracted_meta.get("days") is not None
                            else fallback_meta.get("days")
                        ),
                    }
                    if fallback_meta.get("hierarchy_collapsed"):
                        merged_meta["hierarchy_collapsed"] = True
                    metadata_by_item_id[item_id] = merged_meta

                    clean_text = self.manager._sanitize_item_text_for_project(item_text)
                    if clean_text and clean_text != item_text:
                        pending_text_updates.append(
                            {
                                "checklist_id": str(checklist_id),
                                "item_id": item_id,
                                "clean_text": clean_text,
                            }
                        )

            metadata_synced = await self.manager._save_metadata_to_storage(card_id, metadata_by_item_id)
            if pending_text_updates and not metadata_synced:
                logger.warning(
                    "⚠️ Metadata для карточки {} не синхронизирована в Redis/Postgres — "
                    "очистку JSON в пунктах пропускаем, чтобы не потерять launch_type/days",
                    card_id,
                )
                return {
                    "sanitized_items": 0,
                    "metadata_synced": False,
                    "comment_updated": False,
                    "metadata_by_item_id": metadata_by_item_id,
                }

            sanitized_count = 0
            for patch_info in pending_text_updates:
                ok = await self.manager._update_item_text(
                    card_id,
                    patch_info["checklist_id"],
                    patch_info["item_id"],
                    patch_info["clean_text"],
                )
                if ok:
                    sanitized_count += 1

            return self._as_dict(
                PreparedCardMetadata(
                    card_id=str(card_id),
                    metadata_by_item_id=metadata_by_item_id,
                    sanitized_items=sanitized_count,
                    metadata_synced=bool(metadata_synced),
                )
            )
        except Exception as exc:
            logger.error(f"❌ Ошибка подготовки metadata карточки: {exc}")
            return self._as_dict(PreparedCardMetadata(card_id=str(card_id)))

    @staticmethod
    def _as_dict(result: PreparedCardMetadata) -> Dict[str, Any]:
        """Преобразует входное значение в словарь."""
        return {
            "sanitized_items": int(result.sanitized_items),
            "metadata_synced": bool(result.metadata_synced),
            # Совместимость со старым полем для legacy-вызовов.
            "comment_updated": bool(result.metadata_synced),
            "metadata_by_item_id": dict(result.metadata_by_item_id),
        }

