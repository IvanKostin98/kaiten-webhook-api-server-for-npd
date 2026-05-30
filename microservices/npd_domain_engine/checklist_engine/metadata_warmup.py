from __future__ import annotations

"""Сервис прогрева метаданных чек-листов в Redis/Postgres."""

import asyncio
import re
from typing import Any, Dict, List, Optional

from loguru import logger

from microservices.npd_domain_engine.checklist_engine.checklist_metadata import (
    extract_item_metadata_from_text,
    normalize_launch_type,
    parse_checklist_metadata_from_comments,
    to_non_negative_int,
)
from core.config import settings
from microservices.npd_domain_engine.checklist_engine.checklist_metadata_store import ChecklistMetadataStore


class ChecklistMetadataWarmupService:
    """Заполняет хранилище метаданных по активным карточкам."""

    def __init__(
        self,
        kaiten_client,
        metadata_store: Optional[ChecklistMetadataStore] = None,
        delay_sec: Optional[float] = None,
    ):
        """Инициализирует экземпляр класса."""
        self.kaiten_client = kaiten_client
        self.metadata_store = metadata_store or ChecklistMetadataStore()
        self.delay_sec = float(settings.kaiten_sync_delay if delay_sec is None else delay_sec)

    @staticmethod
    def _is_child_item(item: Dict[str, Any]) -> bool:
        """Проверяет, является ли пункт дочерним (формат 1.1, 2.3 и т.д.)."""
        text = str(item.get("text") or item.get("title") or "").strip()
        return bool(re.match(r"^\d+\.\d+", text))

    @staticmethod
    def _is_active_card(short_card: Dict[str, Any]) -> bool:
        """Проверяет, относится ли карточка к активным колонкам."""
        column_id = str(short_card.get("column_id") or "").strip()
        if not column_id:
            return False
        active_columns = {str(settings.work_column_id or "").strip()}
        active_columns.update(str(col).strip() for col in settings.backlog_column_ids if str(col).strip())
        active_columns = {col for col in active_columns if col}
        if not active_columns:
            return True
        return column_id in active_columns

    async def _resolve_board_ids(
        self,
        board_ids: Optional[List[str]],
        space_id: Optional[str],
    ) -> List[str]:
        """Определяет список досок для прогрева метаданных."""
        if board_ids:
            result: List[str] = []
            seen = set()
            for board_id in board_ids:
                sid = str(board_id or "").strip()
                if sid and sid not in seen:
                    seen.add(sid)
                    result.append(sid)
            return result

        sid = str(space_id or settings.target_space_id or "").strip()
        if not sid:
            fallback_board_id = str(settings.main_board_id or "").strip()
            return [fallback_board_id] if fallback_board_id else []
        boards = await self.kaiten_client._make_request("GET", f"/spaces/{sid}/boards")
        result = []
        seen = set()
        for board in boards or []:
            bid = str((board or {}).get("id") or "").strip()
            if not bid or bid in seen:
                continue
            seen.add(bid)
            result.append(bid)
        return result

    async def _load_legacy_comment_metadata(self, card_id: str) -> Dict[str, Dict[str, Any]]:
        """Загружает legacy-метаданные из комментариев карточки."""
        comments = await self.kaiten_client._make_request("GET", f"/cards/{card_id}/comments")
        return parse_checklist_metadata_from_comments(comments)

    @staticmethod
    def _merge_item_metadata(
        item_id: str,
        item_text: str,
        existing_meta: Dict[str, Dict[str, Any]],
        legacy_meta: Dict[str, Dict[str, Any]],
    ) -> Optional[Dict[str, Any]]:
        """Объединяет метаданные пункта из всех источников."""
        extracted = extract_item_metadata_from_text(item_text)
        from_storage = existing_meta.get(item_id, {}) or {}
        from_legacy = legacy_meta.get(item_id, {}) or {}

        responsible = str(
            extracted.get("responsible")
            or from_legacy.get("responsible")
            or from_storage.get("responsible")
            or ""
        ).strip()

        launch_source = (
            extracted.get("launch_type")
            or from_legacy.get("launch_type")
            or from_storage.get("launch_type")
            or "последовательно"
        )
        launch_type = normalize_launch_type(launch_source)

        days = extracted.get("days")
        if days is None:
            days = from_legacy.get("days")
        if days is None:
            days = from_storage.get("days")
        days = to_non_negative_int(days)

        has_signal = bool(
            responsible
            or days is not None
            or extracted.get("launch_type")
            or from_legacy.get("launch_type")
            or from_storage
        )
        if not has_signal:
            return None

        return {
            "responsible": responsible,
            "launch_type": launch_type,
            "days": days,
        }

    async def _collect_card_metadata(
        self,
        card_id: str,
        card_full: Dict[str, Any],
        existing_meta: Dict[str, Dict[str, Any]],
    ) -> Dict[str, Dict[str, Any]]:
        """Собирает карточку метаданные."""
        top_level_items: List[Dict[str, Any]] = []
        need_legacy_fallback = False

        for checklist in card_full.get("checklists", []):
            for item in checklist.get("items", []):
                if self._is_child_item(item):
                    continue
                item_id = str(item.get("id") or "").strip()
                item_text = str(item.get("text") or item.get("title") or "").strip()
                if not item_id or not item_text:
                    continue
                top_level_items.append({"id": item_id, "text": item_text})

                extracted = extract_item_metadata_from_text(item_text)
                if (
                    not extracted.get("responsible")
                    and extracted.get("days") is None
                    and not extracted.get("launch_type")
                    and item_id not in existing_meta
                ):
                    need_legacy_fallback = True

        if not top_level_items:
            return {}

        legacy_meta = {}
        if need_legacy_fallback:
            legacy_meta = await self._load_legacy_comment_metadata(card_id)

        merged: Dict[str, Dict[str, Any]] = {}
        for item in top_level_items:
            merged_meta = self._merge_item_metadata(
                item_id=item["id"],
                item_text=item["text"],
                existing_meta=existing_meta,
                legacy_meta=legacy_meta,
            )
            if merged_meta:
                merged[item["id"]] = merged_meta
        return merged

    async def warmup(
        self,
        board_ids: Optional[List[str]] = None,
        space_id: Optional[str] = None,
        active_only: bool = True,
        max_cards: int = 0,
    ) -> Dict[str, Any]:
        """Запускает полный прогрев метаданных по выбранным доскам."""
        resolved_boards = await self._resolve_board_ids(board_ids, space_id)
        stats: Dict[str, Any] = {
            "boards_total": len(resolved_boards),
            "cards_scanned": 0,
            "cards_filtered_out": 0,
            "cards_without_checklist": 0,
            "cards_without_metadata": 0,
            "cards_already_warm": 0,
            "cards_warmed": 0,
            "cards_failed": 0,
            "items_saved": 0,
            "failed_card_ids": [],
        }

        for board_id in resolved_boards:
            short_cards = await self.kaiten_client.get_all_board_cards(board_id)
            for short_card in short_cards:
                if max_cards > 0 and stats["cards_scanned"] >= max_cards:
                    logger.info("🛑 Достигнут лимит max_cards={}", max_cards)
                    return stats

                if active_only and not self._is_active_card(short_card):
                    stats["cards_filtered_out"] += 1
                    continue

                card_id = str(short_card.get("id") or "").strip()
                if not card_id:
                    continue
                stats["cards_scanned"] += 1

                try:
                    card_full = await self.kaiten_client.get_card(card_id)
                    if not card_full:
                        stats["cards_failed"] += 1
                        stats["failed_card_ids"].append(card_id)
                        continue

                    existing_meta = await self.metadata_store.load_card_metadata(card_id)
                    if not (card_full.get("checklists") or []):
                        stats["cards_without_checklist"] += 1
                        if existing_meta:
                            stats["cards_already_warm"] += 1
                        else:
                            stats["cards_without_metadata"] += 1
                        continue

                    merged_meta = await self._collect_card_metadata(card_id, card_full, existing_meta)
                    if not merged_meta:
                        if existing_meta:
                            stats["cards_already_warm"] += 1
                        else:
                            stats["cards_without_metadata"] += 1
                        continue

                    if merged_meta == existing_meta:
                        stats["cards_already_warm"] += 1
                        continue

                    ok = await self.metadata_store.save_card_metadata(card_id, merged_meta)
                    if ok:
                        stats["cards_warmed"] += 1
                        stats["items_saved"] += len(merged_meta)
                    else:
                        stats["cards_failed"] += 1
                        stats["failed_card_ids"].append(card_id)
                except Exception as exc:
                    logger.error("❌ Ошибка прогрева карточки {}: {}", card_id, exc)
                    stats["cards_failed"] += 1
                    stats["failed_card_ids"].append(card_id)
                finally:
                    if self.delay_sec > 0:
                        await asyncio.sleep(self.delay_sec)

                if stats["cards_scanned"] % 50 == 0:
                    logger.info(
                        "🔄 Прогрев metadata: scanned={} warmed={} already={} failed={}",
                        stats["cards_scanned"],
                        stats["cards_warmed"],
                        stats["cards_already_warm"],
                        stats["cards_failed"],
                    )

        return stats

