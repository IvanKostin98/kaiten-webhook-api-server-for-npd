"""Чистые функции для разбора текста пунктов чек-листа (используются тестами и менеджером)."""

from __future__ import annotations

import re
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

from microservices.npd_domain_engine.checklist_engine.checklist_metadata import (
    extract_trailing_json_obj,
    sanitize_item_text_for_project,
)


def is_child_item(item: Dict[str, Any]) -> bool:
    """Проверяет дочерний пункт формата «N.M …»."""
    item_text = item.get("text", "") or item.get("title", "")
    clean_text = item_text.replace("\\[", "[").replace("\\]", "]")
    return bool(re.search(r"^\d+\.\d+", clean_text.strip()))


def extract_base_number(item_text: str) -> Optional[str]:
    """Извлекает базовый номер из текста подпункта."""
    clean_text = item_text.replace("\\[", "[").replace("\\]", "]")
    match = re.match(r"^(\d+)\.\d+", clean_text.strip())
    return match.group(1) if match else None


def has_same_base_number(item_text: str, base_number: str) -> bool:
    """Проверяет совпадение базового номера пункта."""
    clean_text = item_text.replace("\\[", "[").replace("\\]", "]")
    item_base = extract_base_number(clean_text)
    if item_base:
        return item_base == base_number
    match = re.match(r"^(\d+)[\.\)\s]", clean_text.strip())
    return bool(match and match.group(1) == base_number)


def normalize_responsible_type(value: str) -> str:
    """Нормализует наименование типа ответственного."""
    return re.sub(r"\s+", " ", str(value or "").strip()).lower()


def compact_responsible_type(value: str) -> str:
    """Сокращённое обозначение типа ответственного для грубого сопоставления."""
    return re.sub(r"[^a-zа-яё0-9]+", "", str(value or "").lower())


def find_responsible_type_in_text(text: str) -> Optional[str]:
    """Ищет тип ответственного в тексте пункта."""
    if not text:
        return None
    clean_text = text.replace("\\[", "[").replace("\\]", "]")
    for match in re.findall(r"\[([^\]]+)\]", clean_text):
        token = str(match).strip()
        if token:
            return token
    meta = extract_trailing_json_obj(clean_text)
    if isinstance(meta, dict):
        token = str(meta.get("Ответственный", "")).strip()
        if token:
            return token
    return None


def create_clean_main_item_text(child_text: str, base_number: str) -> str:
    """Формирует текст основного пункта без служебного JSON."""
    clean_text = sanitize_item_text_for_project(child_text)
    clean_text = re.sub(r"^\d+\.\d+\.?\s*", f"{base_number} ", clean_text)
    return re.sub(r"\s{2,}", " ", clean_text).strip()


def create_subitem_text(original_text: str, subitem_number: str) -> str:
    """Формирует текст подпункта."""
    clean_text = sanitize_item_text_for_project(original_text)
    clean_text = re.sub(r"^\d+[\.\)\s]*", "", clean_text)
    return f"{subitem_number}. {clean_text.strip()}"


def extract_item_number(item_text: str) -> str:
    """Извлекает номер пункта из начала строки."""
    clean_text = item_text.replace("\\[", "[").replace("\\]", "]")
    match = re.match(r"^(\d+)[\.\)\s]*", clean_text.strip())
    return match.group(1) if match else "1"


def block_has_child_items(card: Dict[str, Any], base_number: str) -> bool:
    """True, если у блока top-level с данным номером ещё есть подпункты в чек-листе."""
    if not base_number:
        return False
    for checklist in card.get("checklists", []):
        for item in checklist.get("items", []):
            item_text = str(item.get("text") or item.get("title") or "")
            if is_child_item(item) and has_same_base_number(item_text, base_number):
                return True
    return False


def is_top_level_effectively_complete(card: Dict[str, Any], item: Dict[str, Any]) -> bool:
    """Top-level завершён только если checked и нет «висящих» подпунктов (3 + 3.1/3.2…)."""
    if not bool(item.get("checked") or item.get("completed")):
        return False
    item_text = str(item.get("text") or item.get("title") or "")
    base_number = extract_item_number(item_text)
    if base_number and block_has_child_items(card, base_number):
        return False
    return True


def is_card_top_level_checklist_complete(card: Dict[str, Any]) -> bool:
    """True, если все top-level пункты реально закрыты (без ложной галочки на родителе)."""
    found = False
    for checklist in card.get("checklists", []):
        for item in checklist.get("items", []):
            if is_child_item(item):
                continue
            found = True
            if not is_top_level_effectively_complete(card, item):
                return False
    return found


def resolve_item_responsible_type(
    item: Dict[str, Any],
    metadata_by_item_id: Optional[Dict[str, Dict[str, Any]]] = None,
) -> Optional[str]:
    """Тип ответственного из metadata или текста пункта."""
    item_id = str(item.get("id") or "").strip()
    if metadata_by_item_id and item_id:
        from_meta = str((metadata_by_item_id.get(item_id) or {}).get("responsible") or "").strip()
        if from_meta:
            return from_meta
    item_text = str(item.get("text") or item.get("title") or "")
    return find_responsible_type_in_text(item_text)


def is_checked_without_responsible_setup(
    card: Dict[str, Any],
    item: Dict[str, Any],
    *,
    all_responsibles: Dict[str, List[str]],
    metadata_by_item_id: Optional[Dict[str, Dict[str, Any]]] = None,
) -> bool:
    """
    True, если top-level отмечен до assign/split, хотя на триггере есть люди по типу.

    Не считается преждевременным: пункт с responsible_id, после схлопывания
    (hierarchy_collapsed) или пока есть открытые подпункты.
    """
    if is_child_item(item):
        return False
    if not bool(item.get("checked") or item.get("completed")):
        return False
    if item.get("responsible_id"):
        return False

    item_id = str(item.get("id") or "").strip()
    item_meta = (metadata_by_item_id or {}).get(item_id) or {}
    if item_meta.get("hierarchy_collapsed"):
        return False

    item_text = str(item.get("text") or item.get("title") or "")
    base_number = extract_item_number(item_text)
    if base_number and block_has_child_items(card, base_number):
        return False

    responsible_type = resolve_item_responsible_type(item, metadata_by_item_id)
    if not responsible_type:
        return False

    return bool(resolve_responsible_user_ids(responsible_type, all_responsibles))


def resolve_responsible_user_ids(token: str, all_responsibles: Dict[str, List[str]]) -> List[str]:
    """Возвращает user_id для указанного типа ответственного."""
    norm_token = normalize_responsible_type(token)
    compact_token = compact_responsible_type(token)
    if not norm_token:
        return []
    for key, user_ids in all_responsibles.items():
        if normalize_responsible_type(key) == norm_token:
            return user_ids or []
    if compact_token:
        for key, user_ids in all_responsibles.items():
            if compact_responsible_type(key) == compact_token:
                return user_ids or []
    return []


def resolve_promoted_due_date(item: Dict[str, Any], due_iso: str) -> str:
    """Для завершённого пункта поджимает due_date к сегодня (UTC), если дата в будущем."""
    today = datetime.now(timezone.utc).date().isoformat()
    if item.get("checked") and due_iso:
        due_part = due_iso.split("T")[0]
        if due_part > today:
            return today
    return due_iso
