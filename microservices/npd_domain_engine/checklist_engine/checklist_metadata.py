from __future__ import annotations

"""Утилиты работы с метаданными чек-листов NPD."""

import json
import re
from typing import Any, Dict, List, Optional


COMMENT_MARKER_START = "<!-- NPD_CHECKLIST_META_START -->"
COMMENT_MARKER_END = "<!-- NPD_CHECKLIST_META_END -->"


def to_non_negative_int(value: Any) -> Optional[int]:
    """Преобразует значение в неотрицательное целое число."""
    if value in (None, ""):
        return None
    try:
        return max(0, int(str(value).strip()))
    except (TypeError, ValueError):
        return None


def normalize_launch_type(value: Any) -> str:
    """Нормализует тип запуска; по умолчанию возвращает 'последовательно'."""
    normalized = str(value or "").strip().lower()
    return normalized if normalized else "последовательно"


def extract_trailing_json_obj(text: str) -> Optional[Dict[str, Any]]:
    """Извлекает завершающий JSON-объект из строки."""
    clean = str(text or "").strip()
    end = clean.rfind("}")
    if end == -1:
        return None
    start = clean.rfind("{", 0, end + 1)
    if start == -1:
        return None
    candidate = clean[start : end + 1].strip()
    if not (candidate.startswith("{") and candidate.endswith("}")):
        return None
    try:
        parsed = json.loads(candidate)
    except json.JSONDecodeError:
        return None
    return parsed if isinstance(parsed, dict) else None


def extract_item_number(text: str) -> str:
    """Извлекает номер пункта (1, 1.2, 3.4.5) из начала текста."""
    clean = str(text or "").replace("\\[", "[").replace("\\]", "]").strip()
    match = re.match(r"^(\d+(?:\.\d+)*)", clean)
    if match:
        return match.group(1)
    fallback = re.match(r"^(\d+)[\.\)\s]*", clean)
    return fallback.group(1) if fallback else ""


def _extract_responsible_from_brackets(text: str) -> str:
    """Достаёт первый непустой маркер ответственного в квадратных скобках."""
    clean = str(text or "").replace("\\[", "[").replace("\\]", "]")
    matches = re.findall(r"\[([^\]]+)\]", clean)
    for match in matches:
        token = str(match).strip()
        if token:
            return token
    return ""


def extract_item_metadata_from_text(text: str) -> Dict[str, Any]:
    """Извлекает метаданные пункта из его текста."""
    clean = str(text or "").replace("\\[", "[").replace("\\]", "]").strip()
    trailing_meta = extract_trailing_json_obj(clean) or {}
    responsible = _extract_responsible_from_brackets(clean)
    if not responsible:
        responsible = str(trailing_meta.get("Ответственный", "")).strip()
    launch_type = (
        normalize_launch_type(trailing_meta.get("Тип запуска", "последовательно"))
        if trailing_meta
        else ""
    )
    return {
        "responsible": responsible,
        "launch_type": launch_type,
        "days": to_non_negative_int(trailing_meta.get("Сроки, день")),
    }


def sanitize_item_text_for_project(text: str) -> str:
    """Удаляет служебный JSON из текста пункта проекта."""
    clean = str(text or "").replace("\\[", "[").replace("\\]", "]").strip()
    trailing_meta = extract_trailing_json_obj(clean)
    if trailing_meta is not None:
        meta_start = clean.rfind("{")
        if meta_start != -1:
            clean = clean[:meta_start].rstrip()

    # Сохраняем маркер вида [Legal]/[Role A] в тексте, чтобы
    # ответственный тип был читаемым даже без metadata-хранилища.
    def _normalize_bracket(match: re.Match[str]) -> str:
        """Нормализует экранированные квадратные скобки."""
        token = str(match.group(1) or "").strip()
        return f"[{token}]"

    clean = re.sub(r"\[\s*([^\]]*?)\s*\]", _normalize_bracket, clean)
    clean = re.sub(r"\s{2,}", " ", clean).strip()
    return clean


def _escape_md_cell(value: Any) -> str:
    """Экранирует символы в ячейке markdown-таблицы."""
    text = str(value or "").strip()
    return text.replace("|", "\\|")


def build_checklist_metadata_comment(rows: List[Dict[str, Any]]) -> str:
    """Формирует markdown-комментарий с метаданными чек-листа."""
    normalized_rows: List[Dict[str, Any]] = []
    for row in rows:
        item_id = str(row.get("item_id") or "").strip()
        if not item_id:
            continue
        normalized_rows.append(
            {
                "item_id": item_id,
                "item_number": str(row.get("item_number") or "").strip(),
                "item_text": str(row.get("item_text") or "").strip(),
                "responsible": str(row.get("responsible") or "").strip(),
                "launch_type": normalize_launch_type(row.get("launch_type", "последовательно")),
                "days": to_non_negative_int(row.get("days")),
            }
        )

    lines = [
        "## Checklist Metadata",
        "",
        "| Item ID | № | Пункт | Ответственный | Тип запуска | Сроки, день |",
        "|---|---|---|---|---|---|",
    ]
    for row in normalized_rows:
        lines.append(
            f"| {_escape_md_cell(row['item_id'])} | {_escape_md_cell(row['item_number'])} | "
            f"{_escape_md_cell(row['item_text'])} | {_escape_md_cell(row['responsible'])} | "
            f"{_escape_md_cell(row['launch_type'])} | {_escape_md_cell(row['days'] if row['days'] is not None else '')} |"
        )

    payload = {
        "version": 1,
        "items": [
            {
                "item_id": row["item_id"],
                "responsible": row["responsible"],
                "launch_type": row["launch_type"],
                "days": row["days"],
            }
            for row in normalized_rows
        ],
    }
    lines.extend(
        [
            "",
            COMMENT_MARKER_START,
            json.dumps(payload, ensure_ascii=False),
            COMMENT_MARKER_END,
        ]
    )
    return "\n".join(lines)


def parse_checklist_metadata_comment_text(text: str) -> Dict[str, Dict[str, Any]]:
    """Разбирает текст комментария с метаданными чек-листа."""
    body = str(text or "")
    start = body.find(COMMENT_MARKER_START)
    if start == -1:
        return {}
    start += len(COMMENT_MARKER_START)
    end = body.find(COMMENT_MARKER_END, start)
    if end == -1:
        return {}
    raw_payload = body[start:end].strip()
    if not raw_payload:
        return {}
    try:
        parsed = json.loads(raw_payload)
    except json.JSONDecodeError:
        return {}
    if not isinstance(parsed, dict):
        return {}
    items = parsed.get("items")
    if not isinstance(items, list):
        return {}
    result: Dict[str, Dict[str, Any]] = {}
    for item in items:
        if not isinstance(item, dict):
            continue
        item_id = str(item.get("item_id") or "").strip()
        if not item_id:
            continue
        result[item_id] = {
            "responsible": str(item.get("responsible") or "").strip(),
            "launch_type": normalize_launch_type(item.get("launch_type", "последовательно")),
            "days": to_non_negative_int(item.get("days")),
        }
    return result


def parse_checklist_metadata_from_comments(comments: Any) -> Dict[str, Dict[str, Any]]:
    """Извлекает метаданные чек-листа из списка комментариев."""
    if not isinstance(comments, list):
        return {}
    latest: Dict[str, Dict[str, Any]] = {}
    for comment in comments:
        if not isinstance(comment, dict):
            continue
        parsed = parse_checklist_metadata_comment_text(comment.get("text", ""))
        if parsed:
            latest = parsed
    return latest

