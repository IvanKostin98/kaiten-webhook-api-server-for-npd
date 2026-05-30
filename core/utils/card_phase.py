from typing import Any, Awaitable, Callable, Dict, Optional

from core.config import settings
from core.utils.field_ownership import PHASE_QUEUE, detect_phase_from_column_title


BoardGetter = Callable[[str], Awaitable[Optional[Dict[str, Any]]]]


async def resolve_column_title(
    board_id: str,
    column_id: str,
    get_board: BoardGetter,
    cache: Optional[Dict[str, Dict[str, str]]] = None,
) -> str:
    """Возвращает название колонки по `board_id`/`column_id` с опциональным кешем."""
    b_key = str(board_id or "").strip()
    c_key = str(column_id or "").strip()
    if not b_key or not c_key:
        return ""
    mapping: Optional[Dict[str, str]] = None
    if cache is not None:
        mapping = cache.get(b_key)
    if mapping is None:
        board = await get_board(b_key)
        mapping = {}
        for col in (board or {}).get("columns", []) or []:
            cid = str(col.get("id") or "").strip()
            if cid:
                mapping[cid] = str(col.get("title") or "")
        if cache is not None:
            cache[b_key] = mapping
    return str((mapping or {}).get(c_key) or "")


async def resolve_card_phase(
    card: Dict[str, Any],
    get_board: BoardGetter,
    cache: Optional[Dict[str, Dict[str, str]]] = None,
) -> str:
    """Определяет фазу карточки по названию колонки."""
    board_id = str((card or {}).get("board_id") or "").strip()
    column_id = str((card or {}).get("column_id") or "").strip()
    if not board_id or not column_id:
        return ""
    title = await resolve_column_title(board_id, column_id, get_board=get_board, cache=cache)
    if title:
        phase = detect_phase_from_column_title(title)
        return "" if phase == "unknown" else phase
    backlog_ids = {str(col_id).strip() for col_id in (settings.backlog_column_ids or []) if str(col_id).strip()}
    if bool(backlog_ids) and column_id in backlog_ids:
        return PHASE_QUEUE
    return ""

