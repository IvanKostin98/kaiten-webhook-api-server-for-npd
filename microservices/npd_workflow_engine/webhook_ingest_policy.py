"""Жёсткий отбор входящих пользовательских webhooks для workflow-engine.

Принимаются только сценарии:
1) пользователь создал карточку на триггерной доске (таблица в комментарии);
2) пользователь переместил карточку на триггерной доске в рамках workflow (в работу / готово / откаты через backlog);
3) пользователь изменил карточку на основной доске так, что нужен домен (колонка, planned_start, goals_done, перенос на MAIN);
4) пользователь изменил пункт чеклиста карточки на основной доске.

Остальные события отбрасываются до хендлеров и до публикации в доменный топик.
Системные акторы фильтруются отдельно в WorkflowRouter (как и раньше).
"""

from __future__ import annotations

from typing import Any, Dict, Optional, Tuple

from connection.kaiten.client import KaitenClient
from core.config import settings
from core.utils.board_resolver import resolve_actual_board_id
from microservices.npd_domain_engine.webhook_payload import card_id_from_payload

TrigMain = Tuple[bool, str]


def _is_backlog_column(column_id: str) -> bool:
    backlog = getattr(settings, "backlog_column_ids", []) or []
    return str(column_id) in backlog


def _trigger_board_column_workflow_transition(payload: Dict[str, Any]) -> bool:
    """Те же переходы колонок, что ожидает CardLockHandler (без GET описания карточки)."""
    data = payload.get("data") or {}
    old_data = data.get("old") or {}
    changes = data.get("changes") or {}
    if changes.get("archived") is True:
        return False
    new_col = changes.get("column_id")
    old_col = old_data.get("column_id")
    if new_col is None or str(new_col) == str(old_col):
        return False
    new_s, old_s = str(new_col), str(old_col)
    work_id = str(settings.work_column_id)
    if new_s == work_id:
        return True
    done_id = getattr(settings, "done_column_id", None)
    if done_id and old_s == work_id and new_s == str(done_id):
        return True
    if old_s == work_id and _is_backlog_column(new_s):
        return True
    if done_id and old_s == str(done_id) and _is_backlog_column(new_s):
        return True
    return False


def _main_board_card_update_domain_relevant(payload: Dict[str, Any]) -> bool:
    """Изменения карточки на MAIN, за которые отвечает доменный пайплайн."""
    changes = payload.get("data", {}).get("changes", {}) or {}
    return bool(
        "goals_done" in changes
        or any(key in changes for key in ("column_id", "planned_start", "board_id")),
    )


async def evaluate_user_webhook_acceptance(
    payload: Dict[str, Any],
    kaiten_client: Optional[KaitenClient],
) -> TrigMain:
    """Возвращает (принять, код_причины)."""
    event = str(payload.get("event") or "").strip()
    main_id = str(settings.main_board_id).strip()
    trigger_id = str(settings.trigger_board_id).strip()

    if event == "card:add":
        data = payload.get("data") or {}
        board_id = str(data.get("board_id") or "").strip()
        if board_id == trigger_id:
            return True, "trigger_card_add"
        return False, "card_add_not_trigger_board"

    if event == "checklist_item:update":
        card_id = card_id_from_payload(payload)
        if not card_id:
            return False, "checklist_item_no_card_id"
        if kaiten_client is None:
            return False, "checklist_item_no_client"
        card = await kaiten_client.get_card(card_id)
        board_id = str((card or {}).get("board_id") or "").strip()
        if board_id == main_id:
            return True, "main_board_checklist_item"
        return False, "checklist_item_not_main_board"

    if event == "card:update":
        data = payload.get("data") or {}
        old_data = data.get("old") or {}
        card_id = str(old_data.get("id") or "").strip()
        if not card_id:
            return False, "card_update_no_id"
        if kaiten_client is None:
            return False, "card_update_no_client"

        actual_board = await resolve_actual_board_id(card_id, payload, kaiten_client)
        actual = str(actual_board or "").strip()

        if actual == trigger_id:
            if _trigger_board_column_workflow_transition(payload):
                return True, "trigger_board_workflow_column"
            return False, "trigger_board_non_workflow_column"

        if actual == main_id:
            if _main_board_card_update_domain_relevant(payload):
                return True, "main_board_domain_card_update"
            return False, "main_board_irrelevant_card_update"

        return False, "card_update_wrong_board"

    return False, f"unsupported_event:{event or 'none'}"
