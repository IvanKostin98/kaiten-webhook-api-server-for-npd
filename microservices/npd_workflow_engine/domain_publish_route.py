"""Маршрутизация доменных команд workflow → Kafka по доске карточки."""

from __future__ import annotations

from typing import Any, Dict

from core.config import settings


def webhook_board_id_for_routing(payload: Dict[str, Any]) -> str:
    """Извлекает board_id из webhook payload (card / checklist_item / card:add)."""
    data = payload.get("data") or {}
    old = data.get("old") or {}
    new = data.get("new") or {}
    for obj in (old, new):
        bid = obj.get("board_id")
        if bid is not None and str(bid).strip():
            return str(bid).strip()
    return ""


def resolve_domain_commands_publish_topic(payload: Dict[str, Any]) -> str:
    """Топик для публикации доменной команды: MAIN_BOARD vs всё остальное (триггер, временные доски)."""
    main_topic = settings.kafka_topic_domain_commands_publish_main
    trigger_topic = settings.kafka_topic_domain_commands_publish_trigger
    if trigger_topic == main_topic:
        return main_topic
    bid = webhook_board_id_for_routing(payload)
    main_id = str(settings.main_board_id).strip()
    if bid == main_id:
        return main_topic
    return trigger_topic
