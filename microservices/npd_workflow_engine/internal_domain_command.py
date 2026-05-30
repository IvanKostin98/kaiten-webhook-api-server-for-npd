"""Публикация доменной команды после программного PATCH колонки Kaiten.

Системные вебхуки от worker-аккаунтов не доходят до домена (сиды workflow/domain).
После `update_card(..., column_id=«В работе»)` явно шлём синтетический `card:update`
с «внутренним» автором — доменный пайплайн проставляет planned_start, сроки чеклиста
и ответственных так же, как по пользовательскому событию.
"""

from __future__ import annotations

import uuid
from typing import Any, Dict

from loguru import logger

from connection.kafka.publisher import KafkaPublisher
from core.config import settings
from microservices.npd_workflow_engine.domain_publish_route import resolve_domain_commands_publish_topic


def build_programmatic_card_column_change_payload(
    *,
    card_id: str,
    board_id: str,
    old_column_id: str,
    new_column_id: str,
) -> Dict[str, Any]:
    """Собирает payload вида webhook `card:update` для перехода между колонками."""
    actor = str(settings.domain_internal_trigger_actor_login or "").strip().lower()
    if not actor:
        actor = "npd_internal_trigger"
    inner_author = {"login": actor}
    cid = str(card_id or "").strip()
    bid = str(board_id or "").strip()
    old_col = str(old_column_id or "").strip()
    new_col = str(new_column_id or "").strip()
    return {
        "event": "card:update",
        "author": inner_author,
        "user": inner_author,
        "data": {
            "old": {"id": cid, "board_id": bid, "column_id": old_col},
            "changes": {"column_id": new_col},
        },
    }


def publish_programmatic_card_column_change_domain_command(
    *,
    card_id: str,
    board_id: str,
    old_column_id: str,
    new_column_id: str,
) -> bool:
    """Публикует `card:update` в топик MAIN/TRIGGER для доменного consumer."""
    payload = build_programmatic_card_column_change_payload(
        card_id=card_id,
        board_id=board_id,
        old_column_id=old_column_id,
        new_column_id=new_column_id,
    )
    command = {
        "event": "card:update",
        "payload": payload,
        "command_id": str(uuid.uuid4()),
    }
    topic = resolve_domain_commands_publish_topic(payload)
    logger.info(
        "Publish|InternalDomainCardColumnChange|card_id={}|board_id={}|columns={}→{}|topic={}",
        card_id,
        board_id,
        old_column_id,
        new_column_id,
        topic,
    )
    return KafkaPublisher().publish(topic, command)
