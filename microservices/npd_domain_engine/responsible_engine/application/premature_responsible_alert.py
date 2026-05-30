"""Алерт: пункт отмечен до назначения ответственного из карточки-триггера."""

from __future__ import annotations

from typing import Any, Callable, Dict, Optional

from core.utils.webhook_actor_filter import is_system_webhook_actor
from microservices.npd_domain_engine.checklist_engine import checklist_item_utils as item_utils
from microservices.npd_domain_engine.checklist_engine.application.responsible_extraction_service import (
    ResponsibleExtractionService,
)
from microservices.npd_domain_engine.checklist_engine.checklist_metadata_store import ChecklistMetadataStore


class _ResponsibleExtractionManagerStub:
    """Минимальный адаптер для ResponsibleExtractionService без ChecklistManager."""

    _normalize_responsible_type = staticmethod(item_utils.normalize_responsible_type)
    _compact_responsible_type = staticmethod(item_utils.compact_responsible_type)
    _users_uid_to_id_cache: dict[str, str] = {}
    _users_uid_cache_fetched_at = 0.0
    _users_uid_cache_ttl_sec = 300.0

    def __init__(self, kaiten_client=None):
        self.kaiten_client = kaiten_client


def resolve_item_responsible_type(
    item: Dict[str, Any],
    metadata_by_item_id: Optional[Dict[str, Dict[str, Any]]] = None,
) -> Optional[str]:
    """Тип ответственного из metadata или текста пункта."""
    return item_utils.resolve_item_responsible_type(item, metadata_by_item_id)


def is_premature_check_without_responsible(
    *,
    item: Dict[str, Any],
    card: Dict[str, Any],
    parent_responsibles: Dict[str, list[str]],
    metadata_by_item_id: Optional[Dict[str, Dict[str, Any]]] = None,
) -> Optional[str]:
    """
    Возвращает тип ответственного, если пункт преждевременно отмечен без назначения.

    Условия:
    - top-level пункт checked;
    - нет responsible_id и подпунктов;
    - в карточке-триггере есть пользователи для типа пункта.
    """
    if not item_utils.is_checked_without_responsible_setup(
        card,
        item,
        all_responsibles=parent_responsibles,
        metadata_by_item_id=metadata_by_item_id,
    ):
        return None
    return resolve_item_responsible_type(item, metadata_by_item_id)


async def maybe_alert_premature_responsible_check(
    *,
    card_id: str,
    item: Dict[str, Any],
    card: Dict[str, Any],
    payload: Dict[str, Any],
    kaiten_client,
    metadata_store: ChecklistMetadataStore,
    redis_runtime,
    business_log: Callable[..., None],
    debug_log: Callable[..., None],
    get_item_text: Callable[[Dict[str, Any]], str],
    actor_with_login: str,
) -> bool:
    """Отправляет business-алерт, если пользователь отметил пункт до назначения ответственного."""
    if is_system_webhook_actor(payload):
        return False

    item_id = str(item.get("id") or "").strip()
    if not item_id:
        return False

    parents = card.get("parents_ids") or []
    parent_id = str(parents[0]).strip() if parents else ""
    if not parent_id:
        return False

    parent_card = await kaiten_client.get_card(parent_id)
    if not parent_card:
        return False

    extraction_service = ResponsibleExtractionService(_ResponsibleExtractionManagerStub(kaiten_client))
    parent_responsibles = await extraction_service.extract_from_card(parent_card)
    metadata_by_item_id = await metadata_store.load_card_metadata(str(card_id))

    responsible_type = is_premature_check_without_responsible(
        item=item,
        card=card,
        parent_responsibles=parent_responsibles,
        metadata_by_item_id=metadata_by_item_id,
    )
    if not responsible_type:
        return False

    user_ids = item_utils.resolve_responsible_user_ids(responsible_type, parent_responsibles)
    users_count = len(user_ids)
    setup_mode = "сплит" if users_count > 1 else "назначение"

    if not redis_runtime.dedup_once(
        "business-premature-check-without-responsible",
        {"card_id": str(card_id), "item_id": item_id},
    ):
        return False

    item_title = get_item_text(item) or "unknown"
    debug_log(
        "Business|PrematureCheckWithoutResponsible|card_id={}|item_id={}|parent_id={}|responsible_type={}|users_count={}|mode={}|actor={}",
        card_id,
        item_id,
        parent_id,
        responsible_type,
        users_count,
        setup_mode,
        actor_with_login,
    )
    business_log(
        "Business|ПреждевременноеСогласованиеБезОтветственного|карточка={}|пункт={}|название_пункта={}|инициатор={}|тип_ответственного={}|ответственных_на_триггере={}|режим={}|родитель={}",
        card_id,
        item_id,
        item_title,
        actor_with_login,
        responsible_type,
        users_count,
        setup_mode,
        parent_id,
    )
    return True
