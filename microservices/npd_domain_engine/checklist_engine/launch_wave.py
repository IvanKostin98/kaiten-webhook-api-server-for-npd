"""Волны типа запуска для поэтапной расплитовки и назначения ответственных.

Модель (линейная):
1. Карточка переходит в «В работе» → открывается первая волна (parallel или stage_1),
   расплитовываются только её unchecked top-level пункты с несколькими ответственными.
2. Пользователь закрывает подпункт (например 1.2) → схлопывание в один top-level пункт.
3. Когда все блоки текущей волны закрыты → открывается следующая волна (stage_2, stage_3…).
4. Checked top-level пункт больше никогда не расплитовывается.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Callable, Dict, Iterable, List, Optional, Tuple

from microservices.npd_domain_engine.checklist_engine import checklist_item_utils as item_utils
from microservices.npd_domain_engine.checklist_engine.checklist_metadata import (
    extract_item_metadata_from_text,
    normalize_launch_type,
)


@dataclass(frozen=True)
class LaunchWave:
    """Один этап обработки: parallel, stage N или sequential (последний)."""

    kind: str  # parallel | stage | sequential
    stage: int = 0

    def label(self) -> str:
        """Человекочитаемая метка для логов."""
        if self.kind == "parallel":
            return "parallel"
        if self.kind == "stage":
            return f"stage_{self.stage}"
        return "sequential"

    @staticmethod
    def sort_key(wave: "LaunchWave") -> Tuple[int, int]:
        """Порядок: parallel → stage 1,2,… → sequential."""
        if wave.kind == "parallel":
            return (0, 0)
        if wave.kind == "stage":
            return (1, wave.stage)
        return (2, 0)


def classify_launch_type(raw: Any) -> LaunchWave:
    """Нормализует `launch_type` из metadata в волну."""
    normalized = normalize_launch_type(raw or "")
    if normalized == "параллельно":
        return LaunchWave("parallel", 0)
    if normalized.isdigit():
        return LaunchWave("stage", max(1, int(normalized)))
    return LaunchWave("sequential", 0)


def item_launch_wave(
    item: Dict[str, Any],
    metadata_by_item_id: Optional[Dict[str, Dict[str, Any]]],
    *,
    is_child_item: Callable[[Dict[str, Any]], bool],
) -> Optional[LaunchWave]:
    """Волна для top-level пункта; для подпунктов — None."""
    if is_child_item(item):
        return None
    item_id = str(item.get("id") or "").strip()
    meta = (metadata_by_item_id or {}).get(item_id) if item_id else None
    launch_raw = ""
    if isinstance(meta, dict):
        launch_raw = str(meta.get("launch_type") or "").strip()
    if not launch_raw:
        text = str(item.get("text") or item.get("title") or "")
        launch_raw = str(extract_item_metadata_from_text(text).get("launch_type") or "")
    return classify_launch_type(launch_raw or "последовательно")


def collect_ordered_waves(
    card: Dict[str, Any],
    metadata_by_item_id: Optional[Dict[str, Dict[str, Any]]],
    *,
    is_child_item: Callable[[Dict[str, Any]], bool],
) -> List[LaunchWave]:
    """Уникальные волны карточки в порядке обработки."""
    seen: set[LaunchWave] = set()
    for checklist in card.get("checklists") or []:
        if not isinstance(checklist, dict):
            continue
        for item in checklist.get("items") or []:
            if not isinstance(item, dict):
                continue
            wave = item_launch_wave(item, metadata_by_item_id, is_child_item=is_child_item)
            if wave is not None:
                seen.add(wave)
    return sorted(seen, key=LaunchWave.sort_key)


def iter_top_level_items_in_wave(
    card: Dict[str, Any],
    wave: LaunchWave,
    metadata_by_item_id: Optional[Dict[str, Dict[str, Any]]],
    *,
    is_child_item: Callable[[Dict[str, Any]], bool],
) -> Iterable[Tuple[str, Dict[str, Any], Dict[str, Any]]]:
    """(checklist_id, item, checklist) для top-level пунктов волны."""
    for checklist in card.get("checklists") or []:
        if not isinstance(checklist, dict):
            continue
        checklist_id = str(checklist.get("id") or "").strip()
        for item in checklist.get("items") or []:
            if not isinstance(item, dict):
                continue
            item_wave = item_launch_wave(item, metadata_by_item_id, is_child_item=is_child_item)
            if item_wave == wave:
                yield checklist_id, item, checklist


def wave_has_top_level_items(
    card: Dict[str, Any],
    wave: LaunchWave,
    metadata_by_item_id: Optional[Dict[str, Dict[str, Any]]],
    *,
    is_child_item: Callable[[Dict[str, Any]], bool],
) -> bool:
    """True, если в волне есть хотя бы один top-level пункт."""
    for _ in iter_top_level_items_in_wave(
        card, wave, metadata_by_item_id, is_child_item=is_child_item
    ):
        return True
    return False


def _item_is_checked(item: Dict[str, Any]) -> bool:
    """Пункт чек-листа отмечен выполненным."""
    return bool(item.get("checked") or item.get("completed"))


def _any_child_checked_for_base(
    card: Dict[str, Any],
    base_number: str,
    *,
    is_child_item: Callable[[Dict[str, Any]], bool],
    has_same_base_number: Callable[[str, str], bool],
) -> bool:
    """True, если хотя бы один подпункт с данным базовым номером выполнен."""
    if not base_number:
        return False
    for checklist in card.get("checklists") or []:
        for item in checklist.get("items") or []:
            if not isinstance(item, dict):
                continue
            text = str(item.get("text") or item.get("title") or "")
            if is_child_item(item) and has_same_base_number(text, base_number) and _item_is_checked(item):
                return True
    return False


def _top_level_block_satisfied(
    card: Dict[str, Any],
    top_level_item: Dict[str, Any],
    *,
    is_child_item: Callable[[Dict[str, Any]], bool],
    has_same_base_number: Callable[[str, str], bool],
    extract_main_number: Callable[[str], str],
    metadata_by_item_id: Optional[Dict[str, Dict[str, Any]]] = None,
    all_responsibles: Optional[Dict[str, List[str]]] = None,
) -> bool:
    """Блок top-level закрыт: реально checked без открытых подпунктов или любой подпункт ветки."""
    if item_utils.is_top_level_effectively_complete(card, top_level_item):
        if all_responsibles and item_utils.is_checked_without_responsible_setup(
            card,
            top_level_item,
            all_responsibles=all_responsibles,
            metadata_by_item_id=metadata_by_item_id,
        ):
            return False
        return True
    item_text = str(top_level_item.get("text") or top_level_item.get("title") or "")
    base_number = str(extract_main_number(item_text) or "").strip()
    if not base_number:
        return False
    if _base_number_has_children(
        card,
        base_number,
        is_child_item=is_child_item,
        has_same_base_number=has_same_base_number,
    ):
        return _any_child_checked_for_base(
            card,
            base_number,
            is_child_item=is_child_item,
            has_same_base_number=has_same_base_number,
        )
    return False


def wave_all_top_level_checked(
    card: Dict[str, Any],
    wave: LaunchWave,
    metadata_by_item_id: Optional[Dict[str, Dict[str, Any]]],
    *,
    is_child_item: Callable[[Dict[str, Any]], bool],
    has_same_base_number: Callable[[str, str], bool],
    extract_main_number: Callable[[str], str],
    all_responsibles: Optional[Dict[str, List[str]]] = None,
) -> bool:
    """True, если закрыты все блоки волны (1, 2, 3 или любой 3.x и т.д.)."""
    seen_bases: set[str] = set()
    found = False
    for _cid, item, _cl in iter_top_level_items_in_wave(
        card, wave, metadata_by_item_id, is_child_item=is_child_item
    ):
        item_text = str(item.get("text") or item.get("title") or "")
        base_number = str(extract_main_number(item_text) or "").strip() or f"item:{item.get('id')}"
        if base_number in seen_bases:
            continue
        seen_bases.add(base_number)
        found = True
        if not _top_level_block_satisfied(
            card,
            item,
            is_child_item=is_child_item,
            has_same_base_number=has_same_base_number,
            extract_main_number=extract_main_number,
            metadata_by_item_id=metadata_by_item_id,
            all_responsibles=all_responsibles,
        ):
            return False
    # Пустая волна (нет пунктов с таким launch_type) не блокирует следующие stage.
    return True


def _base_number_has_children(
    card: Dict[str, Any],
    base_number: str,
    *,
    is_child_item: Callable[[Dict[str, Any]], bool],
    has_same_base_number: Callable[[str, str], bool],
) -> bool:
    """Есть ли подпункты у top-level с данным базовым номером."""
    if not base_number:
        return False
    for checklist in card.get("checklists") or []:
        for item in (checklist.get("items") or []):
            if not isinstance(item, dict):
                continue
            text = str(item.get("text") or item.get("title") or "")
            if is_child_item(item) and has_same_base_number(text, base_number):
                return True
    return False


def item_needs_setup(
    card: Dict[str, Any],
    item: Dict[str, Any],
    *,
    all_responsibles: Dict[str, List[str]],
    metadata_by_item_id: Optional[Dict[str, Dict[str, Any]]],
    is_child_item: Callable[[Dict[str, Any]], bool],
    has_same_base_number: Callable[[str, str], bool],
    extract_main_number: Callable[[str], str],
    resolve_responsible_type: Callable[..., Optional[str]],
    resolve_user_ids: Callable[[str, Dict[str, List[str]]], List[str]],
) -> bool:
    """Нужны ли расплитовка или назначение для top-level пункта."""
    item_text = str(item.get("text") or item.get("title") or "")
    responsible_type = resolve_responsible_type(
        item,
        fallback_text=item_text,
        metadata_by_item_id=metadata_by_item_id,
    )
    if not responsible_type:
        return False
    user_ids = resolve_user_ids(responsible_type, all_responsibles)
    if not user_ids:
        return False
    base_number = str(extract_main_number(item_text) or "").strip()
    has_children = bool(
        base_number
        and _base_number_has_children(
            card,
            base_number,
            is_child_item=is_child_item,
            has_same_base_number=has_same_base_number,
        )
    )
    if _item_is_checked(item):
        return False
    if has_children:
        return False
    if len(user_ids) > 1:
        return True
    return not bool(item.get("responsible_id"))


def wave_needs_setup(
    card: Dict[str, Any],
    wave: LaunchWave,
    *,
    all_responsibles: Dict[str, List[str]],
    metadata_by_item_id: Optional[Dict[str, Dict[str, Any]]],
    is_child_item: Callable[[Dict[str, Any]], bool],
    has_same_base_number: Callable[[str, str], bool],
    extract_main_number: Callable[[str], str],
    resolve_responsible_type: Callable[..., Optional[str]],
    resolve_user_ids: Callable[[str, Dict[str, List[str]]], List[str]],
) -> bool:
    """True, если для волны остались пункты без расплитовки/назначения."""
    item_kw = dict(
        all_responsibles=all_responsibles,
        metadata_by_item_id=metadata_by_item_id,
        is_child_item=is_child_item,
        has_same_base_number=has_same_base_number,
        extract_main_number=extract_main_number,
        resolve_responsible_type=resolve_responsible_type,
        resolve_user_ids=resolve_user_ids,
    )
    for _cid, item, _cl in iter_top_level_items_in_wave(
        card, wave, metadata_by_item_id, is_child_item=is_child_item
    ):
        if item_needs_setup(card, item, **item_kw):
            return True
    return False


def resolve_assignment_wave(
    card: Dict[str, Any],
    metadata_by_item_id: Optional[Dict[str, Dict[str, Any]]],
    *,
    all_responsibles: Dict[str, List[str]],
    is_child_item: Callable[[Dict[str, Any]], bool],
    has_same_base_number: Callable[[str, str], bool],
    extract_main_number: Callable[[str], str],
    resolve_responsible_type: Callable[..., Optional[str]],
    resolve_user_ids: Callable[[str, Dict[str, List[str]]], List[str]],
    initial_move_to_work: bool = False,
) -> Optional[LaunchWave]:
    """Волна, для которой сейчас нужна расплитовка/назначение."""
    waves = collect_ordered_waves(card, metadata_by_item_id, is_child_item=is_child_item)
    if not waves:
        return None

    setup_kw = dict(
        all_responsibles=all_responsibles,
        metadata_by_item_id=metadata_by_item_id,
        is_child_item=is_child_item,
        has_same_base_number=has_same_base_number,
        extract_main_number=extract_main_number,
        resolve_responsible_type=resolve_responsible_type,
        resolve_user_ids=resolve_user_ids,
    )

    if initial_move_to_work:
        first = waves[0]
        if wave_has_top_level_items(card, first, metadata_by_item_id, is_child_item=is_child_item):
            return first
        return None

    checked_kw = dict(
        metadata_by_item_id=metadata_by_item_id,
        is_child_item=is_child_item,
        has_same_base_number=has_same_base_number,
        extract_main_number=extract_main_number,
        all_responsibles=all_responsibles,
    )

    for index, wave in enumerate(waves):
        if index > 0:
            previous = waves[index - 1]
            if wave_needs_setup(card, previous, **setup_kw):
                return previous
            if not wave_all_top_level_checked(card, previous, **checked_kw):
                return None
        if wave_needs_setup(card, wave, **setup_kw):
            return wave
    return None


def explain_assignment_wave_idle(
    card: Dict[str, Any],
    metadata_by_item_id: Optional[Dict[str, Dict[str, Any]]],
    *,
    all_responsibles: Dict[str, List[str]],
    is_child_item: Callable[[Dict[str, Any]], bool],
    has_same_base_number: Callable[[str, str], bool],
    extract_main_number: Callable[[str], str],
    resolve_responsible_type: Callable[..., Optional[str]],
    resolve_user_ids: Callable[[str, Dict[str, List[str]]], List[str]],
) -> str:
    """Человекочитаемая причина, почему resolve_assignment_wave вернул None."""
    waves = collect_ordered_waves(card, metadata_by_item_id, is_child_item=is_child_item)
    if not waves:
        return "no_launch_waves_in_card"

    setup_kw = dict(
        all_responsibles=all_responsibles,
        metadata_by_item_id=metadata_by_item_id,
        is_child_item=is_child_item,
        has_same_base_number=has_same_base_number,
        extract_main_number=extract_main_number,
        resolve_responsible_type=resolve_responsible_type,
        resolve_user_ids=resolve_user_ids,
    )
    checked_kw = dict(
        metadata_by_item_id=metadata_by_item_id,
        is_child_item=is_child_item,
        has_same_base_number=has_same_base_number,
        extract_main_number=extract_main_number,
        all_responsibles=all_responsibles,
    )

    for index, wave in enumerate(waves):
        if index > 0:
            previous = waves[index - 1]
            if wave_needs_setup(card, previous, **setup_kw):
                return f"previous_wave_needs_setup:{previous.label()}"
            if not wave_all_top_level_checked(card, previous, **checked_kw):
                open_items = []
                for _cid, item, _cl in iter_top_level_items_in_wave(
                    card, previous, metadata_by_item_id, is_child_item=is_child_item
                ):
                    if not _top_level_block_satisfied(
                        card,
                        item,
                        is_child_item=is_child_item,
                        has_same_base_number=has_same_base_number,
                        extract_main_number=extract_main_number,
                        metadata_by_item_id=metadata_by_item_id,
                        all_responsibles=all_responsibles,
                    ):
                        text = str(item.get("text") or item.get("title") or "")[:80]
                        open_items.append(text)
                suffix = "; ".join(open_items) if open_items else "wave_incomplete"
                return f"previous_wave_not_closed:{previous.label()}:{suffix}"
        if wave_needs_setup(card, wave, **setup_kw):
            return f"unexpected_should_return:{wave.label()}"

    skipped: List[str] = []
    for wave in waves:
        for _cid, item, _cl in iter_top_level_items_in_wave(
            card, wave, metadata_by_item_id, is_child_item=is_child_item
        ):
            if item_needs_setup(card, item, **setup_kw):
                continue
            item_text = str(item.get("text") or item.get("title") or "")
            responsible_type = resolve_responsible_type(
                item, fallback_text=item_text, metadata_by_item_id=metadata_by_item_id
            )
            user_ids = resolve_user_ids(responsible_type or "", all_responsibles) if responsible_type else []
            base_number = str(extract_main_number(item_text) or "").strip()
            has_children = bool(
                base_number
                and _base_number_has_children(
                    card,
                    base_number,
                    is_child_item=is_child_item,
                    has_same_base_number=has_same_base_number,
                )
            )
            if _item_is_checked(item):
                reason = "checked"
            elif has_children:
                reason = "has_children"
            elif not responsible_type:
                reason = "no_responsible_type"
            elif not user_ids:
                reason = "no_users_for_type"
            elif item.get("responsible_id"):
                reason = "already_assigned"
            else:
                reason = "unknown"
            wave_label = item_launch_wave(item, metadata_by_item_id, is_child_item=is_child_item)
            skipped.append(
                f"{wave_label.label() if wave_label else '?'}:{item_text[:50]}:{reason}"
            )
    if skipped:
        return "all_waves_skip_setup:" + " | ".join(skipped[:5])
    return "no_items_need_setup"
