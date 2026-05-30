"""Разбор доменной команды Kafka и извлечение идентификаторов карточки."""

from __future__ import annotations

from typing import Any, Dict


def envelope_payload(command: Dict[str, Any]) -> Dict[str, Any]:
    """Возвращает webhook-payload из команды, подмешивая поля отложенной доставки из обёртки."""
    inner = command.get("payload")
    if not isinstance(inner, dict):
        return command
    merged: Dict[str, Any] = dict(inner)
    for key in ("_defer_attempt", "_defer_reason"):
        if key in command:
            merged[key] = command[key]
    return merged


def card_id_from_payload(payload: Dict[str, Any]) -> str:
    """Извлекает id карточки из нормализованного webhook payload."""
    data = payload.get("data") or {}
    old = data.get("old") or {}
    return str(old.get("id") or data.get("card_id") or "").strip()
