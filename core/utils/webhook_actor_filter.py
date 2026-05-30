from typing import Any, Dict, Set

from core.config import settings


def _collect_actor_tokens(payload: Dict[str, Any]) -> Set[str]:
    """Извлекает набор токенов идентификации инициатора вебхука."""
    tokens: Set[str] = set()
    if not isinstance(payload, dict):
        return tokens
    data = payload.get("data", {}) if isinstance(payload.get("data"), dict) else {}
    for key in ("user", "author", "member"):
        actor = data.get(key) or payload.get(key)
        if isinstance(actor, dict):
            for field in ("login", "email", "uid", "name", "full_name", "id"):
                value = str(actor.get(field) or "").strip().lower()
                if value:
                    tokens.add(value)
    return tokens


def is_system_webhook_actor(payload: Dict[str, Any]) -> bool:
    """Проверяет, что вебхук инициирован системным worker-аккаунтом."""
    actor_tokens = _collect_actor_tokens(payload)
    if not actor_tokens:
        return False
    return any(token in settings.system_webhook_actors for token in actor_tokens)


def extract_system_webhook_actor(payload: Dict[str, Any]) -> str:
    """Возвращает токен системного инициатора или `unknown`."""
    actor_tokens = _collect_actor_tokens(payload)
    for token in sorted(actor_tokens):
        if token in settings.system_webhook_actors:
            return token
    return "unknown"

