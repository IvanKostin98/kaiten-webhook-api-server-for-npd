"""Нормализация входящих webhook до передачи в WorkflowRouter."""

from typing import Any, Dict


class WebhookHandler:
    """Нормализует входящие webhook-события перед обработкой."""

    async def process_webhook(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        """Преобразует webhook в стандартизованный словарь."""
        event_type = payload.get("event", "unknown")
        data = payload.get("data", {})
        return {
            "status": "normalized",
            "event": event_type,
            "has_data": isinstance(data, dict),
        }
