from dataclasses import dataclass
from typing import Any, Dict


@dataclass(frozen=True)
class CardUpdateContext:
    """Контекст изменения карточки, извлеченный из webhook payload."""

    card_id: str
    board_id: str
    new_column_id: str
    old_column_id: str
    changes: Dict[str, Any]

    @classmethod
    def from_payload(cls, payload: Dict[str, Any]) -> "CardUpdateContext":
        """Создает контекст изменения карточки из payload webhook."""
        data = payload.get("data", {}) or {}
        old_data = data.get("old", {}) or {}
        changes = data.get("changes", {}) or {}
        return cls(
            card_id=str(old_data.get("id") or ""),
            board_id=str(old_data.get("board_id") or ""),
            new_column_id=str(changes.get("column_id") or ""),
            old_column_id=str(old_data.get("column_id") or ""),
            changes=changes,
        )

