from dataclasses import dataclass, field
from typing import Any, Dict


@dataclass
class PreparedCardMetadata:
    """Результат подготовки метаданных по карточке проекта."""

    card_id: str
    metadata_by_item_id: Dict[str, Dict[str, Any]] = field(default_factory=dict)
    sanitized_items: int = 0
    metadata_synced: bool = False

