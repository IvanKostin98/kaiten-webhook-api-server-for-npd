from typing import Any, Dict

from microservices.npd_domain_engine.checklist_engine.checklist_metadata_store import ChecklistMetadataStore


class ChecklistMetadataStorageGateway:
    """Адаптер доступа к хранилищу метаданных чек-листа."""

    def __init__(self, metadata_store: ChecklistMetadataStore):
        """Инициализирует экземпляр класса."""
        self.metadata_store = metadata_store

    async def load(self, card_id: str) -> Dict[str, Dict[str, Any]]:
        """Загружает метаданные."""
        if hasattr(self.metadata_store, "get_card_metadata"):
            return await self.metadata_store.get_card_metadata(card_id)
        if hasattr(self.metadata_store, "load_card_metadata"):
            return await self.metadata_store.load_card_metadata(card_id)
        return {}

    async def save(self, card_id: str, metadata_by_item_id: Dict[str, Dict[str, Any]]) -> bool:
        """Сохраняет метаданные."""
        if hasattr(self.metadata_store, "save_card_metadata"):
            return await self.metadata_store.save_card_metadata(card_id, metadata_by_item_id)
        if hasattr(self.metadata_store, "store_card_metadata"):
            return await self.metadata_store.store_card_metadata(card_id, metadata_by_item_id)
        return False

