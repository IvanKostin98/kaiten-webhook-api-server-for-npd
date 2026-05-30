from abc import ABC, abstractmethod
from typing import Dict, Any, Optional
from loguru import logger

from connection.kaiten.client import KaitenClient

class BaseHandler(ABC):
    """Базовый интерфейс обработчиков событий workflow."""
    def __init__(self, kaiten_client: KaitenClient):
        """Инициализирует экземпляр класса."""
        self.kaiten_client = kaiten_client

    @abstractmethod
    async def handle(self, payload: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """Выполняет обработку входящего события."""
        pass