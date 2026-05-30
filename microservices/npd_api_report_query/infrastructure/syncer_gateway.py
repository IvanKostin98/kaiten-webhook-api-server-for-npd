from typing import Any, Dict, Optional

from microservices.npd_api_report_query.syncer import MainBoardSyncer


class ApiReportSyncerGateway:
    """Адаптер между loop-сервисом и синкером отчетов."""

    def __init__(self, syncer: MainBoardSyncer):
        """Инициализирует экземпляр класса."""
        self.syncer = syncer

    async def ensure_schema(self) -> None:
        """Гарантирует схему."""
        await self.syncer.ensure_schema()

    async def is_synced_today(self, board_id: str) -> bool:
        """Проверяет, был ли успешный синк сегодня."""
        return bool(await self.syncer.is_synced_today(board_id))

    async def run(self, board_id: Optional[str] = None) -> Dict[str, Any]:
        """Запускает обработчик сервиса."""
        return await self.syncer.run(board_id)

