from dataclasses import dataclass
from typing import Optional


@dataclass(frozen=True)
class ApiReportSyncStats:
    """Результат одного запуска синхронизации API-отчетов."""

    run_id: Optional[int]
    status: str
    cards_count: int
    error_message: Optional[str] = None

