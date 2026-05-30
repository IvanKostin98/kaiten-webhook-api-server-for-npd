from dataclasses import dataclass


@dataclass(frozen=True)
class LogIngestStats:
    """Статистика одного цикла загрузки логов."""

    inserted_rows: int
    is_leader: bool

