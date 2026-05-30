from microservices.npd_log_to_bd.log_loader_service import run_once


class LogIngestRunner:
    """Адаптер запуска инкрементальной загрузки логов."""

    @staticmethod
    def run_once(logs_base_path: str) -> int:
        """Запускает once."""
        return int(run_once(logs_base_path))

