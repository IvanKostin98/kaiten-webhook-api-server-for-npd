import os
import re
from dotenv import load_dotenv

load_dotenv()
if str(os.getenv("APP_ENV", "prod") or "prod").strip().lower() == "test":
    load_dotenv(".env.test", override=True)

class Settings:
    """Хранит и парсит настройки приложения из переменных окружения."""

    @staticmethod
    def _resolve_kaiten_web_base_url(api_base_url: str) -> str:
        """Строит базовый URL веб-интерфейса Kaiten из API URL."""
        base = str(api_base_url or "").strip().rstrip("/")
        for suffix in ("/api/latest", "/api/v1", "/api"):
            if base.lower().endswith(suffix):
                return base[: -len(suffix)]
        return base

    @staticmethod
    def _to_bool(raw: str | None, default: bool = False) -> bool:
        """Преобразует строку окружения в булево значение."""
        if raw is None:
            return default
        return str(raw).strip().lower() in {"1", "true", "yes", "on"}

    @classmethod
    def _resolve_domain_command_topics(cls) -> tuple[str, str, str, str]:
        """(legacy_alias, publish_main, publish_trigger, default_alerts) — топики Kafka."""
        app_env = str(os.getenv("APP_ENV", "prod") or "prod").strip().lower()
        if app_env == "test":
            default_main = "npd.test.domain.commands.main"
            default_trigger = "npd.test.domain.commands.trigger"
            default_alerts = "npd.test.alerts"
        else:
            default_main = "npd.domain.commands.main"
            default_trigger = "npd.domain.commands.trigger"
            default_alerts = "npd.alerts"

        legacy = str(os.getenv("KAFKA_TOPIC_DOMAIN_COMMANDS", "") or "").strip()
        publish_main = (
            str(os.getenv("KAFKA_TOPIC_DOMAIN_COMMANDS_MAIN", "") or "").strip()
            or legacy
            or default_main
        )
        trigger_raw = str(os.getenv("KAFKA_TOPIC_DOMAIN_COMMANDS_TRIGGER", "") or "").strip()
        if trigger_raw:
            publish_trigger = trigger_raw
        elif legacy:
            publish_trigger = legacy
        else:
            publish_trigger = default_trigger

        return legacy or publish_main, publish_main, publish_trigger, default_alerts

    def __init__(self):
        # Сервер
        """Инициализирует экземпляр класса."""
        self.app_env = str(os.getenv("APP_ENV", "prod") or "prod").strip().lower()
        if self.app_env not in {"prod", "test"}:
            self.app_env = "prod"
        self.host = os.getenv("HOST", "127.0.0.1")
        self.port = int(os.getenv("PORT", "8000"))
        self.debug = self._to_bool(os.getenv("DEBUG"), default=(self.app_env == "test"))
        self.test_mode = (self.app_env == "test") or self._to_bool(os.getenv("TEST_MODE", "false"), default=False)
        self.alerts_enabled = self._to_bool(os.getenv("ALERTS_ENABLED", "true"), default=True)
        self.log_api_trace = self._to_bool(os.getenv("LOG_API_TRACE", "false"), default=False)
        
        # Kaiten API
        self.kaiten_base_url = os.getenv("KAITEN_BASE_URL", "https://your-company.kaiten.ru/api/latest")
        self.kaiten_web_base_url = str(
            os.getenv(
                "KAITEN_WEB_BASE_URL",
                self._resolve_kaiten_web_base_url(self.kaiten_base_url),
            )
            or self._resolve_kaiten_web_base_url(self.kaiten_base_url)
        ).strip().rstrip("/")
        self.kaiten_api_keys = self._collect_kaiten_api_keys()
        self.kaiten_api_key = self.kaiten_api_keys[0] if self.kaiten_api_keys else None
        self.kaiten_max_concurrency = max(1, int(os.getenv("KAITEN_MAX_CONCURRENCY", "1")))
        
        # Пространства (задаются в .env под ваш инстанс Kaiten)
        self.source_space_id = os.getenv("SOURCE_SPACE_ID", "")
        self.target_space_id = os.getenv("TARGET_SPACE_ID", "")
        self.main_space_id = os.getenv("MAIN_SPACE_ID", "")
        
        # Доски
        self.trigger_board_id = os.getenv("TRIGGER_BOARD_ID", "")
        self.template_board_id = os.getenv("TEMPLATE_BOARD_ID", "")
        self.main_board_id = os.getenv("MAIN_BOARD_ID", "")
        self.dp_source_board_id = os.getenv("DP_SOURCE_BOARD_ID", "")

        self.migration_delay = float(os.getenv("MIGRATION_DELAY", "0.7"))  # Задержка между карточками
        self.migration_batch_size = max(1, int(os.getenv("MIGRATION_BATCH_SIZE", "1")))  # Пауза каждые N карточек
        
        # Колонки
        self.work_column_id = os.getenv("WORK_COLUMN_ID", "")
        self.done_column_id = os.getenv("DONE_COLUMN_ID")
        
        # Колонки backlog/очереди (можно указать несколько через запятую)
        backlog_columns = os.getenv("BACKLOG_COLUMN_IDS", "")
        self.backlog_column_ids = [col.strip() for col in backlog_columns.split(",")] if backlog_columns else []
        
        # Kafka Consumer
        self.kafka_bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
        self.kafka_username = os.getenv("KAFKA_USERNAME", "admin")
        self.kafka_password = os.getenv("KAFKA_PASSWORD")
        self.kafka_topic = os.getenv("KAFKA_TOPIC", "kaiten_default")
        # Не используется в рантайме (ingest+workflow в одном процессе); оставлено для совместимости env.
        self.kafka_topic_raw = os.getenv("KAFKA_TOPIC_RAW", "")
        (
            self.kafka_topic_domain_commands,
            self.kafka_topic_domain_commands_publish_main,
            self.kafka_topic_domain_commands_publish_trigger,
            _default_kafka_alerts,
        ) = self._resolve_domain_command_topics()
        self.kafka_topic_alerts = (
            str(os.getenv("KAFKA_TOPIC_ALERTS", "") or "").strip() or _default_kafka_alerts
        )
        self.kafka_group_id = os.getenv("KAFKA_GROUP_ID", "kaiten_webhook_processor")
        # Consumer group для входного топика webhook (`kafka_topic`). Env: KAFKA_GROUP_ID_INGEST (дефолт npd-ingest-g).
        self.kafka_group_id_ingest = os.getenv("KAFKA_GROUP_ID_INGEST", "npd-ingest-g")
        # Исторически отдельная группа для чтения kafka_topic_raw; после объединения ingest+workflow не используется рантаймом.
        self.kafka_group_id_workflow = os.getenv("KAFKA_GROUP_ID_WORKFLOW", "npd-workflow-g")
        self.kafka_group_id_domain = os.getenv("KAFKA_GROUP_ID_DOMAIN", "npd-domain-g")
        self.kafka_group_id_log = os.getenv("KAFKA_GROUP_ID_LOG", "npd-log-g")
        self.kafka_group_id_bot = os.getenv("KAFKA_GROUP_ID_BOT", "npd-bot-g")
        self.kafka_max_poll_interval_ms = max(60_000, int(os.getenv("KAFKA_MAX_POLL_INTERVAL_MS", "900000")))
        self.kafka_max_poll_records = max(1, int(os.getenv("KAFKA_MAX_POLL_RECORDS", "1")))
        
        
        # Интервал загрузки логов в БД (минуты); 360 = 4 раза в сутки, как api_report_query.
        self.log_to_bd_refresh_time = int(os.getenv("LOG_TO_BD_REFRESH_TIME", "360"))

        # Redis
        self.redis_host = os.getenv("REDIS_HOST", "127.0.0.1")
        self.redis_port = int(os.getenv("REDIS_PORT", "6379"))
        self.redis_db = int(os.getenv("REDIS_DB", "0"))
        self.redis_password = os.getenv("REDIS_PASSWORD")
        self.redis_ssl = self._to_bool(os.getenv("REDIS_SSL", "false"), default=False)
        self.redis_key_prefix = os.getenv("REDIS_KEY_PREFIX", "npd")
        self.redis_lock_ttl_sec = int(os.getenv("REDIS_LOCK_TTL_SEC", "30"))
        self.redis_lock_blocking_timeout_sec = float(os.getenv("REDIS_LOCK_BLOCKING_TIMEOUT_SEC", "2"))
        self.redis_scheduling_lock_blocking_timeout_sec = float(
            os.getenv("REDIS_SCHEDULING_LOCK_BLOCKING_TIMEOUT_SEC", "120")
        )
        self.redis_dedup_ttl_sec = int(os.getenv("REDIS_DEDUP_TTL_SEC", "300"))
        self.checklist_metadata_redis_ttl_sec = int(
            os.getenv("CHECKLIST_METADATA_REDIS_TTL_SEC", str(180 * 24 * 3600))
        )
        warmup_board_ids = os.getenv("CHECKLIST_METADATA_WARMUP_BOARD_IDS", "")
        self.checklist_metadata_warmup_on_start = self._to_bool(os.getenv("CHECKLIST_METADATA_WARMUP_ON_START", "false"), default=False)
        self.checklist_metadata_warmup_space_id = os.getenv(
            "CHECKLIST_METADATA_WARMUP_SPACE_ID",
            self.target_space_id,
        )
        self.checklist_metadata_warmup_board_ids = [
            value.strip()
            for value in warmup_board_ids.split(",")
            if value.strip()
        ]
        self.checklist_metadata_warmup_active_only = self._to_bool(
            os.getenv("CHECKLIST_METADATA_WARMUP_ACTIVE_ONLY", "true"),
            default=True,
        )
        self.checklist_metadata_warmup_max_cards = max(
            0,
            int(os.getenv("CHECKLIST_METADATA_WARMUP_MAX_CARDS", "0")),
        )
        self.checklist_metadata_warmup_delay_sec = float(
            os.getenv("CHECKLIST_METADATA_WARMUP_DELAY_SEC", os.getenv("KAITEN_SYNC_DELAY", "0.3"))
        )
        # TTL снимка чек-листа в Redis: повторное событие при том же состоянии = эхо, обработку не запускаем.
        self.scheduling_checklist_state_ttl_sec = int(os.getenv("SCHEDULING_CHECKLIST_STATE_TTL_SEC", str(7 * 24 * 3600)))
        # Потолок сдвига по просрочке (раб. дни), чтобы «старые» даты на согласованных пунктах не уносили хвост в 2030+.
        self.scheduling_max_overdue_shift_business_days = int(os.getenv("SCHEDULING_MAX_OVERDUE_SHIFT_BUSINESS_DAYS", "252"))
        # Отложенный глобальный каскад по веткам (0 = сразу, без debounce).
        self.scheduling_cascade_debounce_sec = max(0, int(os.getenv("SCHEDULING_CASCADE_DEBOUNCE_SEC", "900")))
        self.redis_required = self._to_bool(os.getenv("REDIS_REQUIRED", "true"), default=True)
        # Пока trigger-board (миграция / копирование доски) держит карточку — домен откладывает обработку (Kafka defer).
        self.redis_trigger_hold_ttl_sec = max(60, int(os.getenv("REDIS_TRIGGER_HOLD_TTL_SEC", "3600")))
        self.alert_dedup_ttl_sec = max(1, int(os.getenv("ALERT_DEDUP_TTL_SEC", "300")))
        self.kafka_defer_max_attempts = max(1, int(os.getenv("KAFKA_DEFER_MAX_ATTEMPTS", "12")))
        # Вход workflow: только «белый список» пользовательских webhooks (см. webhook_ingest_policy).
        self.webhook_ingest_strict_mode = self._to_bool(os.getenv("WEBHOOK_INGEST_STRICT_MODE", "true"), default=True)

        # Сервис api_report_query: интервал проверки/синка в минутах (4 раза в сутки = 360)
        self.api_report_query_launch_time = int(os.getenv("API_REPORT_QUERY_LAUNCH_TIME", "360"))
        self.kaiten_sync_delay = float(os.getenv("KAITEN_SYNC_DELAY", "0.3"))

        self.app_user = os.getenv("APP_USER")
        self.app_password = os.getenv("APP_PASSWORD")
        self.app_host = os.getenv("APP_HOST")
        self.app_port = os.getenv("APP_PORT")
        self.app_db = os.getenv("APP_DB")
        self.app_scheme = os.getenv("APP_SCHEME", "npd_app")
        self.responsible_field_prefix = str(os.getenv("RESPONSIBLE_FIELD_PREFIX", "") or "").strip()
        self.yandex_bot_api_key = os.getenv("YANDEX_BOT_API_KEY")
        self.postgres_user = os.getenv("POSTGRES_USER")
        self.postgres_password = os.getenv("POSTGRES_PASSWORD")
        self.postgres_host = os.getenv("POSTGRES_HOST")
        self.postgres_port = os.getenv("POSTGRES_PORT")
        self.postgres_db = os.getenv("POSTGRES_DB")
        self.calendar_schema = os.getenv("CALENDAR_SCHEMA", "public")
        self.calendar_table = os.getenv("CALENDAR_TABLE", "ref_calendar_dates")
        admins_raw = os.getenv("BOT_ADMINS", "")
        admins_tokens = admins_raw.replace("[", "").replace("]", "").split(",")
        self.bot_admins = [
            token.strip().strip("'").strip('"')
            for token in admins_tokens
            if token.strip().strip("'").strip('"')
        ]
        system_webhook_actors_raw = os.getenv(
            "SYSTEM_WEBHOOK_ACTORS",
            ",".join(
                [
                    "worker_0",
                    "worker_1",
                    "worker_2",
                    "worker_3",
                    "worker_4",
                    "worker_5",
                    "@kaiten_worker",
                    "@kaiten_worker_1",
                    "@kaiten_worker_2",
                    "@kaiten_worker_3",
                    "@kaiten_worker_4",
                    "@kaiten_worker_5",
                    "kaiten_worker",
                    "kaiten_worker_1",
                    "kaiten_worker_2",
                    "kaiten_worker_3",
                    "kaiten_worker_4",
                    "kaiten_worker_5",
                ]
            ),
        )
        self.system_webhook_actors = {
            token.strip().strip("'").strip('"').lower()
            for token in system_webhook_actors_raw.split(",")
            if token.strip().strip("'").strip('"')
        }
        # Логин «автора» синтетических доменных команд после программного move колонки.
        # Не должен совпадать с SYSTEM_WEBHOOK_ACTORS — иначе домен снова всё скипнет.
        self.domain_internal_trigger_actor_login = str(
            os.getenv("DOMAIN_INTERNAL_TRIGGER_ACTOR_LOGIN", "npd_internal_trigger") or "npd_internal_trigger"
        ).strip().lower()

        # ID кастомных полей Kaiten → роли ответственных. Замените id_* и названия ролей под свой инстанс.
        self.field_mapping = {
            "id_100001": "Менеджер проекта",
            "id_100002": "Бизнес-менеджер",
            "id_100003": "Категорийный менеджер",
            "id_100004": "R&D команда A",
            "id_100005": "R&D команда B",
            "id_100006": "Планирование",
            "id_100007": "Планирование мощностей",
            "id_100008": "Долгосрочное планирование",
            "id_100009": "Инженер-технолог",
            "id_100010": "Руководитель производства",
            "id_100011": "Финансы",
            "id_100012": "Технолог обработки",
            "id_100013": "Лаборатория",
            "id_100014": "Служба качества",
            "id_100015": "Ценообразование",
            "id_100016": "Demand Planning",
            "id_100017": "Master Data",
            "id_100018": "Руководители каналов",
            "id_100019": "Финансовый контроль",
            "id_100020": "Руководитель R&D",
            "id_100021": "Legal",
        }

    @staticmethod
    def _collect_kaiten_api_keys() -> list[str]:
        """Собирает все KAITEN_API_KEY* из env в стабильном порядке."""
        values: list[str] = []
        seen: set[str] = set()

        def _push(raw_value: str | None) -> None:
            """Добавляет токен в список без дубликатов."""
            token = str(raw_value or "").strip()
            if token and token not in seen:
                seen.add(token)
                values.append(token)

        _push(os.getenv("KAITEN_API_KEY"))
        prefixed_keys = [name for name in os.environ.keys() if name.startswith("KAITEN_API_KEY_")]

        def _suffix_order(name: str) -> tuple[int, str]:
            """Возвращает порядок сортировки суффиксов `KAITEN_API_KEY_N`."""
            match = re.match(r"^KAITEN_API_KEY_(\d+)$", str(name))
            if match:
                return int(match.group(1)), str(name)
            return 10**9, str(name)

        for env_name in sorted(prefixed_keys, key=_suffix_order):
            _push(os.getenv(env_name))

        return values
# Глобальный объект настроек
settings = Settings()