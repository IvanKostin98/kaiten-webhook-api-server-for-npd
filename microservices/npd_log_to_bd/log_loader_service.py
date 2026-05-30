from pathlib import Path
from typing import List, Tuple
import json
import hashlib
from datetime import datetime

from loguru import logger

from core.config import settings
from connection.postgres.connection import ConnectionPG_sync

STATE_TABLE = "log_to_bd_state"
LOG_TABLE = "logs"


def _log_ingest_progress(message: str, *args) -> None:
    """Логирует прогресс загрузки логов в БД."""
    try:
        logger.log("LOG", message, *args)
    except Exception:
        logger.info(message, *args)


def _schema() -> str:
    """Возвращает имя схемы для таблиц загрузки логов."""
    return settings.app_scheme or "public"


def _db_params() -> dict:
    """Возвращает параметры подключения к базе приложения."""
    return {
        "host": settings.app_host or settings.host,
        "port": settings.app_port or "5432",
        "database": settings.app_db,
        "user": settings.app_user,
        "password": settings.app_password,
    }


def _ensure_schema_and_tables(conn, schema: str) -> None:
    """Проверяет наличие схемы и таблиц для загрузки логов."""
    with conn.cursor() as cur:
        cur.execute(f'CREATE SCHEMA IF NOT EXISTS "{schema}"')
        cur.execute(
            f"""
            CREATE TABLE IF NOT EXISTS "{schema}"."{STATE_TABLE}" (
                service_name VARCHAR(255) NOT NULL,
                log_file VARCHAR(512) NOT NULL,
                last_size BIGINT NOT NULL DEFAULT 0,
                last_line_number INTEGER NOT NULL DEFAULT 0,
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY (service_name, log_file)
            )
            """
        )
        cur.execute(
            f"""
            CREATE TABLE IF NOT EXISTS "{schema}"."{LOG_TABLE}" (
                id BIGSERIAL PRIMARY KEY,
                service_name VARCHAR(255) NOT NULL,
                log_file VARCHAR(512) NOT NULL,
                line_number INTEGER NOT NULL,
                event_id VARCHAR(64),
                raw_hash CHAR(32),
                event_time TIMESTAMPTZ,
                level VARCHAR(32),
                module VARCHAR(255),
                function_name VARCHAR(255),
                source_line INTEGER,
                message TEXT,
                raw_line TEXT NOT NULL,
                ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
            """
        )
        # Безопасная миграция для уже созданной таблицы logs.
        cur.execute(
            f'ALTER TABLE "{schema}"."{LOG_TABLE}" ADD COLUMN IF NOT EXISTS event_id VARCHAR(64)'
        )
        cur.execute(
            f'ALTER TABLE "{schema}"."{LOG_TABLE}" ADD COLUMN IF NOT EXISTS raw_hash CHAR(32)'
        )
        # Старый индекс по raw_line может падать из-за ограничения размера btree-строки.
        cur.execute(
            f'DROP INDEX IF EXISTS "{schema}"."uq_logs_service_file_line_raw"'
        )
        cur.execute(
            f"""
            CREATE UNIQUE INDEX IF NOT EXISTS uq_logs_event_id
            ON "{schema}"."{LOG_TABLE}" (event_id)
            WHERE event_id IS NOT NULL
            """
        )
        cur.execute(
            f"""
            CREATE UNIQUE INDEX IF NOT EXISTS uq_logs_service_file_line_hash
            ON "{schema}"."{LOG_TABLE}" (service_name, log_file, line_number, raw_hash)
            WHERE raw_hash IS NOT NULL
            """
        )
    conn.commit()


def _get_state(conn, schema: str, service_name: str, log_file: str) -> Tuple[int, int]:
    """Возвращает состояние."""
    with conn.cursor() as cur:
        cur.execute(
            f'SELECT last_size, last_line_number FROM "{schema}"."{STATE_TABLE}" WHERE service_name = %s AND log_file = %s',
            (service_name, log_file),
        )
        row = cur.fetchone()
    if not row:
        return 0, 0
    return int(row[0]), int(row[1])


def _set_state(conn, schema: str, service_name: str, log_file: str, size: int, line_number: int) -> None:
    """Устанавливает состояние."""
    with conn.cursor() as cur:
        cur.execute(
            f"""
            INSERT INTO "{schema}"."{STATE_TABLE}" (service_name, log_file, last_size, last_line_number, updated_at)
            VALUES (%s, %s, %s, %s, NOW())
            ON CONFLICT (service_name, log_file) DO UPDATE SET
                last_size = EXCLUDED.last_size,
                last_line_number = EXCLUDED.last_line_number,
                updated_at = NOW()
            """,
            (service_name, log_file, size, line_number),
        )
    conn.commit()


def _read_new_lines(file_path: Path, last_size: int) -> Tuple[List[str], int]:
    """Читает новые строки из лог-файла."""
    try:
        size = file_path.stat().st_size
    except OSError:
        return [], last_size
    if size <= last_size:
        return [], size
    with open(file_path, "r", encoding="utf-8", errors="replace") as fp:
        fp.seek(last_size)
        lines = fp.readlines()
    return lines, size


def _parse_iso_datetime(value: str):
    """Преобразует ISO-строку в объект `datetime`."""
    if not value:
        return None
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    except Exception:
        return None


def _parse_log_line(line: str) -> Tuple[str, object, str, str, str, int, str]:
    """Разбирает одну строку лога в словарь."""
    raw = line.rstrip("\n")
    try:
        payload = json.loads(raw)
    except Exception:
        return None, None, None, None, None, None, raw

    record = payload.get("record") if isinstance(payload, dict) else None
    if not isinstance(record, dict):
        return None, None, None, None, None, None, raw

    event_id = (record.get("extra") or {}).get("event_id")
    event_time = _parse_iso_datetime((record.get("time") or {}).get("repr"))
    level = (record.get("level") or {}).get("name")
    module = record.get("name")
    function_name = record.get("function")
    source_line = record.get("line")
    message = record.get("message")

    return event_id, event_time, level, module, function_name, source_line, message or raw


def run_once(logs_base_path: str) -> int:
    """Один инкрементальный проход загрузки логов в БД."""
    schema = _schema()
    base = Path(logs_base_path).resolve()
    if not base.exists():
        logger.warning("Папка логов не найдена: {}", base)
        return 0

    inserted_total = 0
    params = _db_params()
    with ConnectionPG_sync(**params) as conn:
        _ensure_schema_and_tables(conn, schema)

        service_dirs = [p for p in sorted(base.iterdir()) if p.is_dir()]
        for service_dir in service_dirs:
            service_name = service_dir.name
            for log_path in sorted(service_dir.rglob("*.log")):
                rel = str(log_path.relative_to(service_dir))
                last_size, last_line = _get_state(conn, schema, service_name, rel)
                lines, new_size = _read_new_lines(log_path, last_size)
                if not lines:
                    if new_size != last_size:
                        _set_state(conn, schema, service_name, rel, new_size, last_line)
                    continue

                rows = []
                for i, line in enumerate(lines, start=1):
                    event_id, event_time, level, module, function_name, source_line, message = _parse_log_line(line)
                    raw_line = line.rstrip("\n")
                    raw_hash = hashlib.md5(raw_line.encode("utf-8", errors="replace")).hexdigest()
                    rows.append(
                        (
                            service_name,
                            rel,
                            last_line + i,
                            event_id,
                            raw_hash,
                            event_time,
                            level,
                            module,
                            function_name,
                            source_line,
                            message,
                            raw_line,
                        )
                    )
                with conn.cursor() as cur:
                    cur.executemany(
                        f"""
                        INSERT INTO "{schema}"."{LOG_TABLE}"
                        (service_name, log_file, line_number, event_id, raw_hash, event_time, level, module, function_name, source_line, message, raw_line)
                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                        ON CONFLICT DO NOTHING
                        """,
                        rows,
                    )
                conn.commit()

                _set_state(conn, schema, service_name, rel, new_size, last_line + len(lines))
                inserted_total += len(lines)
                _log_ingest_progress("Догружено {} строк: {}/{}", len(lines), service_name, rel)

    _log_ingest_progress("log-to-bd: завершено, всего вставлено строк: {}", inserted_total)
    return inserted_total

