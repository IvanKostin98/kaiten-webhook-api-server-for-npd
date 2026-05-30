import re

from core.config import settings

_IDENTIFIER_RE = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]*$")


def _sql_identifier(name: str, fallback: str) -> str:
    """Проверяет имя схемы/таблицы перед подстановкой в SQL."""
    value = str(name or fallback).strip() or fallback
    if not _IDENTIFIER_RE.match(value):
        raise ValueError(f"Недопустимый SQL-идентификатор: {value!r}")
    return value


class QueryPG:
    """Содержит SQL-шаблоны для запросов к PostgreSQL."""

    def __init__(self):
        """Инициализирует экземпляр класса."""
        schema = _sql_identifier(settings.calendar_schema, "public")
        table = _sql_identifier(settings.calendar_table, "ref_calendar_dates")
        self.query_calendar = f"""SELECT
                                    year_astr AS "Год",
                                    LOWER(month_name_ru) AS "Месяц",
                                    date_astr as "Дата",
                                    is_holiday as "Праздник"
                                FROM {schema}.{table}
                                WHERE is_holiday = True
                                    AND year_astr BETWEEN EXTRACT(YEAR FROM CURRENT_DATE)
                                                    AND EXTRACT(YEAR FROM CURRENT_DATE) + 1
                                ORDER BY date_astr;"""
