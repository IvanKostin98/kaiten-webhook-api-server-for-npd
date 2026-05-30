# -*- coding: utf-8 -*-
"""Синхронизация MAIN_BOARD из Kaiten в БД отчётов (схема app_scheme, подключение app_*)."""

import asyncio
import json
from datetime import datetime, timezone
from typing import Any, Dict, Optional
from zoneinfo import ZoneInfo

from loguru import logger

from core.config import settings
from microservices.npd_api_report_query.app_db import AppDb
from microservices.npd_api_report_query.db_schema import get_create_all_sql, validate_schema

TIMEZONE = "Europe/Moscow"


def _schema() -> str:
    """Возвращает валидированное имя схемы для отчетной БД."""
    s = getattr(settings, "app_scheme", None) or ""
    if not s:
        raise ValueError("APP_SCHEME не задан в конфиге")
    return validate_schema(s)


class MainBoardSyncer:
    """Синхронизирует данные основной доски Kaiten в БД отчетов."""

    def __init__(self, kaiten_client):
        """Инициализирует экземпляр класса."""
        self.kaiten_client = kaiten_client
        self._delay = settings.kaiten_sync_delay
        self._schema = _schema()

    async def ensure_schema(self) -> None:
        """Создаёт схему и таблицы при первом запуске."""
        sql = get_create_all_sql(self._schema)
        async with AppDb() as conn:
            for stmt in sql.split(";"):
                stmt = stmt.strip()
                if not stmt:
                    continue
                await conn.execute(stmt + ";")

    def _today_moscow(self) -> datetime:
        """Возвращает текущую дату по московскому часовому поясу."""
        return datetime.now(ZoneInfo(TIMEZONE)).date()

    async def is_synced_today(self, board_id: str) -> bool:
        """Есть ли успешный синк этой доски за сегодня (по Москве)."""
        today = self._today_moscow()
        s = self._schema
        async with AppDb() as conn:
            row = await conn.fetchrow(
                f"""
                SELECT 1
                FROM {s}.kaiten_sync_runs
                WHERE board_id = $1
                  AND status = 'completed'
                  AND (started_at AT TIME ZONE $2)::date = $3
                LIMIT 1
                """,
                int(board_id),
                TIMEZONE,
                today,
            )
        return row is not None

    async def run(self, board_id: Optional[str] = None) -> Dict[str, Any]:
        """
        Один прогон синхронизации. По умолчанию MAIN_BOARD_ID.
        Возвращает: run_id, status, cards_count, error_message.
        """
        board_id = board_id or settings.main_board_id
        run_id: Optional[int] = None
        s = self._schema

        try:
            await self.ensure_schema()
        except Exception as e:
            logger.error(f"Ошибка создания схемы/таблиц ({s}): {e}")
            return {"status": "failed", "error_message": str(e), "run_id": None}

        async with AppDb() as conn:
            row = await conn.fetchrow(
                f"""
                INSERT INTO {s}.kaiten_sync_runs (board_id, status)
                VALUES ($1, 'running')
                RETURNING id
                """,
                int(board_id),
            )
            run_id = row["id"]
            logger.info(f"Синк доски {board_id}, run_id={run_id}")

        try:
            board_info = await self.kaiten_client.get_board(board_id)
            if not board_info:
                raise RuntimeError(f"Не удалось получить доску {board_id}")

            async with AppDb() as conn:
                await conn.execute(
                    f"""
                    INSERT INTO {s}.kaiten_board_snapshots
                    (run_id, board_id, space_id, title, raw_json)
                    VALUES ($1, $2, $3, $4, $5)
                    """,
                    run_id,
                    board_info.get("id"),
                    board_info.get("space_id"),
                    board_info.get("title"),
                    json.dumps(board_info, ensure_ascii=False),
                )

            all_cards = await self.kaiten_client.get_all_board_cards(board_id)
            logger.info(f"Карточек на доске: {len(all_cards)}")

            saved = 0
            for i, card_short in enumerate(all_cards):
                card_id = card_short.get("id")
                if not card_id:
                    continue
                full_card = await self.kaiten_client.get_card(str(card_id))
                if not full_card:
                    logger.warning(f"Не удалось получить карточку {card_id}")
                    await asyncio.sleep(self._delay)
                    continue

                title_val = full_card.get("title")
                state_val = full_card.get("state")
                if title_val is not None and not isinstance(title_val, str):
                    title_val = str(title_val)
                if state_val is not None and not isinstance(state_val, str):
                    state_val = str(state_val)

                async with AppDb() as conn:
                    await conn.execute(
                        f"""
                        INSERT INTO {s}.kaiten_card_snapshots
                        (run_id, card_id, board_id, column_id, lane_id, title, state, raw_json)
                        VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
                        """,
                        run_id,
                        full_card.get("id"),
                        full_card.get("board_id"),
                        full_card.get("column_id"),
                        full_card.get("lane_id"),
                        title_val,
                        state_val,
                        json.dumps(full_card, ensure_ascii=False),
                    )
                saved += 1
                if (i + 1) % 50 == 0:
                    logger.info(f"Сохранено: {saved}/{len(all_cards)}")
                await asyncio.sleep(self._delay)

            finished_at = datetime.now(timezone.utc)
            async with AppDb() as conn:
                await conn.execute(
                    f"""
                    UPDATE {s}.kaiten_sync_runs
                    SET finished_at = $1, status = 'completed', cards_count = $2
                    WHERE id = $3
                    """,
                    finished_at,
                    saved,
                    run_id,
                )
            logger.info(f"Синк завершён: run_id={run_id}, cards_count={saved}")
            return {
                "run_id": run_id,
                "status": "completed",
                "cards_count": saved,
                "error_message": None,
            }

        except Exception as e:
            logger.exception(f"Синк упал: {e}")
            finished_at = datetime.now(timezone.utc)
            async with AppDb() as conn:
                await conn.execute(
                    f"""
                    UPDATE {s}.kaiten_sync_runs
                    SET finished_at = $1, status = 'failed', error_message = $2
                    WHERE id = $3
                    """,
                    finished_at,
                    str(e),
                    run_id,
                )
            return {
                "run_id": run_id,
                "status": "failed",
                "cards_count": 0,
                "error_message": str(e),
            }
