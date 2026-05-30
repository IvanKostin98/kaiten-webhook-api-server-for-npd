#!/usr/bin/env python3
"""Ручной запуск прогрева метаданных чек-листов в Redis/Postgres."""

from __future__ import annotations

import argparse
import asyncio
import sys
from typing import List

from loguru import logger

from connection.kaiten.client import KaitenClient
from core.config import settings
from core.logger import setup_logging
from microservices.npd_domain_engine.checklist_engine.metadata_warmup import ChecklistMetadataWarmupService


def _split_csv(value: str) -> List[str]:
    """Разбирает CSV-строку в список непустых значений."""
    if not value:
        return []
    return [item.strip() for item in value.split(",") if item.strip()]


def _ensure_utf8_console() -> None:
    """Переключает stdout/stderr в UTF-8, чтобы логи не падали на emoji."""
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.reconfigure(encoding="utf-8")
        except Exception:
            continue


async def _run(args: argparse.Namespace) -> int:
    """Запускает прогрев метаданных и возвращает код завершения."""
    _ensure_utf8_console()
    setup_logging("npd_metadata_warmup")

    client = KaitenClient()
    warmup_service = ChecklistMetadataWarmupService(
        kaiten_client=client,
        delay_sec=args.delay,
    )

    try:
        board_ids = _split_csv(args.board_ids)
        stats = await warmup_service.warmup(
            board_ids=board_ids or None,
            space_id=args.space_id,
            active_only=not args.all_cards,
            max_cards=max(0, int(args.max_cards)),
        )
    finally:
        await client.close()

    logger.info(
        "✅ Прогрев metadata завершен: boards={} scanned={} warmed={} already={} "
        "without_metadata={} filtered={} failed={} items_saved={}",
        stats.get("boards_total"),
        stats.get("cards_scanned"),
        stats.get("cards_warmed"),
        stats.get("cards_already_warm"),
        stats.get("cards_without_metadata"),
        stats.get("cards_filtered_out"),
        stats.get("cards_failed"),
        stats.get("items_saved"),
    )
    if stats.get("failed_card_ids"):
        logger.warning(
            "⚠️ Карточки с ошибкой (первые 20): {}",
            ", ".join(stats["failed_card_ids"][:20]),
        )

    return 0 if int(stats.get("cards_failed") or 0) == 0 else 1


def main() -> int:
    """Точка входа CLI для прогрева метаданных чек-листов."""
    parser = argparse.ArgumentParser(description="Прогрев metadata чек-листов в Redis/Postgres.")
    parser.add_argument(
        "--board-ids",
        default="",
        help="CSV список board_id для прогрева; по умолчанию берутся доски space-id",
    )
    parser.add_argument(
        "--space-id",
        default=settings.target_space_id,
        help="Space ID для выбора досок, если --board-ids не задан",
    )
    parser.add_argument(
        "--all-cards",
        action="store_true",
        help="Обрабатывать все карточки досок (по умолчанию только активные колонки)",
    )
    parser.add_argument(
        "--max-cards",
        type=int,
        default=0,
        help="Ограничить число карточек для прогрева (0 = без ограничения)",
    )
    parser.add_argument(
        "--delay",
        type=float,
        default=settings.kaiten_sync_delay,
        help="Пауза между карточками (сек)",
    )
    args = parser.parse_args()
    return asyncio.run(_run(args))


if __name__ == "__main__":
    raise SystemExit(main())

