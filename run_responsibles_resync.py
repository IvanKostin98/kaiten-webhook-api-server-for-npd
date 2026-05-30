#!/usr/bin/env python3
"""Ручной пересинк ответственных по дочерним карточкам родительской карточки."""

from __future__ import annotations

import argparse
import asyncio
from typing import Any, Dict, List

from loguru import logger

from connection.kaiten.client import KaitenClient
from core.config import settings
from core.logger import setup_logging
from microservices.npd_domain_engine.responsible_engine.card_responsible_handler import CardResponsibleHandler


async def _collect_child_ids(client: KaitenClient, parent_card_id: str) -> List[str]:
    """Возвращает список дочерних карточек родительской карточки."""
    parent = await client.get_card(parent_card_id)
    if not parent:
        return []
    raw_children = parent.get("children_ids") or []
    result: List[str] = []
    for value in raw_children:
        sid = str(value or "").strip()
        if sid:
            result.append(sid)
    return result


async def _run(parent_card_id: str, only_work_column: bool) -> int:
    """Запускает пересинк ответственных для дочерних карточек родителя."""
    setup_logging("npd_responsibles_resync")
    client = KaitenClient()
    handler = CardResponsibleHandler(client)

    try:
        child_ids = await _collect_child_ids(client, parent_card_id)
        if not child_ids:
            logger.warning("⚠️ У родительской карточки {} нет children_ids или карточка недоступна", parent_card_id)
            return 1

        processed = 0
        success_count = 0
        skipped = 0
        failed = 0
        failures: List[str] = []

        for child_id in child_ids:
            try:
                card = await client.get_card(child_id)
                if not card:
                    skipped += 1
                    continue
                if only_work_column and str(card.get("column_id")) != str(settings.work_column_id):
                    skipped += 1
                    continue
                if not card.get("checklists"):
                    skipped += 1
                    continue

                processed += 1
                result: Dict[str, Any] | None = await handler._assign_responsibles_to_card_by_parent(child_id, parent_card_id)
                if result and result.get("success"):
                    success_count += 1
                else:
                    failed += 1
                    failures.append(child_id)
            except Exception as exc:
                failed += 1
                failures.append(child_id)
                logger.warning("⚠️ Ошибка resync child_card_id={}: {}", child_id, exc)

        logger.info(
            "✅ Resync завершен: parent={} children_total={} processed={} success={} failed={} skipped={}",
            parent_card_id,
            len(child_ids),
            processed,
            success_count,
            failed,
            skipped,
        )
        if failures:
            logger.warning("⚠️ Неуспешные child card id (первые 30): {}", ", ".join(failures[:30]))

        return 0 if failed == 0 else 2
    finally:
        await client.close()


def main() -> int:
    """Точка входа CLI для ручного пересинка ответственных."""
    parser = argparse.ArgumentParser(description="Пересинк ответственных по дочерним карточкам родителя.")
    parser.add_argument("--parent-card-id", required=True, help="ID родительской карточки проекта")
    parser.add_argument(
        "--all-columns",
        action="store_true",
        help="Обрабатывать карточки во всех колонках (по умолчанию только в 'В работе')",
    )
    args = parser.parse_args()
    return asyncio.run(_run(args.parent_card_id, only_work_column=not args.all_columns))


if __name__ == "__main__":
    raise SystemExit(main())
