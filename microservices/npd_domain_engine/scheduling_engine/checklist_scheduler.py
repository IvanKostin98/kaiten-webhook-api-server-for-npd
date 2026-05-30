from __future__ import annotations

import re
import asyncio
import time
from dataclasses import dataclass
from datetime import date, datetime, timezone
from typing import Any, Dict, List, Optional, Set, Tuple

from loguru import logger

from connection.kaiten.client import KaitenClient
from connection.postgres.connection import ConnectionPG_methods
from connection.postgres.query import QueryPG
from connection.redis.runtime import RedisRuntime
from core.config import settings
from core.utils.card_phase import resolve_card_phase
from core.utils.field_ownership import PHASE_QUEUE
from microservices.npd_domain_engine.checklist_engine.checklist_metadata_store import ChecklistMetadataStore
from microservices.npd_domain_engine.scheduling_engine.application.apply_service import ScheduleApplyService
from microservices.npd_domain_engine.scheduling_engine.application.calculation_service import ScheduleCalculationService
from microservices.npd_domain_engine.scheduling_engine.application.cascade_debounce_service import (
    SchedulingCascadeDebounceService,
)
from microservices.npd_domain_engine.scheduling_engine.application.cascade_service import SchedulingCascadeService
from microservices.npd_domain_engine.scheduling_engine.application.state_service import SchedulingStateService
from microservices.npd_domain_engine.scheduling_engine.infrastructure.metadata_attachment_service import (
    SchedulingMetadataAttachmentService,
)
def _process_log(message: str, *args: Any) -> None:
    """Технические Process|... события — DEBUG (уровень LOG только у log_to_bd)."""
    logger.debug(message, *args)


def _business_log(message: str, *args: Any) -> None:
    """Пишет бизнес-событие в лог."""
    try:
        logger.log("BUSINESS", message, *args)
    except Exception:
        logger.info(message, *args)


def _debug_log(message: str, *args: Any) -> None:
    """Пишет отладочное сообщение в лог."""
    logger.debug(message, *args)




@dataclass
class ChecklistItemSchedule:
    """Структура расчета сроков по одному пункту чек-листа."""
    checklist_id: str
    item_id: str
    item_text: str
    planned_days: int
    due_date: date
    launch_type: str
    stage: Optional[int] = None


@dataclass(frozen=True)
class ChecklistItemMetadata:
    """Метаданные пункта чек-листа для планирования."""
    days: Optional[int]
    launch_type: str
    responsible: str


class ChecklistScheduler:
    """Планировщик сроков пунктов чек-листа и каскадных сдвигов."""

    def __init__(
        self,
        kaiten_client: KaitenClient,
        redis_runtime: Optional[RedisRuntime] = None,
        metadata_store: Optional[ChecklistMetadataStore] = None,
    ):
        """Инициализирует экземпляр класса."""
        self.kaiten_client = kaiten_client
        self.redis_runtime = redis_runtime or RedisRuntime(required=settings.redis_required)
        self.metadata_store = metadata_store or ChecklistMetadataStore(redis_runtime=self.redis_runtime)
        self._user_name_cache: Dict[str, str] = {}
        self._card_metadata_cache: Dict[str, Tuple[float, Dict[str, Dict[str, Any]]]] = {}
        self._card_metadata_cache_ttl_sec = 60.0
        self._card_snapshot_cache: Dict[str, Tuple[float, Optional[Dict[str, Any]]]] = {}
        self._card_snapshot_cache_ttl_sec = 2.0
        self._board_columns_cache: Dict[str, Tuple[float, List[Dict[str, Any]]]] = {}
        self._board_columns_cache_ttl_sec = 10.0
        self._missing_days_warn_cache: Dict[str, float] = {}
        self._missing_days_warn_ttl_sec = 300.0
        self._holiday_dates_cache: Set[date] = set()
        self._holiday_cache_ts: float = 0.0
        self._holiday_cache_ttl_sec = 3600.0
        self._calendar_query = QueryPG()
        self.calculation_service = ScheduleCalculationService()
        self.apply_service = ScheduleApplyService(self)
        self.state_service = SchedulingStateService(self)
        self.cascade_service = SchedulingCascadeService(self)
        self.cascade_debounce_service = SchedulingCascadeDebounceService(self)
        self.metadata_attachment_service = SchedulingMetadataAttachmentService(self)
        self._board_phase_cache: Dict[str, Dict[str, str]] = {}

    @staticmethod
    def _debug_log(message: str, *args: Any) -> None:
        """Проксирует отладочное сообщение в общий логгер."""
        _debug_log(message, *args)

    # =========================================================================
    # КЭШИРОВАНИЕ И ХЭЛПЕРЫ
    # =========================================================================

    @staticmethod
    def _new_cascade_context() -> Dict[str, Dict[str, Dict[str, Any]]]:
        """Создает контекст кешей для одного каскадного прохода."""
        return {"card_cache": {}, "parent_cache": {}}

    async def _get_card_stored_metadata(self, card_id: str) -> Dict[str, Dict[str, Any]]:
        """Возвращает сохраненные метаданные карточки."""
        return await self.metadata_attachment_service.get_card_stored_metadata(card_id)

    async def _attach_stored_metadata_to_card(
        self,
        card_id: str,
        card: Optional[Dict[str, Any]],
    ) -> Optional[Dict[str, Any]]:
        """Подмешивает сохраненные метаданные в структуру карточки."""
        return await self.metadata_attachment_service.attach_stored_metadata_to_card(card_id, card)

    def _card_may_need_stored_metadata(self, card: Dict[str, Any]) -> bool:
        """Проверяет, нужно ли догружать метаданные из хранилища."""
        return self.metadata_attachment_service.card_may_need_stored_metadata(card)

    async def _get_card_cached(
        self,
        card_id: str,
        cache_context: Optional[Dict[str, Dict[str, Dict[str, Any]]]] = None,
        parent_lookup: bool = False,
    ) -> Optional[Dict[str, Any]]:
        """Возвращает карточку с учетом локального кеша."""
        sid = str(card_id)
        if not sid:
            return None
        if cache_context is None:
            now_ts = time.time()
            cached = self._card_snapshot_cache.get(sid)
            if cached:
                cached_ts, cached_card = cached
                if (now_ts - cached_ts) <= self._card_snapshot_cache_ttl_sec:
                    return cached_card

            card = await self.kaiten_client.get_card(sid)
            if card:
                card = await self._attach_stored_metadata_to_card(sid, card)
            self._card_snapshot_cache[sid] = (now_ts, card)
            return card

        bucket = "parent_cache" if parent_lookup else "card_cache"
        bucket_cache = cache_context.setdefault(bucket, {})
        if sid in bucket_cache:
            return bucket_cache[sid]

        card = await self.kaiten_client.get_card(sid)
        if card:
            card = await self._attach_stored_metadata_to_card(sid, card)
            bucket_cache[sid] = card
        return card

    async def _get_board_columns_cached(self, board_id: str) -> List[Dict[str, Any]]:
        """Возвращает колонки доски с коротким TTL-кэшем."""
        sid = str(board_id or "").strip()
        if not sid:
            return []
        now_ts = time.time()
        cached = self._board_columns_cache.get(sid)
        if cached:
            cached_ts, cached_columns = cached
            if (now_ts - cached_ts) <= self._board_columns_cache_ttl_sec:
                return cached_columns
        board_info = await self.kaiten_client.get_board(sid)
        columns = board_info.get("columns", []) if board_info else []
        self._board_columns_cache[sid] = (now_ts, columns)
        return columns

    async def _drop_card_cache(self, card_id: str) -> None:
        """Сбрасывает кэш карточки после PATCH-мутаций."""
        sid = str(card_id or "").strip()
        if not sid:
            return
        self._card_snapshot_cache.pop(sid, None)

    async def _get_card_fresh(self, card_id: str) -> Optional[Dict[str, Any]]:
        """Возвращает свежий снимок карточки, обходя TTL-кэш."""
        sid = str(card_id or "").strip()
        if not sid:
            return None
        await self._drop_card_cache(sid)
        card = await self.kaiten_client.get_card(sid)
        if card:
            card = await self._attach_stored_metadata_to_card(sid, card)
        self._card_snapshot_cache[sid] = (time.time(), card)
        return card

    # =========================================================================
    # РАБОТА С ДАТАМИ
    # =========================================================================

    async def _refresh_holiday_dates_cache(self, force: bool = False) -> None:
        """Обновляет локальный кэш праздничных дат из БД календаря."""
        now_ts = time.time()
        if not force and (now_ts - self._holiday_cache_ts) <= self._holiday_cache_ttl_sec:
            return
        try:
            df = await ConnectionPG_methods.PG_dql(self._calendar_query.query_calendar)
            holidays: Set[date] = set()
            if not df.empty and "Дата" in df.columns:
                for raw in df["Дата"]:
                    parsed = self._parse_to_date(raw)
                    if parsed is not None:
                        holidays.add(parsed)
            self._holiday_dates_cache = holidays
            self.calculation_service.set_holiday_dates(holidays)
            self._holiday_cache_ts = now_ts
        except Exception as exc:
            logger.warning("⚠️ Не удалось обновить кэш праздников для scheduling_engine: {}", exc)
            # Если календарь временно недоступен, продолжаем расчет по выходным.
            self.calculation_service.set_holiday_dates(self._holiday_dates_cache)
            self._holiday_cache_ts = now_ts

    @staticmethod
    def _add_business_days(base: date, days: int) -> date:
        """Добавляет к дате рабочие дни."""
        return ScheduleCalculationService.add_business_days(base, days)

    @staticmethod
    def _shift_by_business_days(base: date, days: int) -> date:
        """Сдвигает дату на указанное число рабочих дней."""
        return ScheduleCalculationService.shift_by_business_days(base, days)

    @staticmethod
    def _business_days_overdue(planned: date, actual: date) -> int:
        """Считает просрочку в рабочих днях."""
        return ScheduleCalculationService.business_days_overdue(planned, actual)

    def _add_business_days_runtime(self, base: date, days: int) -> date:
        """Добавляет рабочие дни с учетом выходных и праздников."""
        return self.calculation_service.add_business_days(base, days, self.calculation_service._is_business_day)

    def _shift_by_business_days_runtime(self, base: date, days: int) -> date:
        """Сдвигает дату на рабочие дни с учетом календаря праздников."""
        return self.calculation_service.shift_by_business_days(base, days, self.calculation_service._is_business_day)

    def _business_days_overdue_runtime(self, planned: date, actual: date) -> int:
        """Считает просрочку в рабочих днях с учетом праздничного календаря."""
        return self.calculation_service.business_days_overdue(planned, actual, self.calculation_service._is_business_day)

    @staticmethod
    def _parse_to_date(value: Any) -> Optional[date]:
        """Преобразует значение в объект даты."""
        return ScheduleCalculationService.parse_to_date(value)

    @staticmethod
    def _format_shifted_timeline_date(raw_value: Any, new_date: date) -> str:
        """Форматирует новую дату для полей timeline."""
        return ScheduleCalculationService.format_shifted_timeline_date(raw_value, new_date)

    # =========================================================================
    # ИЗВЛЕЧЕНИЕ МЕТАДАННЫХ ПУНКТОВ
    # =========================================================================

    @staticmethod
    def _get_item_text(item: Dict[str, Any]) -> str:
        """Возвращает текст пункта чек-листа."""
        return (item.get("text") or item.get("title") or "").strip()

    @staticmethod
    def _log_item_text(item: Dict[str, Any], limit: int = 120) -> str:
        """Возвращает безопасный текст пункта для логов."""
        text = (item.get("text") or item.get("title") or "").strip()
        return text[:limit] if text else "unknown"

    @staticmethod
    def _to_non_negative_int(v: Any) -> Optional[int]:
        """Преобразует значение в неотрицательное целое число."""
        if v in (None, ""):
            return None
        try:
            return max(0, int(str(v).strip()))
        except (TypeError, ValueError):
            return None

    @staticmethod
    def _is_child_item(item: Dict[str, Any]) -> bool:
        """Проверяет дочерний пункт."""
        text = (item.get("text") or item.get("title") or "").strip()
        return bool(re.match(r"^\d+\.\d+", text))

    def _extract_item_metadata(self, item: Dict[str, Any]) -> ChecklistItemMetadata:
        """Извлекает пункт метаданные."""
        comment_meta = item.get("_npd_comment_meta")
        if isinstance(comment_meta, dict):
            days = self._to_non_negative_int(comment_meta.get("days"))
            launch = str(comment_meta.get("launch_type", "последовательно")).strip().lower() or "последовательно"
            resp = str(comment_meta.get("responsible", "")).strip()
            if days is not None or resp or launch:
                return ChecklistItemMetadata(days=days, launch_type=launch, responsible=resp)

        return ChecklistItemMetadata(days=None, launch_type="последовательно", responsible="")

    def _resolve_launch_mode(self, metadata: ChecklistItemMetadata) -> Tuple[str, Optional[int]]:
        """Определяет режим запуска этапа из метаданных."""
        raw = (metadata.launch_type or "").strip().lower()
        if raw == "параллельно":
            return ("parallel", None)
        if raw.isdigit():
            return ("stage", max(1, int(raw)))
        return ("sequential", None)

    # =========================================================================
    # ПОЛУЧЕНИЕ ПУНКТОВ ЧЕК-ЛИСТА
    # =========================================================================

    async def _get_top_level_items(self, card_id: str) -> List[Dict[str, Any]]:
        """Возвращает только верхнеуровневые пункты карточки."""
        card = await self._get_card_cached(card_id)
        if not card:
            return []
        flat_items: List[Dict[str, Any]] = []
        for checklist in card.get("checklists", []):
            checklist_id = str(checklist.get("id"))
            for item in checklist.get("items", []):
                if self._is_child_item(item):
                    continue
                item_copy = dict(item)
                item_copy["_checklist_id"] = checklist_id
                flat_items.append(item_copy)
        flat_items.sort(key=lambda x: x.get("sort_order", 0))
        return flat_items

    @staticmethod
    def _is_item_completed(item: Dict[str, Any]) -> bool:
        """Проверяет, завершен ли пункт чек-листа."""
        return bool(item.get("checked") or item.get("completed"))

    def _has_pending_completion_clamp_candidate(self, card: Optional[Dict[str, Any]]) -> bool:
        """Проверяет, есть ли завершенные пункты с future due для прижима к today."""
        if not card:
            return False
        today = datetime.now(timezone.utc).date()
        for checklist in card.get("checklists", []) or []:
            for item in checklist.get("items", []) or []:
                if not self._is_item_completed(item):
                    continue
                due = self._parse_to_date(item.get("due_date"))
                if due and due > today:
                    return True
        return False

    def _should_log_missing_days(self, item: Dict[str, Any]) -> bool:
        """Ограничивает повторную диагностику отсутствующего `days`."""
        item_id = str(item.get("id") or "").strip()
        key = item_id or self._get_item_text(item)
        if not key:
            return False
        now_ts = time.time()
        last_ts = self._missing_days_warn_cache.get(key)
        if last_ts is not None and (now_ts - last_ts) < self._missing_days_warn_ttl_sec:
            return False
        self._missing_days_warn_cache[key] = now_ts
        return True

    def _days_for_item(self, item: Dict[str, Any], metadata: Optional[ChecklistItemMetadata] = None) -> int:
        """Возвращает длительность пункта в рабочих днях."""
        if metadata and metadata.days is not None:
            return metadata.days
        if self._should_log_missing_days(item):
            item_text = self._get_item_text(item)
            item_id = str(item.get("id") or "").strip()
            logger.warning(
                "⚠️ В metadata (Redis/Postgres) нет поля `days` для пункта id={}."
                " Это не чтение из текста пункта; применяем fallback=0 дней. Пункт: {}",
                item_id or "unknown",
                item_text,
            )
        return 0

    # =========================================================================
    # РАСЧЁТ СРОКОВ ПО НОВОЙ ЛОГИКЕ
    # =========================================================================

    def _calculate_due_dates_by_launch_type(
        self,
        items: List[Dict[str, Any]],
        planned_start: date
    ) -> List[ChecklistItemSchedule]:
        """Рассчитывает даты пунктов с учетом типа запуска."""
        return self.calculation_service.calculate_due_dates_by_launch_type(
            items,
            planned_start,
            extract_item_metadata=self._extract_item_metadata,
            resolve_launch_mode=self._resolve_launch_mode,
            days_for_item=self._days_for_item,
            get_item_text=self._get_item_text,
            schedule_cls=ChecklistItemSchedule,
        )

    def _build_schedule_from_start(
        self,
        items: List[Dict[str, Any]],
        start_date: date
    ) -> List[ChecklistItemSchedule]:
        """Строит расписание от заданной стартовой даты."""
        return self.calculation_service.build_schedule_from_start(
            items,
            start_date,
            calculate_due_dates_by_launch_type=self._calculate_due_dates_by_launch_type,
        )

    async def _build_schedule_from_current_due_dates(self, card_id: str) -> List[ChecklistItemSchedule]:
        """Строит расписание, опираясь на текущие сроки пунктов."""
        await self._refresh_holiday_dates_cache()
        items = await self._get_top_level_items(card_id)
        if not items:
            return []

        start_date = await self._resolve_card_start_date(card_id)
        calculated = self._calculate_due_dates_by_launch_type(items, start_date)
        by_id = {c.item_id: c for c in calculated}

        result: List[ChecklistItemSchedule] = []
        for item in items:
            item_id = str(item.get("id"))
            existing_due = self._parse_to_date(item.get("due_date"))
            if existing_due:
                meta = self._extract_item_metadata(item)
                kind, stage = self._resolve_launch_mode(meta)
                result.append(ChecklistItemSchedule(
                    checklist_id=str(item.get("_checklist_id")),
                    item_id=item_id,
                    item_text=self._get_item_text(item),
                    # `_calculate_due_dates_by_launch_type` уже зафиксировал/залогировал
                    # отсутствующий metadata; повторно не дублируем warning+alert.
                    planned_days=meta.days if (meta and meta.days is not None) else 0,
                    due_date=existing_due,
                    launch_type=kind,
                    stage=stage,
                ))
            else:
                if item_id in by_id:
                    result.append(by_id[item_id])
                else:
                    meta = self._extract_item_metadata(item)
                    result.append(ChecklistItemSchedule(
                        checklist_id=str(item.get("_checklist_id")),
                        item_id=item_id,
                        item_text=self._get_item_text(item),
                        # Повторная диагностика не нужна: предупреждение уже было
                        # на этапе первоначального расчета расписания.
                        planned_days=meta.days if (meta and meta.days is not None) else 0,
                        due_date=start_date,
                        launch_type="sequential",
                        stage=None,
                    ))
        return result

    # =========================================================================
    # ПРИМЕНЕНИЕ И СИНХРОНИЗАЦИЯ
    # =========================================================================

    async def _apply_schedule(
        self,
        card_id: str,
        schedule: List[ChecklistItemSchedule],
        *,
        cascade_queue_shift: bool = False,
    ) -> Dict[str, Any]:
        """Применяет рассчитанное расписание к карточке."""
        return await self.apply_service.apply_schedule(
            card_id,
            schedule,
            cascade_queue_shift=cascade_queue_shift,
        )

    async def _sync_card_due_date(
        self,
        card_id: str,
        schedule: List[ChecklistItemSchedule],
        *,
        cascade_queue_shift: bool = False,
    ) -> None:
        """Синхронизирует общий срок карточки по пунктам."""
        await self.apply_service.sync_card_due_date(
            card_id,
            schedule,
            cascade_queue_shift=cascade_queue_shift,
        )

    async def _resolve_card_start_date(self, card_id: str) -> date:
        """Определяет стартовую дату карточки для расчета."""
        card = await self._get_card_cached(card_id)
        if card:
            ps = self._parse_to_date(card.get("planned_start"))
            if ps:
                return ps
        return datetime.now(timezone.utc).date()

    # =========================================================================
    # ПЕРЕСЧЁТ ПРИ СТАРТЕ / ПЕРЕНОСЕ
    # =========================================================================

    async def recalculate_from_card_start(self, card_id: str, start_date: date) -> bool:
        """Полностью пересчитывает сроки от даты старта карточки."""
        await self._refresh_holiday_dates_cache()
        _process_log(
            "Process|ChecklistDateRecalcStarted|card_id={}|start_date={}",
            card_id,
            start_date.isoformat(),
        )
        items = await self._get_top_level_items(card_id)
        if not items:
            _process_log("Process|ChecklistDateRecalcSkippedNoItems|card_id={}", card_id)
            return False
        schedule = self._build_schedule_from_start(items, start_date)
        applied = await self._apply_schedule(card_id, schedule)
        if applied["updated"] == 0:
            await self._sync_card_due_date(card_id, schedule)
            await self._record_scheduling_state_after_mutation(card_id)
            _process_log("Process|ChecklistDateRecalcNoUpdates|card_id={}", card_id)
            return False
        await self._sync_card_due_date(card_id, schedule)
        await self._record_scheduling_state_after_mutation(card_id)
        logger.info(
            "✅ Сроки карточки {} пересчитаны: {}/{} пунктов, старт {}",
            card_id,
            max(0, int(applied.get("updated") or 0)),
            len(schedule),
            start_date.isoformat(),
        )
        return True

    # =========================================================================
    # СДВИГ ПОСЛЕДУЮЩИХ ПУНКТОВ (ПРОСРОЧКА)
    # =========================================================================

    async def _shift_subsequent_items_by_business_days(
        self, card_id: str, anchor_item_id: str, business_days: int
    ) -> bool:
        """Сдвигает следующие незавершенные пункты на просрочку."""
        if business_days == 0:
            return True

        items = await self._get_top_level_items(card_id)
        if not items:
            return False

        anchor_index = next(
            (i for i, item in enumerate(items) if str(item.get("id")) == str(anchor_item_id)),
            -1
        )
        if anchor_index == -1:
            return False
        anchor_item = items[anchor_index]
        anchor_kind, anchor_stage = self._resolve_launch_mode(self._extract_item_metadata(anchor_item))

        schedule = await self._build_schedule_from_current_due_dates(card_id)
        if not schedule:
            return False

        by_item_id = {entry.item_id: entry for entry in schedule}
        entries_to_apply: List[ChecklistItemSchedule] = []
        floor_today = datetime.now(timezone.utc).date() if business_days < 0 else None

        for item in items[anchor_index + 1:]:
            if self._is_item_completed(item):
                continue
            item_kind, item_stage = self._resolve_launch_mode(self._extract_item_metadata(item))
            # Для stage-этапов двигаем только более поздние этапы.
            # Пункты того же stage должны оставаться синхронными внутри этапа.
            if anchor_kind == "stage":
                if item_kind == "stage" and item_stage is not None and anchor_stage is not None and item_stage <= anchor_stage:
                    continue
                if item_kind == "parallel":
                    continue
            entry = by_item_id.get(str(item.get("id")))
            if not entry:
                continue
            shifted_due = self._shift_by_business_days_runtime(entry.due_date, business_days)
            if floor_today is not None and shifted_due < floor_today:
                shifted_due = floor_today
            entry.due_date = shifted_due
            entries_to_apply.append(entry)

        if not entries_to_apply:
            return True

        applied = await self._apply_schedule(card_id, entries_to_apply)
        if applied["updated"] == 0:
            return False

        await self._sync_card_due_date(card_id, list(by_item_id.values()))
        _debug_log(
            "Business|СдвигПоследующихПунктов|карточка={}|опорный_пункт={}|сдвиг_дней={}|сдвинуто={}",
            card_id, anchor_item_id, business_days, max(0, applied["updated"])
        )
        return True

    async def _rebuild_local_schedule_after_early_completion(
        self,
        card_id: str,
        fixed_due_by_item_id: Optional[Dict[str, date]] = None,
    ) -> bool:
        """Пересобирает локальное расписание по stage, нормализуя completed future due к today."""
        await self._refresh_holiday_dates_cache()
        card = await self._get_card_fresh(card_id)
        if not card:
            return False

        items: List[Dict[str, Any]] = []
        completed_due_by_item_id: Dict[str, date] = dict(fixed_due_by_item_id or {})
        today = datetime.now(timezone.utc).date()
        normalized_completed_count = 0
        skipped_child_items: List[Dict[str, str]] = []
        for checklist in card.get("checklists", []) or []:
            checklist_id = str(checklist.get("id"))
            for item in checklist.get("items", []) or []:
                if self._is_child_item(item):
                    skipped_child_items.append(
                        {
                            "id": str(item.get("id") or ""),
                            "text": self._log_item_text(item),
                        }
                    )
                    continue
                item_copy = dict(item)
                item_copy["_checklist_id"] = checklist_id
                items.append(item_copy)
                if self._is_item_completed(item_copy):
                    parsed_due = self._parse_to_date(item_copy.get("due_date"))
                    if parsed_due:
                        frozen_due = parsed_due
                        if parsed_due > today:
                            frozen_due = today
                            normalized_completed_count += 1
                        completed_due_by_item_id[str(item_copy.get("id"))] = frozen_due

        if not items:
            return False

        def _build_schedule_with_frozen_completed(
            ordered_items: List[Dict[str, Any]],
            start: date,
            frozen_due_by_item_id: Dict[str, date],
            due_floor: date,
        ) -> List[ChecklistItemSchedule]:
            """Строит stage-расписание с учетом frozen due у completed пунктов."""
            parallel_items: List[Dict[str, Any]] = []
            stage_items: Dict[int, List[Dict[str, Any]]] = {}
            sequential_items: List[Dict[str, Any]] = []

            for item in ordered_items:
                meta = self._extract_item_metadata(item)
                kind, stage = self._resolve_launch_mode(meta)
                if kind == "parallel":
                    parallel_items.append(item)
                elif kind == "stage" and stage is not None:
                    stage_items.setdefault(stage, []).append(item)
                else:
                    sequential_items.append(item)

            out: List[ChecklistItemSchedule] = []
            max_due_by_stage: Dict[int, date] = {}

            max_parallel_due = start
            for item in parallel_items:
                meta = self._extract_item_metadata(item)
                item_id = str(item.get("id"))
                frozen = frozen_due_by_item_id.get(item_id)
                due = frozen or self._add_business_days(start, self._days_for_item(item, meta))
                if due < due_floor and frozen is None:
                    due = due_floor
                out.append(
                    ChecklistItemSchedule(
                        checklist_id=str(item.get("_checklist_id")),
                        item_id=item_id,
                        item_text=self._get_item_text(item),
                        planned_days=self._days_for_item(item, meta),
                        due_date=due,
                        launch_type="parallel",
                        stage=None,
                    )
                )
                if due > max_parallel_due:
                    max_parallel_due = due

            for stage in sorted(stage_items.keys()):
                base_date = max(start, max_parallel_due) if stage == 1 else max_due_by_stage.get(stage - 1, start)
                max_stage_due = base_date
                for item in stage_items[stage]:
                    meta = self._extract_item_metadata(item)
                    item_id = str(item.get("id"))
                    frozen = frozen_due_by_item_id.get(item_id)
                    due = frozen or self._add_business_days(base_date, self._days_for_item(item, meta))
                    if due < due_floor and frozen is None:
                        due = due_floor
                    out.append(
                        ChecklistItemSchedule(
                            checklist_id=str(item.get("_checklist_id")),
                            item_id=item_id,
                            item_text=self._get_item_text(item),
                            planned_days=self._days_for_item(item, meta),
                            due_date=due,
                            launch_type="stage",
                            stage=stage,
                        )
                    )
                    if due > max_stage_due:
                        max_stage_due = due
                max_due_by_stage[stage] = max_stage_due

            last_stage = max(stage_items.keys()) if stage_items else 0
            last_max_due = max_due_by_stage.get(last_stage, start)
            if parallel_items:
                last_max_due = max(last_max_due, max_parallel_due)

            for item in sequential_items:
                meta = self._extract_item_metadata(item)
                item_id = str(item.get("id"))
                frozen = frozen_due_by_item_id.get(item_id)
                due = frozen or self._add_business_days(last_max_due, self._days_for_item(item, meta))
                if due < due_floor and frozen is None:
                    due = due_floor
                out.append(
                    ChecklistItemSchedule(
                        checklist_id=str(item.get("_checklist_id")),
                        item_id=item_id,
                        item_text=self._get_item_text(item),
                        planned_days=self._days_for_item(item, meta),
                        due_date=due,
                        launch_type="sequential",
                        stage=None,
                    )
                )
                last_max_due = due

            return out

        items.sort(key=lambda x: x.get("sort_order", 0))
        start_date = await self._resolve_card_start_date(card_id)
        floor_today = today
        final_schedule = _build_schedule_with_frozen_completed(
            items,
            start_date,
            completed_due_by_item_id,
            floor_today,
        )

        applied = await self._apply_schedule(card_id, final_schedule)
        await self._sync_card_due_date(card_id, final_schedule)
        await self._record_scheduling_state_after_mutation(card_id)
        _process_log(
            "Process|ChecklistLocalStageRebuildApplied|card_id={}|updated={}|items={}|normalized_completed={}",
            card_id,
            max(0, int(applied.get("updated") or 0)),
            len(final_schedule),
            normalized_completed_count,
        )
        return True

    # =========================================================================
    # КАСКАДНОЕ РАСПРОСТРАНЕНИЕ
    # =========================================================================

    async def _is_card_in_queue_phase(
        self,
        card_id: str,
        cache_context: Optional[Dict[str, Dict[str, Dict[str, Any]]]] = None,
    ) -> bool:
        """True, если карточка в колонке «Очередь» (или backlog из настроек)."""
        card = await self._get_card_cached(card_id, cache_context=cache_context)
        if not card:
            return False
        phase = await resolve_card_phase(
            card,
            get_board=self.kaiten_client.get_board,
            cache=self._board_phase_cache,
        )
        return phase == PHASE_QUEUE

    async def _resolve_predecessor_end_date(
        self,
        predecessor_id: str,
        cache_context: Optional[Dict[str, Dict[str, Dict[str, Any]]]] = None,
    ) -> Optional[date]:
        """Конечная дата предшественника: planned_end, иначе due_date карточки."""
        card = await self._get_card_cached(predecessor_id, cache_context=cache_context)
        if not card:
            return None
        end = self._parse_to_date(card.get("planned_end")) or self._parse_to_date(card.get("due_date"))
        if not end:
            schedule = await self._build_schedule_from_current_due_dates(predecessor_id)
            if schedule:
                end = max(entry.due_date for entry in schedule)
        if not end:
            return None
        if self._is_card_fully_completed(card):
            today = datetime.now(timezone.utc).date()
            if end > today:
                end = today
        return end

    async def _recalculate_queue_card_from_date(
        self,
        card_id: str,
        start_date: date,
        cache_context: Optional[Dict[str, Dict[str, Dict[str, Any]]]] = None,
    ) -> bool:
        """Пересчитывает сроки карточки в очереди от даты окончания предшественника."""
        await self._refresh_holiday_dates_cache()
        card = await self._get_card_cached(card_id, cache_context=cache_context)
        if not card or self._is_card_fully_completed(card):
            return False

        items: List[Dict[str, Any]] = []
        for checklist in card.get("checklists", []) or []:
            checklist_id = str(checklist.get("id"))
            for item in checklist.get("items", []) or []:
                if self._is_child_item(item):
                    continue
                item_copy = dict(item)
                item_copy["_checklist_id"] = checklist_id
                items.append(item_copy)
        items.sort(key=lambda x: x.get("sort_order", 0))
        if not items or not any(not self._is_item_completed(i) for i in items):
            return False

        schedule = self._build_schedule_from_start(items, start_date)
        to_apply: List[ChecklistItemSchedule] = []
        final_schedule: List[ChecklistItemSchedule] = []
        for entry in schedule:
            item = next((i for i in items if str(i.get("id")) == entry.item_id), None)
            if item and self._is_item_completed(item):
                existing_due = self._parse_to_date(item.get("due_date"))
                if existing_due:
                    entry = ChecklistItemSchedule(
                        checklist_id=entry.checklist_id,
                        item_id=entry.item_id,
                        item_text=entry.item_text,
                        planned_days=entry.planned_days,
                        due_date=existing_due,
                        launch_type=entry.launch_type,
                        stage=entry.stage,
                    )
                final_schedule.append(entry)
                continue
            final_schedule.append(entry)
            to_apply.append(entry)

        if not to_apply:
            return False

        applied = await self._apply_schedule(card_id, to_apply, cascade_queue_shift=True)
        if applied["updated"] == 0 and int(applied.get("attempted") or 0) > 0:
            return False

        await self.kaiten_client.update_card(
            card_id,
            {"planned_start": start_date.isoformat(), "notify": False},
        )
        await self._sync_card_due_date(card_id, final_schedule, cascade_queue_shift=True)
        await self._drop_card_cache(card_id)
        if cache_context:
            card_cache = cache_context.get("card_cache")
            if isinstance(card_cache, dict):
                card_cache.pop(str(card_id), None)
        await self._record_scheduling_state_after_mutation(card_id)
        return True

    async def _propagate_queue_recalc_to_successors(
        self,
        predecessor_id: str,
        visited: Set[str],
        stats: Optional[Dict[str, List[str]]] = None,
        cache_context: Optional[Dict[str, Dict[str, Dict[str, Any]]]] = None,
        *,
        only_successor_id: Optional[str] = None,
    ) -> Dict[str, List[str]]:
        """Пересчитывает карточки в очереди от конечной даты предшественника."""
        if stats is None:
            stats = {
                "shifted_targets": [],
                "deferred_targets": [],
                "skipped_completed_targets": [],
                "skipped_non_queue_targets": [],
            }
        if predecessor_id in visited:
            return stats
        visited.add(predecessor_id)

        end_date = await self._resolve_predecessor_end_date(predecessor_id, cache_context=cache_context)
        if not end_date:
            return stats

        card = await self._get_card_cached(predecessor_id, cache_context=cache_context)
        if not card:
            return stats

        successor_ids = await self._extract_successor_ids(card, predecessor_id, cache_context=cache_context)
        if only_successor_id:
            hop = str(only_successor_id).strip()
            successor_ids = [sid for sid in successor_ids if str(sid) == hop]
        if not successor_ids:
            return stats

        for sid in successor_ids:
            if sid in visited:
                continue
            if not await self._is_card_in_queue_phase(sid, cache_context=cache_context):
                stats.setdefault("skipped_non_queue_targets", []).append(sid)
                # Карточку в работе/готово не пересчитываем, но для очереди ниже
                # используем её planned_end как опорную дату предшественника.
                await self._propagate_queue_recalc_to_successors(
                    sid,
                    visited,
                    stats,
                    cache_context,
                )
                continue
            with self.redis_runtime.card_lock(sid, scope="scheduling-cascade-target") as acquired:
                if not acquired:
                    stats["deferred_targets"].append(sid)
                    continue
                scard = await self._get_card_cached(sid, cache_context=cache_context)
                if scard and self._is_card_fully_completed(scard):
                    stats["skipped_completed_targets"].append(sid)
                    continue
                recalculated = await self._recalculate_queue_card_from_date(
                    sid,
                    end_date,
                    cache_context,
                )
            if not recalculated:
                stats["skipped_completed_targets"].append(sid)
                continue
            stats["shifted_targets"].append(sid)
            await self._propagate_queue_recalc_to_successors(
                sid,
                visited,
                stats,
                cache_context,
                only_successor_id=None,
            )
        return stats

    async def _execute_debounced_global_cascade(
        self,
        anchor_card_id: str,
        *,
        entry_hop_id: Optional[str],
        chain_root: str,
        branch_key: str,
    ) -> Dict[str, Any]:
        """Один flush глобального каскада для ветки (пересчёт от end date якоря)."""
        anchor = str(anchor_card_id or "").strip()
        if not anchor:
            return {"executed": False, "reason": "empty_anchor"}

        end_date = await self._resolve_predecessor_end_date(anchor)
        if not end_date:
            _process_log(
                "Process|CascadeDebounceSkipped|chain_root={}|branch={}|anchor={}|reason=no_end_date",
                chain_root,
                branch_key,
                anchor,
            )
            return {"executed": False, "reason": "no_end_date", "anchor_card_id": anchor}

        logger.info(
            "↪️ Глобальный каскад (flush): якорь {}, ветка {}, hop={}, от даты {}",
            anchor,
            branch_key,
            entry_hop_id or "all",
            end_date.isoformat(),
        )

        with self.redis_runtime.card_lock(
            anchor,
            scope="scheduling-cascade-root",
            blocking_timeout_sec=settings.redis_scheduling_lock_blocking_timeout_sec,
        ) as acquired:
            if not acquired:
                return {"executed": False, "reason": "cascade_root_lock_busy", "anchor_card_id": anchor}

            cascade_context = self._new_cascade_context()
            cascade_stats = await self._propagate_queue_recalc_to_successors(
                anchor,
                visited=set(),
                cache_context=cascade_context,
                only_successor_id=entry_hop_id,
            )
            await self._record_scheduling_state_after_mutation(anchor)

        shifted = len(cascade_stats.get("shifted_targets") or [])
        if shifted:
            logger.info(
                "↪️ Debounce-каскад: якорь {}, пересчитано карточек в очереди {}",
                anchor,
                shifted,
            )
        _process_log(
            "Process|CascadeDebounceExecuted|chain_root={}|branch={}|anchor={}|hop={}|end_date={}|recalculated={}|skipped_non_queue={}",
            chain_root,
            branch_key,
            anchor,
            entry_hop_id or "all",
            end_date.isoformat(),
            shifted,
            len(cascade_stats.get("skipped_non_queue_targets") or []),
        )
        return {
            "executed": True,
            "anchor_card_id": anchor,
            "branch_key": branch_key,
            "predecessor_end_date": end_date.isoformat(),
            "cascade_stats": cascade_stats,
        }

    async def _run_global_cascade_after_card_completed(
        self,
        card_id: str,
        business_days: int,
        cache_context: Optional[Dict[str, Dict[str, Dict[str, Any]]]] = None,
    ) -> Dict[str, Any]:
        """Глобальный каскад: debounce по веткам или немедленный пересчёт очереди."""
        cid = str(card_id or "").strip()
        if self.cascade_debounce_service.is_enabled():
            logger.info("↪️ Глобальный каскад: карточка {}, режим=debounce", cid)
            schedule_result = await self.cascade_debounce_service.schedule_for_completed_card(cid)
            if schedule_result.get("scheduled"):
                logger.info(
                    "↪️ Глобальный каскад отложен: карточка {}, chain_root={}, через {} сек",
                    cid,
                    schedule_result.get("chain_root"),
                    self.cascade_debounce_service.debounce_sec,
                )
            else:
                logger.info(
                    "↪️ Глобальный каскад не запланирован: карточка {}, причина={}",
                    cid,
                    schedule_result.get("reason") or "unknown",
                )
            await self.cascade_debounce_service.flush_due_branches(limit=16)
            return {
                "action": "global_cascade_debounced",
                "card_id": cid,
                "scheduled": schedule_result.get("scheduled"),
                "chain_root": schedule_result.get("chain_root"),
            }

        logger.info("↪️ Глобальный каскад: карточка {}, режим=немедленно", cid)
        cascade_stats = await self._propagate_queue_recalc_to_successors(
            cid,
            visited=set(),
            cache_context=cache_context or self._new_cascade_context(),
            only_successor_id=None,
        )
        return {"action": "global_cascade_immediate", "card_id": cid, "cascade_stats": cascade_stats}

    async def _propagate_delay_to_successors(
        self,
        card_id: str,
        business_days: int,
        visited: Set[str],
        stats: Optional[Dict[str, List[str]]] = None,
        cache_context: Optional[Dict[str, Dict[str, Dict[str, Any]]]] = None,
        *,
        only_successor_id: Optional[str] = None,
        queue_only: bool = True,
    ) -> Dict[str, List[str]]:
        """Каскад в очередь: пересчёт от end date предшественника (business_days игнорируется)."""
        if queue_only:
            return await self._propagate_queue_recalc_to_successors(
                card_id,
                visited,
                stats,
                cache_context,
                only_successor_id=only_successor_id,
            )
        if stats is None:
            stats = {"shifted_targets": [], "deferred_targets": [], "skipped_completed_targets": []}
        if business_days == 0 or card_id in visited:
            return stats
        visited.add(card_id)

        card = await self._get_card_cached(card_id, cache_context=cache_context)
        if not card or self._is_card_fully_completed(card):
            return stats

        successor_ids = await self._extract_successor_ids(card, card_id, cache_context=cache_context)
        if not successor_ids:
            return stats

        for sid in successor_ids:
            if sid in visited:
                continue
            with self.redis_runtime.card_lock(sid, scope="scheduling-cascade-target") as acquired:
                if not acquired:
                    stats["deferred_targets"].append(sid)
                    continue
                scard = await self._get_card_cached(sid, cache_context=cache_context)
                if scard and self._is_card_fully_completed(scard):
                    stats["skipped_completed_targets"].append(sid)
                    continue
                shifted = await self._shift_entire_card_by_business_days(sid, business_days, cache_context)
            if not shifted:
                stats["skipped_completed_targets"].append(sid)
                continue
            stats["shifted_targets"].append(sid)
            await self._propagate_delay_to_successors(
                sid, business_days, visited, stats, cache_context, queue_only=False
            )
        return stats

    async def _extract_successor_ids(
        self,
        card: Dict[str, Any],
        current_card_id: str,
        cache_context: Optional[Dict[str, Dict[str, Dict[str, Any]]]] = None,
    ) -> List[str]:
        """Возвращает идентификаторы карточек-последователей."""
        return await self.cascade_service.extract_successor_ids(
            card=card,
            current_card_id=current_card_id,
            cache_context=cache_context,
        )

    async def _shift_entire_card_by_business_days(
        self,
        card_id: str,
        business_days: int,
        cache_context: Optional[Dict[str, Dict[str, Dict[str, Any]]]] = None,
    ) -> bool:
        """Сдвигает сроки всей карточки на заданное число дней."""
        if business_days == 0:
            return False

        card = await self._get_card_cached(card_id, cache_context=cache_context)
        if not card or self._is_card_fully_completed(card):
            return False

        old_ps = self._parse_to_date(card.get("planned_start"))
        old_due = self._parse_to_date(card.get("due_date"))
        old_pe_raw = card.get("planned_end")
        old_pe = self._parse_to_date(old_pe_raw)

        items = await self._get_top_level_items(card_id)
        if not items:
            return False
        if not any(not self._is_item_completed(i) for i in items):
            return False

        schedule = await self._build_schedule_from_current_due_dates(card_id)
        if not schedule:
            return False

        completed = {str(i.get("id")): self._is_item_completed(i) for i in items}

        # 1. СНАЧАЛА сдвигаем due_date пунктов
        shifted_all: List[ChecklistItemSchedule] = []
        to_apply: List[ChecklistItemSchedule] = []
        floor_today = datetime.now(timezone.utc).date() if business_days < 0 else None

        for e in schedule:
            if completed.get(e.item_id, False):
                shifted_all.append(e)
                continue
            new_due = self._shift_by_business_days_runtime(e.due_date, business_days)
            if floor_today is not None and new_due < floor_today:
                new_due = floor_today
            shifted = ChecklistItemSchedule(
                checklist_id=e.checklist_id,
                item_id=e.item_id,
                item_text=e.item_text,
                planned_days=e.planned_days,
                due_date=new_due,
                launch_type=e.launch_type,
                stage=e.stage,
            )
            shifted_all.append(shifted)
            to_apply.append(shifted)

        if not to_apply:
            await self._record_scheduling_state_after_mutation(card_id)
            return False

        applied = await self._apply_schedule(card_id, to_apply)
        if applied["updated"] == 0:
            return False

        # 2. ПОТОМ вычисляем новый planned_start
        new_ps: Optional[date] = None
        new_pe: Optional[date] = None
        if old_ps:
            # Если planned_start был — просто сдвигаем
            new_ps = self._shift_by_business_days_runtime(old_ps, business_days)
        elif old_due:
            # Если planned_start не было — вычисляем от НОВОГО due_date
            # Находим минимальный due_date среди незавершённых пунктов
            uncompleted_dues = [
                e.due_date for e in shifted_all 
                if not completed.get(e.item_id, False)
            ]
            if uncompleted_dues:
                min_due = min(uncompleted_dues)
                # planned_start = минимальный due_date минус длительность самого короткого незавершённого пункта
                # Но проще — взять минимальный due_date и отнять planned_days первого незавершённого пункта
                first_uncompleted = next(
                    (e for e in shifted_all if not completed.get(e.item_id, False)),
                    None
                )
                if first_uncompleted:
                    new_ps = self._shift_by_business_days_runtime(min_due, -first_uncompleted.planned_days)
                    _debug_log(
                        "Business|CascadeCalculatedPlannedStart|card={}|min_due={}|days={}|new_ps={}",
                        card_id, min_due.isoformat(), first_uncompleted.planned_days, new_ps.isoformat()
                    )

        if new_ps:
            # Убеждаемся, что planned_start <= due_date
            final_due = max(e.due_date for e in shifted_all)
            if new_ps > final_due:
                _debug_log(
                    "Business|CascadePlannedStartAfterDue|card={}|new_ps={}|final_due={}|fixing",
                    card_id, new_ps.isoformat(), final_due.isoformat()
                )
                new_ps = final_due
            
            await self.kaiten_client.update_card(
                card_id,
                {"planned_start": new_ps.isoformat(), "notify": False}
            )
            _debug_log(
                "Business|CascadeShiftedPlannedStart|card={}|old={}|new={}|shift={}",
                card_id, 
                old_ps.isoformat() if old_ps else "none", 
                new_ps.isoformat(), 
                business_days
            )
        if old_pe:
            new_pe = self._shift_by_business_days_runtime(old_pe, business_days)
            await self.kaiten_client.update_card(
                card_id,
                {"planned_end": self._format_shifted_timeline_date(old_pe_raw, new_pe), "notify": False}
            )

        # 3. Синхронизируем due_date карточки
        await self._sync_card_due_date(card_id, shifted_all)
        await self._record_scheduling_state_after_mutation(card_id)

        final_due = max(e.due_date for e in shifted_all)
        _debug_log(
            "Business|CascadeShiftTimeline|card={}|ps: {}->{}|pe: {}->{}|due: {}->{}",
            card_id,
            old_ps.isoformat() if old_ps else "none",
            new_ps.isoformat() if new_ps else "none",
            old_pe.isoformat() if old_pe else "none",
            new_pe.isoformat() if new_pe else "none",
            old_due.isoformat() if old_due else "none",
            final_due.isoformat(),
        )
        return True

    def _is_card_fully_completed(self, card: Dict[str, Any]) -> bool:
        """Проверяет, что все top-level пункты реально завершены (родитель с подпунктами не считается)."""
        from microservices.npd_domain_engine.checklist_engine import checklist_item_utils as item_utils

        return item_utils.is_card_top_level_checklist_complete(card)

    # =========================================================================
    # ВАЛИДАЦИЯ ПОРЯДКА (STAGE)
    # =========================================================================

    async def _validate_completion_order(self, card_id: str, item_id: str) -> Dict[str, Any]:
        """Проверяет порядок завершения этапов по бизнес-правилам."""
        card = await self._get_card_cached(card_id)
        if not card:
            return {"allowed": True, "blocked_by": []}
        target = self._find_item_by_id(card, item_id)
        if not target:
            return {"allowed": True, "blocked_by": []}
        meta = self._extract_item_metadata(target)
        kind, stage = self._resolve_launch_mode(meta)
        if kind != "stage" or stage is None:
            return {"allowed": True, "blocked_by": []}

        blocked: List[str] = []
        blocked_details: List[Dict[str, Any]] = []
        for cl in card.get("checklists", []):
            for item in cl.get("items", []):
                if str(item.get("id")) == str(item_id):
                    continue
                m = self._extract_item_metadata(item)
                k, s = self._resolve_launch_mode(m)
                item_checked = bool(item.get("checked") or item.get("completed"))
                if item_checked:
                    continue
                if k == "stage" and s is not None and s < stage:
                    blocked.append(f"{self._get_item_text(item)} [stage {s}]")
                    blocked_details.append(
                        {
                            "id": str(item.get("id") or ""),
                            "title": self._get_item_text(item)[:160],
                            "kind": k,
                            "stage": s,
                            "checked": item_checked,
                            "sort_order": int(item.get("sort_order") or 0),
                        }
                    )
                    continue
                if k == "parallel":
                    blocked.append(f"{self._get_item_text(item)} [parallel]")
                    blocked_details.append(
                        {
                            "id": str(item.get("id") or ""),
                            "title": self._get_item_text(item)[:160],
                            "kind": k,
                            "stage": s,
                            "checked": item_checked,
                            "sort_order": int(item.get("sort_order") or 0),
                        }
                    )
                    continue
                # sequential не является глобальным блокером для stage-ветки:
                # порядок stage контролируем только lower-stage и parallel.
        return {"allowed": len(blocked) == 0, "blocked_by": blocked}

    async def _rollback_item_completion(self, card_id: str, item_id: str) -> None:
        """Снимает отметку о завершении у пункта."""
        found = await self._find_item_with_checklist(card_id, item_id)
        if not found:
            return
        endpoint = f"/cards/{card_id}/checklists/{found['checklist_id']}/items/{item_id}"
        await self.kaiten_client._make_request(
            "PATCH", endpoint,
            {"checked": False, "completed": False, "notify": False}
        )

    async def _patch_today_due_for_completed_item_without_due(self, card_id: str, item_id: str) -> bool:
        """Если пункт отмечен выполненным, но без due_date — выставляет today (fallback goals_done вне «В работе»)."""
        found = await self._find_item_with_checklist(card_id, item_id)
        if not found:
            return False
        if not self._is_item_completed(found):
            return False
        if self._parse_to_date(found.get("due_date")):
            return False
        today = datetime.now(timezone.utc).date()
        endpoint = f"/cards/{card_id}/checklists/{found['checklist_id']}/items/{item_id}"
        res = await self.kaiten_client._make_request(
            "PATCH",
            endpoint,
            {"due_date": today.isoformat(), "notify": False},
        )
        if res is None:
            return False
        _process_log(
            "Process|ChecklistDueDateFilledForCompletedItemMissingDue|card_id={}|item_id={}|item_text={}|due={}",
            card_id,
            item_id,
            self._log_item_text(found),
            today.isoformat(),
        )
        await self._record_scheduling_state_after_mutation(card_id)
        return True

    async def _clamp_completed_item_due_to_today_if_early(self, card_id: str, item_id: str) -> Optional[date]:
        """При раннем завершении прижимает срок пункта к сегодняшней дате и возвращает исходный due_date."""
        found = await self._find_item_with_checklist(card_id, item_id)
        if not found:
            return None
        due = self._parse_to_date(found.get("due_date"))
        if not due:
            return None
        today = datetime.now(timezone.utc).date()
        if due <= today:
            return None
        endpoint = f"/cards/{card_id}/checklists/{found['checklist_id']}/items/{item_id}"
        res = await self.kaiten_client._make_request(
            "PATCH",
            endpoint,
            {"due_date": today.isoformat(), "notify": False},
        )
        if res is None:
            return None
        _process_log(
            "Process|ChecklistDueDateClampedToToday|card_id={}|item_id={}|item_text={}|old_due={}|new_due={}",
            card_id,
            item_id,
            self._log_item_text(found),
            due.isoformat(),
            today.isoformat(),
        )
        return due

    # =========================================================================
    # ОБРАБОТЧИКИ ВЕБХУКОВ
    # =========================================================================

    async def handle_card_update(self, payload: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """Выполняет обработку webhook-события изменения карточки."""
        from core.utils.board_resolver import resolve_actual_board_id
        await self._refresh_holiday_dates_cache()

        data = payload.get("data", {})
        old_data = data.get("old", {})
        changes = data.get("changes", {})
        card_id = old_data.get("id")
        if not card_id:
            return None
            
        moved_to_work = False
        new_column_id = str(changes.get("column_id") or "")
        old_column_id = str(old_data.get("column_id") or "")
        current_card = await self._get_card_cached(str(card_id))
        current_column_id = str((current_card or {}).get("column_id") or "")

        if (
            new_column_id
            and new_column_id != old_column_id
            and str(new_column_id) != str(settings.work_column_id)
        ):
            board_id = await resolve_actual_board_id(str(card_id), payload, self.kaiten_client)
            board_columns = await self._get_board_columns_cached(str(board_id)) if board_id else []
            if board_columns:
                for column in board_columns:
                    col_id = str(column.get("id"))
                    col_title = column.get("title", "").lower()
                    if ('работе' in col_title or 'work' in col_title) and new_column_id == col_id:
                        moved_to_work = True
                        break
        if not moved_to_work and new_column_id and new_column_id != old_column_id:
            moved_to_work = str(new_column_id) == str(settings.work_column_id)

        planned_start_changed = "planned_start" in changes
        is_currently_in_work = (not current_column_id) or (current_column_id == str(settings.work_column_id))

        if not moved_to_work and not is_currently_in_work:
            if "goals_done" in changes:
                _process_log(
                    "Process|CardUpdateOutsideWorkUsingGoalsDoneFallback|card_id={}|column_id={}",
                    card_id,
                    current_column_id or "unknown",
                )
                # Для событий завершения пункта (`goals_done`) вне "В работе" не выходим:
                # ниже сработает fallback-ветка, где пункт может быть поджат к today.
            if planned_start_changed:
                _process_log(
                    "Process|CardUpdateSkippedOutsideWork|card_id={}|source=planned_start|column_id={}",
                    card_id,
                    current_column_id or "unknown",
                )
                return {
                    "action": "card_update_skipped_outside_work",
                    "card_id": str(card_id),
                    "source": "planned_start",
                    "column_id": current_column_id or "",
                }

        if not moved_to_work and not planned_start_changed:
            if "goals_done" in changes:
                if await self._should_skip_identical_scheduling_state(str(card_id)):
                    current_card = await self._get_card_fresh(str(card_id))
                    if self._has_pending_completion_clamp_candidate(current_card):
                        _process_log(
                            "Process|CardUpdateBypassStateEchoForCompletionClamp|card_id={}|source=goals_done",
                            card_id,
                        )
                        return await self._handle_goals_done_fallback(str(card_id), payload)
                    _debug_log("Business|SchedulingStateEchoSkipped|card_id={}|source=goals_done", card_id)
                    _process_log("Process|CardUpdateSkippedByStateEcho|card_id={}|source=goals_done", card_id)
                    return {"action": "scheduling_state_echo_skipped", "card_id": str(card_id), "source": "goals_done"}
                return await self._handle_goals_done_fallback(str(card_id), payload)
            return None

        if not moved_to_work and await self._should_skip_identical_scheduling_state(str(card_id)):
            _debug_log("Business|SchedulingStateEchoSkipped|card_id={}|source=card_recalc", card_id)
            _process_log("Process|CardUpdateSkippedByStateEcho|card_id={}|source=card_recalc", card_id)
            return {"action": "scheduling_state_echo_skipped", "card_id": str(card_id), "source": "card_recalc"}

        if moved_to_work:
            moved_card = await self._get_card_cached(str(card_id))
            moved_title = str((moved_card or {}).get("title") or "").strip() or "без названия"
            logger.info(
                "📅 Карточка {} «{}» → «В работе»",
                card_id,
                moved_title,
            )
            # Бизнес-правило: дата старта карточки = дата входа в "В работе".
            start_date = datetime.now(timezone.utc).date()
            await self.kaiten_client.update_card(
                str(card_id),
                {"planned_start": start_date.isoformat(), "notify": False},
            )
        else:
            start_date = await self._resolve_card_start_date(str(card_id))
        if not moved_to_work and planned_start_changed and changes.get("planned_start"):
            parsed = self._parse_to_date(changes.get("planned_start"))
            if parsed:
                start_date = parsed

        ok = await self.recalculate_from_card_start(str(card_id), start_date)
        if not ok:
            return None
        return {"action": "checklist_schedule_recalculated", "card_id": str(card_id), "start_date": start_date.isoformat()}

    async def _handle_goals_done_fallback(self, card_id: str, payload: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """Выполняет резервную обработку события `goals_done`."""
        current_schedule = await self._build_schedule_from_current_due_dates(card_id)
        due_synced = False
        if current_schedule:
            await self._sync_card_due_date(card_id, current_schedule)
            due_synced = True

        raw_result = await self._handle_goals_done_by_last_checked_item(card_id, payload)
        stage_result: Optional[Dict[str, Any]] = None
        overdue_result: Optional[Dict[str, Any]] = None

        if isinstance(raw_result, dict):
            action = str(raw_result.get("action") or "")
            if action == "goals_done_stage_violation":
                stage_result = {
                    "action": "stage_order_enforced_from_goals_done",
                    "card_id": card_id,
                    "violations": [{
                        "item_id": str(raw_result.get("item_id") or ""),
                        "blocked_by": raw_result.get("blocked_by") or [],
                    }],
                }
            elif action in {"goals_done_overdue_propagated", "goals_done_overdue_shift_failed", "goals_done_overdue_cascade_deferred"}:
                overdue_result = raw_result

        return {
            "action": "goals_done_fallback_processed",
            "card_id": card_id,
            "due_synced": due_synced,
            "stage_result": stage_result,
            "overdue_result": overdue_result,
        }

    async def _handle_goals_done_by_last_checked_item(self, card_id: str, payload: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """Разрешает `goals_done` по последнему отмеченному пункту."""
        await self._refresh_holiday_dates_cache()
        await asyncio.sleep(0.5)

        card: Optional[Dict[str, Any]] = None
        checked_items: List[Dict[str, Any]] = []
        for attempt in range(3):
            card = await self._get_card_fresh(card_id)
            if not card:
                return None
            checked_items = []
            for checklist in card.get("checklists", []):
                for item in checklist.get("items", []):
                    if bool(item.get("checked") or item.get("completed")):
                        checked_items.append(item)
            if checked_items:
                break
            if attempt < 2:
                await asyncio.sleep(0.4)
        if not checked_items:
            _debug_log("Business|GoalsDoneNoCheckedItems|card_id={}", card_id)
            return None
        checked_item_ids = [str(item.get("id") or "") for item in checked_items]
        checked_item_pairs = [
            f"{str(item.get('id') or '')}:{self._log_item_text(item)}"
            for item in checked_items
            if str(item.get("id") or "")
        ]
        _debug_log(
            "Process|GoalsDoneCheckedItemsSnapshot|card_id={}|checked_count={}|checked_items={}",
            card_id,
            len(checked_item_ids),
            " | ".join(checked_item_pairs) or "none",
        )
        
        checked_items.sort(key=lambda x: (x.get("sort_order", 0), str(x.get("id", ""))))
        today = datetime.now(timezone.utc).date()
        top_level_checked = [item for item in checked_items if not self._is_child_item(item)]
        future_due_checked = [
            item
            for item in top_level_checked
            if (self._parse_to_date(item.get("due_date")) or today) > today
        ]
        # Для goals_done fallback приоритетно обрабатываем top-level checked-пункты,
        # которые все еще имеют future due (еще не были прижаты).
        selection_pool = future_due_checked if future_due_checked else top_level_checked
        if not selection_pool:
            _debug_log("Business|GoalsDoneNoTopLevelCheckedItems|card_id={}", card_id)
            return None
        last_checked = selection_pool[-1]
        item_id = str(last_checked.get("id", ""))
        item_text = self._log_item_text(last_checked)
        if not item_id:
            return None
        
        validation = await self._validate_completion_order(card_id, item_id)
        if not validation["allowed"]:
            # ОТКАТ: снимаем галочку с только что отмеченного пункта.
            await self._rollback_item_completion(card_id, item_id)
            actor = await self._extract_actor_display(payload)
            actor_login = self._extract_actor_login(payload)
            actor_with_login = f"{actor} ({actor_login})" if actor_login and actor_login != actor else actor
            blocked_str = "; ".join(validation["blocked_by"]) if validation["blocked_by"] else "unknown"
            item_title = self._get_item_text(last_checked) or "unknown"
            _debug_log(
                "Business|StageViolation|card_id={}|item_id={}|actor={}|blocked_by={}",
                card_id, item_id, actor, blocked_str
            )
            _business_log(
                "Business|НарушениеПорядкаЭтапов|карточка={}|пункт={}|название_пункта={}|инициатор={}|блокирует={}",
                card_id, item_id, item_title, actor_with_login, blocked_str
            )
            await self._record_scheduling_state_after_mutation(card_id)
            return {
                "action": "goals_done_stage_violation",
                "card_id": card_id,
                "item_id": item_id,
                "blocked_by": validation["blocked_by"],
            }

        actor = await self._extract_actor_display(payload)
        actor_login = self._extract_actor_login(payload)
        actor_with_login = f"{actor} ({actor_login})" if actor_login and actor_login != actor else actor
        await self._maybe_alert_premature_responsible_check(
            card_id,
            last_checked,
            card,
            payload,
            actor_with_login,
        )

        if self._is_card_fully_completed(card):
            card_title = str(card.get("title") or "").strip() or "unknown"
            if self.redis_runtime.dedup_once(
                "business-card-checklist-fully-approved",
                {"card_id": str(card_id), "checked_ids": sorted(checked_item_ids)},
            ):
                _process_log(
                    "Process|CardChecklistFullyApproved|card_id={}|card_title={}|actor={}|source=goals_done",
                    card_id,
                    card_title,
                    actor_with_login,
                )
                _business_log(
                    "Business|СогласованыВсеПунктыКарточки|карточка={}|название_карточки={}|инициатор={}",
                    card_id,
                    card_title,
                    actor_with_login,
                )

        clamped_old_due = await self._clamp_completed_item_due_to_today_if_early(card_id, item_id)
        if clamped_old_due is not None:
            await self._drop_card_cache(card_id)
            card = await self._get_card_cached(card_id)
        else:
            card = card

        due = self._parse_to_date(last_checked.get("due_date"))
        if clamped_old_due is not None:
            refreshed = self._find_item_by_id(card, item_id) if card else None
            due = self._parse_to_date((refreshed or {}).get("due_date"))
        if not due:
            if await self._patch_today_due_for_completed_item_without_due(card_id, item_id):
                await self._drop_card_cache(card_id)
                card = await self._get_card_cached(card_id)
                refreshed = self._find_item_by_id(card, item_id) if card else None
                due = self._parse_to_date((refreshed or {}).get("due_date"))
        if not due:
            _debug_log("Business|GoalsDoneNoDueDate|card_id={}|item_id={}", card_id, item_id)
            return None
        
        overdue_days = self._business_days_overdue_runtime(due, today)
        
        if overdue_days <= 0:
            early_days = self._business_days_overdue_runtime(today, clamped_old_due) if clamped_old_due else 0
            if early_days > 0 and card:
                shift_days = -early_days
                logger.info(
                    "↪️ Локальный каскад: карточка {}, пункт {}, раньше срока на {} раб. дн.",
                    card_id,
                    item_id,
                    early_days,
                )
                _process_log(
                    "Process|CascadeStartedByEarlyChecklistItem|card_id={}|item_id={}|item_text={}|early_business_days={}",
                    card_id,
                    item_id,
                    item_text,
                    early_days,
                )
                fixed_due: Dict[str, date] = {}
                if clamped_old_due is not None:
                    fixed_due[str(item_id)] = today
                shifted_ok = await self._rebuild_local_schedule_after_early_completion(card_id, fixed_due)
                if shifted_ok:
                    # После локального early-rebuild всегда синхронизируем карточку,
                    # чтобы due_date/planned_end не расходились при гонках событий.
                    schedule_after_rebuild = await self._build_schedule_from_current_due_dates(card_id)
                    if schedule_after_rebuild:
                        await self._sync_card_due_date(card_id, schedule_after_rebuild)
                    refreshed_card = await self._get_card_cached(card_id)
                    if refreshed_card and self._is_card_fully_completed(refreshed_card):
                        await self._run_global_cascade_after_card_completed(
                            card_id,
                            shift_days,
                            cache_context=self._new_cascade_context(),
                        )
                    else:
                        _process_log(
                            "Process|ChecklistCardLocalRecalcOnly|card_id={}|item_id={}|reason=card_not_fully_completed",
                            card_id,
                            item_id,
                        )
                    await self._record_scheduling_state_after_mutation(card_id)
                    return {
                        "action": "business_early_completion_propagated",
                        "card_id": card_id,
                        "item_id": item_id,
                        "early_business_days": early_days,
                    }
            _debug_log(
                "Business|GoalsDoneItemNotOverdue|card_id={}|item_id={}|item_text={}|due={}|overdue={}",
                card_id, item_id, item_text, due.isoformat(), overdue_days
            )
            schedule = await self._build_schedule_from_current_due_dates(card_id)
            if schedule:
                await self._sync_card_due_date(card_id, schedule)
            await self._record_scheduling_state_after_mutation(card_id)
            return {"action": "goals_done_synced", "card_id": card_id, "item_id": item_id, "overdue": False}
        
        overdue = self._cap_overdue_shift_business_days(overdue_days)
        
        _debug_log(
            "Business|GoalsDoneOverdueDetected|card_id={}|item_id={}|due={}|overdue={}",
            card_id, item_id, due.isoformat(), overdue
        )
        _process_log(
            "Process|CascadeStartedByGoalsDone|card_id={}|item_id={}|overdue_business_days={}",
            card_id,
            item_id,
            overdue,
        )
        logger.info(
            "↪️ Локальный каскад: карточка {}, пункт {}, просрочка {} раб. дн.",
            card_id,
            item_id,
            overdue,
        )
        
        with self.redis_runtime.card_lock(
            card_id,
            scope="scheduling-cascade-root",
            blocking_timeout_sec=settings.redis_scheduling_lock_blocking_timeout_sec,
        ) as acquired:
            if not acquired:
                _debug_log("Business|CascadeDeferred|card_id={}|item_id={}", card_id, item_id)
                return {
                    "action": "goals_done_overdue_cascade_deferred",
                    "card_id": card_id,
                    "item_id": item_id,
                    "overdue_business_days": overdue,
                }
            
            shifted_ok = await self._shift_subsequent_items_by_business_days(card_id, item_id, overdue)
            if not shifted_ok:
                return {
                    "action": "goals_done_overdue_shift_failed",
                    "card_id": card_id,
                    "item_id": item_id,
                    "overdue_business_days": overdue,
                }
            
            actor = await self._extract_actor_display(payload)
            _business_log(
                "Business|ПросроченныйПунктЧеклиста|карточка={}|пункт={}|срок={}|инициатор={}|просрочка_дней={}",
                card_id, item_id, due.isoformat(), actor, overdue
            )

            refreshed_card = await self._get_card_cached(card_id)
            cascade_stats = {"shifted_targets": [], "deferred_targets": [], "skipped_completed_targets": []}
            if refreshed_card and self._is_card_fully_completed(refreshed_card):
                global_result = await self._run_global_cascade_after_card_completed(
                    card_id,
                    overdue,
                    cache_context=self._new_cascade_context(),
                )
                nested = global_result.get("cascade_stats") or {}
                if isinstance(nested, dict) and nested:
                    cascade_stats = {**cascade_stats, **nested}
            else:
                _process_log(
                    "Process|ChecklistCardLocalRecalcOnly|card_id={}|item_id={}|reason=card_not_fully_completed",
                    card_id,
                    item_id,
                )
            _debug_log(
                "Business|СводкаКаскада|корень={}|сдвиг={}|сдвинуто={}|отложено={}|пропущено={}",
                card_id, overdue,
                len(cascade_stats["shifted_targets"]),
                len(cascade_stats["deferred_targets"]),
                len(cascade_stats["skipped_completed_targets"])
            )
            if cascade_stats["shifted_targets"] or cascade_stats["deferred_targets"]:
                logger.info(
                    "↪️ Каскад завершён: карточка {}, сдвинуто {}, отложено {}",
                    card_id,
                    len(cascade_stats["shifted_targets"]),
                    len(cascade_stats["deferred_targets"]),
                )
            
            await self._record_scheduling_state_after_mutation(card_id)
            return {
                "action": "goals_done_overdue_propagated",
                "card_id": card_id,
                "item_id": item_id,
                "overdue_business_days": overdue,
            }

    async def handle_checklist_item_update(self, payload: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """Выполняет обработку webhook-события пункта чек-листа."""
        await self._refresh_holiday_dates_cache()
        item_data = payload.get("data", {})
        changes = item_data.get("changes", {})
        card_id = item_data.get("card_id")
        item_id = item_data.get("id")
        
        if not card_id or not item_id:
            return None

        completion_triggered = bool(
            item_data.get("checked") or item_data.get("completed") or
            changes.get("checked") or changes.get("completed")
        )

        if "due_date" in changes and not completion_triggered:
            _debug_log("Business|ChecklistDueDateManualIgnored|card_id={}|item_id={}", card_id, item_id)
            _process_log("Process|ChecklistDueDateManualIgnored|card_id={}|item_id={}", card_id, item_id)
            return {
                "action": "checklist_due_date_manual_ignored",
                "card_id": str(card_id),
                "item_id": str(item_id),
            }

        if not completion_triggered:
            return None

        completion_signature = await self._completion_event_signature(str(card_id), str(item_id))
        if completion_signature and not self._mark_completion_event_once(str(card_id), completion_signature):
            _debug_log(
                "Business|CompletionEventDuplicateSkipped|card_id={}|item_id={}|signature={}",
                card_id,
                item_id,
                completion_signature,
            )
            _process_log(
                "Process|ChecklistCompletionDuplicateSkipped|card_id={}|item_id={}|signature={}",
                card_id,
                item_id,
                completion_signature,
            )
            return {
                "action": "scheduling_state_echo_skipped",
                "card_id": str(card_id),
                "item_id": str(item_id),
                "source": "checklist_item_completion",
            }

        validation = await self._validate_completion_order(str(card_id), str(item_id))
        if not validation["allowed"]:
            await self._rollback_item_completion(str(card_id), str(item_id))
            await self._record_scheduling_state_after_mutation(str(card_id))
            actor = await self._extract_actor_display(payload)
            actor_login = self._extract_actor_login(payload)
            actor_with_login = f"{actor} ({actor_login})" if actor_login and actor_login != actor else actor
            blocked_by = "; ".join(validation["blocked_by"]) if validation["blocked_by"] else "unknown"
            current_card = await self._get_card_cached(str(card_id))
            current_item = self._find_item_by_id(current_card, str(item_id)) if current_card else None
            item_title = self._get_item_text(item_data) or self._get_item_text(current_item or {}) or "unknown"
            _debug_log(
                "Business|StageViolation|card_id={}|item_id={}|actor={}|blocked_by={}",
                card_id, item_id, actor, blocked_by
            )
            _business_log(
                "Business|НарушениеПорядкаЭтапов|карточка={}|пункт={}|название_пункта={}|инициатор={}|блокирует={}",
                card_id, item_id, item_title, actor_with_login, blocked_by
            )
            _process_log(
                "Process|ChecklistCompletionBlockedByStageOrder|card_id={}|item_id={}|blocked_count={}",
                card_id,
                item_id,
                len(validation["blocked_by"]),
            )
            return {
                "action": "completion_blocked_by_stage_order",
                "card_id": str(card_id),
                "item_id": str(item_id),
                "blocked_by": validation["blocked_by"],
            }

        current_card = await self._get_card_cached(str(card_id))
        current_item = self._find_item_by_id(current_card, str(item_id)) if current_card else None
        item_text = self._get_item_text(item_data) or self._get_item_text(current_item or {})
        actor = await self._extract_actor_display(payload)
        actor_login = self._extract_actor_login(payload)
        actor_with_login = f"{actor} ({actor_login})" if actor_login and actor_login != actor else actor
        if current_card and current_item:
            await self._maybe_alert_premature_responsible_check(
                str(card_id),
                current_item,
                current_card,
                payload,
                actor_with_login,
            )
        card_title = str((current_card or {}).get("title") or "").strip() or "unknown"

        _process_log(
            "Process|ChecklistItemApproved|card_id={}|card_title={}|item_id={}|item_text={}|actor={}",
            card_id,
            card_title,
            item_id,
            item_text or "unknown",
            actor_with_login,
        )
        _business_log(
            "Business|СогласованПунктЧеклиста|карточка={}|название_карточки={}|пункт={}|текст_пункта={}|инициатор={}",
            card_id,
            card_title,
            item_id,
            item_text or "unknown",
            actor_with_login,
        )

        if current_card and self._is_card_fully_completed(current_card):
            checked_ids_item_upd = sorted(
                {
                    str(it.get("id") or "")
                    for cl in (current_card.get("checklists") or [])
                    for it in (cl.get("items") or [])
                    if self._is_item_completed(it) and str(it.get("id") or "")
                }
            )
            if self.redis_runtime.dedup_once(
                "business-card-checklist-fully-approved",
                {"card_id": str(card_id), "checked_ids": checked_ids_item_upd},
            ):
                _process_log(
                    "Process|CardChecklistFullyApproved|card_id={}|card_title={}|actor={}",
                    card_id,
                    card_title,
                    actor_with_login,
                )
                _business_log(
                    "Business|СогласованыВсеПунктыКарточки|карточка={}|название_карточки={}|инициатор={}",
                    card_id,
                    card_title,
                    actor_with_login,
                )

        clamped_old_due = await self._clamp_completed_item_due_to_today_if_early(str(card_id), str(item_id))
        if clamped_old_due is not None:
            await self._drop_card_cache(str(card_id))
            current_card = await self._get_card_cached(str(card_id))
            if current_card and self._is_card_fully_completed(current_card):
                schedule_after_clamp = await self._build_schedule_from_current_due_dates(str(card_id))
                if schedule_after_clamp:
                    await self._sync_card_due_date(str(card_id), schedule_after_clamp)

        overdue = self._cap_overdue_shift_business_days(
            await self._calculate_item_overdue_business_days(str(card_id), str(item_id))
        )

        if overdue <= 0:
            today = datetime.now(timezone.utc).date()
            early_days = self._business_days_overdue_runtime(today, clamped_old_due) if clamped_old_due else 0
            if early_days > 0 and current_card:
                shift_days = -early_days
                logger.info(
                    "↪️ Локальный каскад: карточка {}, пункт {}, раньше срока на {} раб. дн.",
                    card_id,
                    item_id,
                    early_days,
                )
                _process_log(
                    "Process|CascadeStartedByEarlyChecklistItem|card_id={}|item_id={}|item_text={}|early_business_days={}|actor={}",
                    card_id,
                    item_id,
                    (item_text or "unknown")[:120],
                    early_days,
                    actor_with_login,
                )
                fixed_due: Dict[str, date] = {}
                if clamped_old_due is not None:
                    fixed_due[str(item_id)] = today
                shifted_ok = await self._rebuild_local_schedule_after_early_completion(str(card_id), fixed_due)
                if shifted_ok:
                    refreshed_card = await self._get_card_cached(str(card_id))
                    cascade_stats = {"shifted_targets": [], "deferred_targets": [], "skipped_completed_targets": []}
                    if refreshed_card and self._is_card_fully_completed(refreshed_card):
                        global_result = await self._run_global_cascade_after_card_completed(
                            str(card_id),
                            shift_days,
                            cache_context=self._new_cascade_context(),
                        )
                        nested = global_result.get("cascade_stats") or {}
                        if isinstance(nested, dict) and nested:
                            cascade_stats = {**cascade_stats, **nested}
                    else:
                        _process_log(
                            "Process|ChecklistCardLocalRecalcOnly|card_id={}|item_id={}|reason=card_not_fully_completed",
                            card_id,
                            item_id,
                        )
                    if cascade_stats["shifted_targets"] or cascade_stats["deferred_targets"]:
                        logger.info(
                            "↪️ Каскад завершён: карточка {}, сдвинуто {}, отложено {}",
                            card_id,
                            len(cascade_stats["shifted_targets"]),
                            len(cascade_stats["deferred_targets"]),
                        )
                    _process_log(
                        "Process|ChecklistEarlyCascadeCompleted|card_id={}|item_id={}|early_days={}|shifted={}|deferred={}|skipped_completed={}",
                        card_id,
                        item_id,
                        early_days,
                        len(cascade_stats["shifted_targets"]),
                        len(cascade_stats["deferred_targets"]),
                        len(cascade_stats["skipped_completed_targets"]),
                    )
                    await self._record_scheduling_state_after_mutation(str(card_id))
                    return {
                        "action": "business_early_completion_propagated",
                        "card_id": str(card_id),
                        "item_id": str(item_id),
                        "early_business_days": early_days,
                        "actor": actor,
                    }
            _process_log("Process|ChecklistCompletionNotOverdue|card_id={}|item_id={}", card_id, item_id)
            return None

        with self.redis_runtime.card_lock(
            str(card_id),
            scope="scheduling-cascade-root",
            blocking_timeout_sec=settings.redis_scheduling_lock_blocking_timeout_sec,
        ) as acquired:
            if not acquired:
                _debug_log("Business|CascadeDeferred|card_id={}|item_id={}", card_id, item_id)
                _process_log("Process|ChecklistCascadeDeferredByLock|card_id={}|item_id={}", card_id, item_id)
                return {
                    "action": "business_overdue_detected_cascade_deferred",
                    "card_id": str(card_id),
                    "item_id": str(item_id),
                    "overdue_business_days": overdue,
                    "actor": actor,
                }

            overdue = self._cap_overdue_shift_business_days(
                await self._calculate_item_overdue_business_days(str(card_id), str(item_id))
            )
            if overdue <= 0:
                _process_log("Process|ChecklistCompletionNotOverdueAfterLock|card_id={}|item_id={}", card_id, item_id)
                return None

            current_card = await self._get_card_cached(str(card_id))
            item = self._find_item_by_id(current_card, str(item_id)) if current_card else None
            item_due = self._parse_to_date((item or {}).get("due_date"))
            if not item_due:
                return None

            _business_log(
                "Business|ПросроченныйПунктЧеклиста|карточка={}|пункт={}|срок={}|инициатор={}|просрочка_дней={}",
                card_id, item_id, item_due.isoformat(), actor, overdue
            )
            _process_log(
                "Process|CascadeStartedByChecklistItem|card_id={}|item_id={}|overdue_business_days={}|actor={}",
                card_id,
                item_id,
                overdue,
                actor_with_login,
            )
            logger.info(
                "↪️ Локальный каскад: карточка {}, пункт {}, просрочка {} раб. дн.",
                card_id,
                item_id,
                overdue,
            )

            shifted_ok = await self._shift_subsequent_items_by_business_days(str(card_id), str(item_id), overdue)
            if not shifted_ok:
                _process_log(
                    "Process|ChecklistCascadeShiftFailed|card_id={}|item_id={}|overdue={}",
                    card_id,
                    item_id,
                    overdue,
                )
                return None

            refreshed_card = await self._get_card_cached(str(card_id))
            cascade_stats = {"shifted_targets": [], "deferred_targets": [], "skipped_completed_targets": []}
            if refreshed_card and self._is_card_fully_completed(refreshed_card):
                global_result = await self._run_global_cascade_after_card_completed(
                    str(card_id),
                    overdue,
                    cache_context=self._new_cascade_context(),
                )
                nested = global_result.get("cascade_stats") or {}
                if isinstance(nested, dict) and nested:
                    cascade_stats = {**cascade_stats, **nested}
            else:
                _process_log(
                    "Process|ChecklistCardLocalRecalcOnly|card_id={}|item_id={}|reason=card_not_fully_completed",
                    card_id,
                    item_id,
                )
            _debug_log(
                "Business|СводкаКаскада|корень={}|сдвиг={}|сдвинуто={}|отложено={}|пропущено={}",
                card_id, overdue,
                len(cascade_stats["shifted_targets"]),
                len(cascade_stats["deferred_targets"]),
                len(cascade_stats["skipped_completed_targets"])
            )
            if cascade_stats["shifted_targets"] or cascade_stats["deferred_targets"]:
                logger.info(
                    "↪️ Каскад завершён: карточка {}, сдвинуто {}, отложено {}",
                    card_id,
                    len(cascade_stats["shifted_targets"]),
                    len(cascade_stats["deferred_targets"]),
                )
            _process_log(
                "Process|ChecklistCascadeCompleted|card_id={}|item_id={}|overdue={}|shifted={}|deferred={}|skipped_completed={}",
                card_id,
                item_id,
                overdue,
                len(cascade_stats["shifted_targets"]),
                len(cascade_stats["deferred_targets"]),
                len(cascade_stats["skipped_completed_targets"]),
            )
            await self._record_scheduling_state_after_mutation(str(card_id))
            return {
                "action": "business_overdue_propagated",
                "card_id": str(card_id),
                "item_id": str(item_id),
                "overdue_business_days": overdue,
                "actor": actor,
            }

    async def _calculate_item_overdue_business_days(self, card_id: str, item_id: str) -> int:
        """Рассчитывает просрочку пункта в рабочих днях."""
        await self._refresh_holiday_dates_cache()
        await asyncio.sleep(0.7)
        
        card = await self._get_card_cached(card_id)
        item = self._find_item_by_id(card, item_id)
        if not item:
            return 0
        
        due = self._parse_to_date(item.get("due_date"))
        if not due:
            return 0
        
        today = datetime.now(timezone.utc).date()
        overdue = self._business_days_overdue_runtime(due, today)
        
        _debug_log(
            "Business|OverdueCalculated|card={}|item={}|due={}|today={}|overdue={}",
            card_id, item_id, due.isoformat(), today.isoformat(), overdue
        )
        
        return overdue

    # =========================================================================
    # ВСПОМОГАТЕЛЬНЫЕ МЕТОДЫ ПОИСКА
    # =========================================================================

    @staticmethod
    def _find_item_by_id(card: Optional[Dict[str, Any]], item_id: str) -> Optional[Dict[str, Any]]:
        """Находит пункт по идентификатору в карточке."""
        if not card:
            return None
        for cl in card.get("checklists", []):
            for item in cl.get("items", []):
                if str(item.get("id")) == str(item_id):
                    return item
        return None

    async def _find_item_with_checklist(self, card_id: str, item_id: str) -> Optional[Dict[str, Any]]:
        """Находит пункт и добавляет к нему идентификатор чек-листа."""
        card = await self._get_card_cached(card_id)
        if not card:
            return None
        for cl in card.get("checklists", []):
            for item in cl.get("items", []):
                if str(item.get("id")) == str(item_id):
                    res = dict(item)
                    res["checklist_id"] = str(cl.get("id"))
                    return res
        return None

    async def _maybe_alert_premature_responsible_check(
        self,
        card_id: str,
        item: Dict[str, Any],
        card: Dict[str, Any],
        payload: Dict[str, Any],
        actor_with_login: str,
    ) -> None:
        """Алерт, если пункт отмечен до назначения ответственного из карточки-триггера."""
        from microservices.npd_domain_engine.responsible_engine.application.premature_responsible_alert import (
            maybe_alert_premature_responsible_check,
        )

        await maybe_alert_premature_responsible_check(
            card_id=str(card_id),
            item=item,
            card=card,
            payload=payload,
            kaiten_client=self.kaiten_client,
            metadata_store=self.metadata_store,
            redis_runtime=self.redis_runtime,
            business_log=_business_log,
            debug_log=_debug_log,
            get_item_text=self._get_item_text,
            actor_with_login=actor_with_login,
        )

    # =========================================================================
    # АКТОР (ПОЛЬЗОВАТЕЛЬ)
    # =========================================================================

    @staticmethod
    def _extract_actor(payload: Dict[str, Any]) -> str:
        """Извлекает инициатора."""
        data = payload.get("data", {}) if isinstance(payload, dict) else {}
        for k in ("user", "author", "member"):
            a = data.get(k) or payload.get(k)
            if isinstance(a, dict):
                return str(a.get("full_name") or a.get("name") or a.get("id") or a.get("uid") or "unknown")
            if a:
                return str(a)
        return "unknown"

    async def _extract_actor_display(self, payload: Dict[str, Any]) -> str:
        """Извлекает инициатора отображение."""
        raw = self._extract_actor(payload)
        if raw == "unknown" or not str(raw).isdigit():
            return str(raw)
        uid = str(raw)
        if uid in self._user_name_cache:
            return self._user_name_cache[uid]

        user = await self.kaiten_client._make_request("GET", f"/users/{uid}")
        if isinstance(user, dict):
            name = str(user.get("full_name") or user.get("name") or "").strip()
            if name:
                self._user_name_cache[uid] = name
                return name

        users = await self.kaiten_client._make_request("GET", "/users?limit=100")
        if isinstance(users, list):
            for u in users:
                if str(u.get("id")) == uid:
                    name = str(u.get("full_name") or u.get("name") or "").strip()
                    if name:
                        self._user_name_cache[uid] = name
                        return name
                    break
        return uid

    @staticmethod
    def _extract_actor_login(payload: Dict[str, Any]) -> str:
        """Извлекает инициатора логин."""
        data = payload.get("data", {}) if isinstance(payload, dict) else {}
        for key in ("user", "author", "member"):
            actor = data.get(key) or payload.get(key)
            if isinstance(actor, dict):
                login = str(actor.get("login") or actor.get("email") or actor.get("uid") or "").strip()
                if login:
                    return login
        return "unknown"

    # =========================================================================
    # УПРАВЛЕНИЕ СОСТОЯНИЕМ (REDIS DIGEST)
    # =========================================================================

    def _scheduling_state_redis_key(self, card_id: str) -> str:
        """Формирует Redis-ключ для слепка состояния планирования."""
        return self.state_service.scheduling_state_redis_key(card_id)

    def _get_stored_scheduling_state_digest(self, card_id: str) -> Optional[str]:
        """Возвращает сохраненный хеш состояния планирования."""
        return self.state_service.get_stored_scheduling_state_digest(card_id)

    def _store_scheduling_state_digest(self, card_id: str, digest: str) -> None:
        """Сохраняет хеш состояния планирования в Redis."""
        self.state_service.store_scheduling_state_digest(card_id, digest)

    @staticmethod
    def _date_token_for_digest(value: Any) -> str:
        """Преобразует дату в токен для расчета хеша."""
        return SchedulingStateService.date_token_for_digest_static(value, ChecklistScheduler._parse_to_date)

    @staticmethod
    def _digest_card_scheduling_state(card: Dict[str, Any]) -> str:
        """Строит хеш состояния планирования для карточки."""
        return SchedulingStateService.digest_card_scheduling_state_static(
            card,
            ChecklistScheduler._parse_to_date,
            ChecklistScheduler._is_child_item,
        )

    async def _digest_scheduling_state_for_card(self, card_id: str) -> Optional[str]:
        """Вычисляет хеш состояния планирования по идентификатору карточки."""
        return await self.state_service.digest_scheduling_state_for_card(card_id)

    async def _should_skip_identical_scheduling_state(self, card_id: str) -> bool:
        """Проверяет, нужно ли пропустить повторную обработку состояния."""
        return await self.state_service.should_skip_identical_scheduling_state(card_id)

    async def _record_scheduling_state_after_mutation(self, card_id: str) -> None:
        """Сохраняет актуальный хеш после изменения карточки."""
        await self.state_service.record_scheduling_state_after_mutation(card_id)

    async def _completion_event_signature(self, card_id: str, item_id: str) -> Optional[str]:
        """Формирует сигнатуру события завершения пункта."""
        return await self.state_service.completion_event_signature(card_id, item_id)

    def _mark_completion_event_once(self, card_id: str, signature: str) -> bool:
        """Помечает событие завершения как уже обработанное."""
        return self.state_service.mark_completion_event_once(card_id, signature)

    @staticmethod
    def _cap_overdue_shift_business_days(overdue: int) -> int:
        """Ограничивает максимальный каскадный сдвиг по просрочке."""
        return SchedulingCascadeService.cap_overdue_shift_business_days(overdue, _debug_log)