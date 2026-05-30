from datetime import date, datetime, timedelta, timezone
from typing import Any, Callable, Dict, List, Optional, Set, Tuple


class ScheduleCalculationService:
    """Сервис расчета рабочих дат и построения расписания чек-листа."""

    def __init__(self) -> None:
        """Инициализирует служебный кэш праздничных дней."""
        self._holiday_dates: Set[date] = set()

    def set_holiday_dates(self, holidays: Set[date]) -> None:
        """Обновляет набор праздничных дат для расчета рабочих дней."""
        self._holiday_dates = set(holidays or set())

    def _is_business_day(self, value: date) -> bool:
        """Проверяет, является ли дата рабочей (без выходных и праздников)."""
        return value.weekday() < 5 and value not in self._holiday_dates

    @staticmethod
    def add_business_days(base: date, days: int, is_business_day: Optional[Callable[[date], bool]] = None) -> date:
        """Добавляет к дате указанное число рабочих дней."""
        checker = is_business_day or (lambda d: d.weekday() < 5)
        res, left = base, max(0, days)
        while left > 0:
            res += timedelta(days=1)
            if checker(res):
                left -= 1
        return res

    @staticmethod
    def shift_by_business_days(base: date, days: int, is_business_day: Optional[Callable[[date], bool]] = None) -> date:
        """Сдвигает дату вперед или назад по рабочим дням."""
        checker = is_business_day or (lambda d: d.weekday() < 5)
        if days == 0:
            return base
        step, left = (1 if days > 0 else -1), abs(days)
        res = base
        while left > 0:
            res += timedelta(days=step)
            if checker(res):
                left -= 1
        return res

    @staticmethod
    def business_days_overdue(
        planned: date,
        actual: date,
        is_business_day: Optional[Callable[[date], bool]] = None,
    ) -> int:
        """Считает просрочку в рабочих днях."""
        checker = is_business_day or (lambda d: d.weekday() < 5)
        if actual <= planned:
            return 0
        days, cur = 0, planned
        while cur < actual:
            cur += timedelta(days=1)
            if checker(cur):
                days += 1
        return days

    @staticmethod
    def parse_to_date(value: Any) -> Optional[date]:
        """Преобразует входное значение в дату."""
        if value in (None, ""):
            return None
        if isinstance(value, date) and not isinstance(value, datetime):
            return value
        if isinstance(value, datetime):
            return value.date()
        if isinstance(value, (int, float)):
            return datetime.fromtimestamp(value, tz=timezone.utc).date()
        if isinstance(value, str):
            text = value.strip()
            if not text:
                return None
            try:
                return datetime.fromisoformat(text.replace("Z", "+00:00")).date()
            except ValueError:
                try:
                    return datetime.strptime(text[:10], "%Y-%m-%d").date()
                except ValueError:
                    return None
        return None

    @staticmethod
    def format_shifted_timeline_date(raw_value: Any, new_date: date) -> str:
        """Форматирует дату для полей timeline с сохранением времени."""
        if isinstance(raw_value, str):
            text = raw_value.strip()
            if not text:
                return new_date.isoformat()
            try:
                dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
                shifted = datetime.combine(new_date, dt.timetz())
                if shifted.tzinfo is not None:
                    return shifted.isoformat().replace("+00:00", "Z")
                return shifted.isoformat()
            except ValueError:
                return new_date.isoformat()
        return new_date.isoformat()

    def calculate_due_dates_by_launch_type(
        self,
        items: List[Dict[str, Any]],
        planned_start: date,
        *,
        extract_item_metadata: Callable[[Dict[str, Any]], Any],
        resolve_launch_mode: Callable[[Any], Tuple[str, Optional[int]]],
        days_for_item: Callable[[Dict[str, Any], Optional[Any]], int],
        get_item_text: Callable[[Dict[str, Any]], str],
        schedule_cls: type,
    ) -> List[Any]:
        """Рассчитывает сроки пунктов с учетом типа запуска."""
        parallel_items: List[Dict[str, Any]] = []
        stage_items: Dict[int, List[Dict[str, Any]]] = {}
        sequential_items: List[Dict[str, Any]] = []

        for item in items:
            meta = extract_item_metadata(item)
            kind, stage = resolve_launch_mode(meta)
            if kind == "parallel":
                parallel_items.append(item)
            elif kind == "stage" and stage is not None:
                stage_items.setdefault(stage, []).append(item)
            else:
                sequential_items.append(item)

        result: List[Any] = []
        max_due_by_stage: Dict[int, date] = {}

        max_parallel_due = planned_start
        for item in parallel_items:
            meta = extract_item_metadata(item)
            days = days_for_item(item, meta)
            due = self.add_business_days(planned_start, days, self._is_business_day)
            result.append(
                schedule_cls(
                    checklist_id=str(item.get("_checklist_id")),
                    item_id=str(item.get("id")),
                    item_text=get_item_text(item),
                    planned_days=days,
                    due_date=due,
                    launch_type="parallel",
                    stage=None,
                )
            )
            if due > max_parallel_due:
                max_parallel_due = due

        for stage in sorted(stage_items.keys()):
            if stage == 1:
                base_date = max(planned_start, max_parallel_due)
            else:
                base_date = max_due_by_stage.get(stage - 1, planned_start)
            max_stage_due = base_date
            for item in stage_items[stage]:
                meta = extract_item_metadata(item)
                days = days_for_item(item, meta)
                due = self.add_business_days(base_date, days, self._is_business_day)
                result.append(
                    schedule_cls(
                        checklist_id=str(item.get("_checklist_id")),
                        item_id=str(item.get("id")),
                        item_text=get_item_text(item),
                        planned_days=days,
                        due_date=due,
                        launch_type="stage",
                        stage=stage,
                    )
                )
                if due > max_stage_due:
                    max_stage_due = due
            max_due_by_stage[stage] = max_stage_due

        last_stage = max(stage_items.keys()) if stage_items else 0
        last_max_due = max_due_by_stage.get(last_stage, planned_start)
        if parallel_items:
            last_max_due = max(last_max_due, max_parallel_due)

        for item in sequential_items:
            meta = extract_item_metadata(item)
            days = days_for_item(item, meta)
            due = self.add_business_days(last_max_due, days, self._is_business_day)
            result.append(
                schedule_cls(
                    checklist_id=str(item.get("_checklist_id")),
                    item_id=str(item.get("id")),
                    item_text=get_item_text(item),
                    planned_days=days,
                    due_date=due,
                    launch_type="sequential",
                    stage=None,
                )
            )
            last_max_due = due
        return result

    def build_schedule_from_start(
        self,
        items: List[Dict[str, Any]],
        start_date: date,
        *,
        calculate_due_dates_by_launch_type: Callable[[List[Dict[str, Any]], date], List[Any]],
    ) -> List[Any]:
        """Строит расписание от заданной стартовой даты."""
        return calculate_due_dates_by_launch_type(items, start_date)

