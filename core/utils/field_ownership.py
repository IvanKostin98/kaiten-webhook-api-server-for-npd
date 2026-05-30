from typing import Dict, Set


PHASE_QUEUE = "queue"
PHASE_WORK = "work"
PHASE_DONE = "done"
PHASE_UNKNOWN = "unknown"

SERVICE_TIMELINE = "timeline"
SERVICE_SCHEDULING = "scheduling"
SERVICE_CHECKLIST = "checklist"

FIELD_DUE_DATE = "due_date"
FIELD_PLANNED_END = "planned_end"
FIELD_PLANNED_START = "planned_start"


OWNERSHIP_MATRIX: Dict[str, Dict[str, Set[str]]] = {
    PHASE_QUEUE: {
        SERVICE_TIMELINE: {FIELD_DUE_DATE, FIELD_PLANNED_END, FIELD_PLANNED_START},
    },
    PHASE_WORK: {
        SERVICE_SCHEDULING: {FIELD_DUE_DATE, FIELD_PLANNED_END, FIELD_PLANNED_START},
    },
    PHASE_DONE: {
        SERVICE_SCHEDULING: {FIELD_DUE_DATE, FIELD_PLANNED_END},
        SERVICE_CHECKLIST: {FIELD_DUE_DATE, FIELD_PLANNED_END},
    },
}


def can_write_field(service: str, phase: str, field: str) -> bool:
    """Проверяет, что сервису разрешено писать поле в текущей фазе."""
    svc = str(service or "").strip().lower()
    ph = str(phase or "").strip().lower()
    fld = str(field or "").strip().lower()
    if not svc or not ph or not fld:
        return False
    return fld in (OWNERSHIP_MATRIX.get(ph, {}).get(svc, set()) or set())


def detect_phase_from_column_title(column_title: str) -> str:
    """Определяет фазу карточки по названию колонки."""
    title = str(column_title or "").strip().lower()
    if not title:
        return PHASE_UNKNOWN
    if ("очеред" in title) or ("queue" in title) or ("backlog" in title):
        return PHASE_QUEUE
    if ("работе" in title) or ("work" in title):
        return PHASE_WORK
    if ("готов" in title) or ("done" in title):
        return PHASE_DONE
    return PHASE_UNKNOWN

