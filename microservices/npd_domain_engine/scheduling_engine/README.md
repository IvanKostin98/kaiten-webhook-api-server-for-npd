# `npd-scheduling-engine`

## Назначение
Сервис пересчета сроков чек-листов и карточек, обработки просрочек и каскадного сдвига по `plannedSuccessors`.

## Входные события
- Kafka topic: `settings.kafka_topic_scheduling_commands`
- Обрабатываемые события:
  - `card:update`
  - `checklist_item:update`

## Иерархия
- `entrypoint.py` → `consumer.py` → `router.py` — транспортный слой.
- `checklist_scheduler.py` — фасад совместимости и orchestration.

### Application
- `application/calculation_service.py` — бизнес-даты и расчет расписания.
- `application/apply_service.py` — применение patch due_date.
- `application/cascade_service.py` — логика successor-каскада.
- `application/state_service.py` — dedup/digest состояния.

### Infrastructure
- `infrastructure/metadata_attachment_service.py` — загрузка metadata пунктов с fallback из legacy comments.

## Поток
```mermaid
flowchart LR
  Event[Kafka event] --> Router[SchedulingRouter]
  Router --> Scheduler[ChecklistScheduler facade]
  Scheduler --> Calc[ScheduleCalculationService]
  Scheduler --> Cascade[SchedulingCascadeService]
  Scheduler --> Apply[ScheduleApplyService]
  Scheduler --> State[SchedulingStateService]
  Scheduler --> Meta[SchedulingMetadataAttachmentService]
```

## Отладка
- Лог: `logs/npd_scheduling_engine/npd_scheduling_engine.log`
- Проверить:
  1. релевантность `card:update` (изменились `column_id`/`planned_start`/`goals_done`);
  2. lock `scope=scheduling`;
  3. наличие `plannedSuccessors` у карточек цепочки;
  4. dedup-ключи `scheduling-checklist-state` и `scheduling-completion`.
