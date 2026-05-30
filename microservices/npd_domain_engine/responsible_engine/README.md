# `npd-responsible-engine`

## Назначение
Сервис назначает ответственных на пункты чек-листов, когда карточка переходит в колонку `В работе`, а также выполняет догоняющую синхронизацию по событиям `planned_start`/`goals_done`.

## Входные события
- Kafka topic: `settings.kafka_topic_responsible_commands`
- Обрабатываемое событие: `card:update`

## Иерархия
- `entrypoint.py` — запуск сервиса.
- `consumer.py` — Kafka runner и доставка команд в router.
- `router.py` — lock и делегирование в handler.
- `card_responsible_handler.py` — фасад совместимости (публичная точка входа).
- `application/` — orchestration/use-cases:
  - `responsible_assignment_service.py`
- `domain/` — правила и модели:
  - `card_update_context.py`
  - `trigger_policy.py`
- `infrastructure/` — доступ к внешним данным:
  - `card_repository.py`

## Поток обработки
```mermaid
flowchart LR
  KafkaCommand[KafkaCommand] --> Router[ResponsibleRouter]
  Router --> HandlerFacade[CardResponsibleHandler]
  HandlerFacade --> TriggerPolicy[ResponsibleTriggerPolicy]
  HandlerFacade --> CardRepo[ResponsibleCardRepository]
  HandlerFacade --> AssignmentService[ResponsibleAssignmentService]
  AssignmentService --> ChecklistManager[ChecklistManager]
```

## Отладка
- Сервисные логи: `logs/npd_responsible_engine/npd_responsible_engine.log`
- Ключевые маркеры:
  - `Карточка ... перемещена в 'В работе'`
  - `Найдена родительская карточка`
  - `Ответственные назначены для карточки`
- Если назначение не срабатывает:
  1. Проверить, что событие пришло в topic responsible-commands.
  2. Проверить lock (`scope=responsible`) и rate limits Kaiten.
  3. Проверить поля родительской карточки и маппинг в `settings.field_mapping`.
