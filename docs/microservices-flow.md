# Microservices Flow (NPD)

Краткий документ по текущей последовательности обработки, ownership полей и правилам defer.

## 1) Сервисы и ответственность

- `npd-workflow-engine`
  - Читает raw webhooks.
  - Публикует доменные команды в Kafka (`checklist/scheduling/responsible`).
  - Локальные workflow handlers: миграция, цепочки, move-логика.

- `npd-checklist-engine`
  - Обрабатывает иерархию чек-листов, схлопывание, post-check перед move в `Готово`.
  - Не делает глобальный scheduling (локальная предметная логика чек-листов).

- `npd-scheduling-engine`
  - Пересчет сроков по `planned_start`, `goals_done`, `checklist_item:update`.
  - Каскады, clamp, синхронизация сроков карточки по расписанию.

- `npd-responsible-engine`
  - Назначение ответственных, backfill сценарии.

- `timeline_updater` (workflow side)
  - Пересчет timeline для карточек backlog/queue по названию колонки.

## 2) Последовательность обработки по карточке

Для `checklist/scheduling/responsible` используется общий Redis lock scope `card-flow`.

- Если lock свободен: событие обрабатывается сразу.
- Если lock занят: роутер возвращает `status=locked`, а Kafka runner:
  - переотправляет сообщение в тот же топик (`defer`),
  - добавляет `_defer_attempt`, `_defer_reason`, `_defer_nonce`,
  - коммитит текущий offset (событие не теряется, а откладывается).

Это дает “очередность” по карточке между движками без жесткой синхронной блокировки всего пайплайна.

## 3) Правила `Готово`

Текущий инвариант:

1. Карточка может быть переведена в `Готово` только если top-level пункты завершены.
2. Перед move проверяется, что нет завершенных top-level пунктов с `due_date > today`.
3. Автоподжим “старых” пунктов на этапе move не делается.
4. После фактического move в `Готово` выполняется sync `due_date/planned_end` карточки.

## 4) Ownership полей (практика)

- `checklist/scheduling`: бизнес-логика сроков карточек и чек-листов в рабочих фазах.
- `timeline_updater`: backlog timeline (по колонке “Очередь”).

Рекомендуется не допускать запись одного и того же поля разными сервисами в одной фазе карточки.

## 5) Диагностика defer

В runner логируются:

- `message deferred` с `topic`, `attempts`, `reason`, `event`;
- `defer exhausted` при превышении лимита попыток.

Параметр лимита: `KAFKA_DEFER_MAX_ATTEMPTS`.

