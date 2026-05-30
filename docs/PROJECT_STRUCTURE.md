# Структура проекта (актуальное дерево)

Описание соответствует коду в репозитории. Общее правило для новых фич: **не плодить пустые каталоги** `application/domain/infrastructure`, пока нет устойчивого разделения; предпочитать плоские модули по смыслу задачи.

## Дерево (упрощённо)

```text
connection/
  kaiten/client.py          # HTTP-клиент Kaiten
  kafka/runner.py           # Kafka consumer loop (dedup, defer)
core/
  config.py
  logger.py
  utils/                    # webhook_actor_filter, card_phase, field_ownership, …
microservices/
  npd_workflow_engine/      # Kafka kafka_topic → WebhookHandler → handlers + доменные команды
  npd_domain_engine/        # доменный Kafka-consumer + чеклист / сроки / ответственные (пакеты внутри)
    webhook_payload.py
    checklist_engine/
    scheduling_engine/
    responsible_engine/
  npd_api_report_query/     # сервис: синхронизация отчётности в БД
  npd_log_to_bd/            # сервис: загрузка логов в БД
  bot/                      # сервисы: алерты / подписка (см. compose)
services/
  calendar_calculator/      # timeline updater и смежное
```

Устаревшие в документации пути вроде `api/kaiten_client.py` или корневого `handlers/` **не используются** — клиент в `connection/kaiten/`, базовый workflow-хендлер в `microservices/npd_workflow_engine/handlers/base_handler.py`.

## Поток команд

1. Внешний продьюсер публикует webhook в **`kafka_topic`**.
2. **`npd_workflow_engine`** читает этот топик (consumer group **`KAFKA_GROUP_ID_INGEST`**), нормализует через `webhook_handler.WebhookHandler`, передаёт в `WorkflowRouter` envelope `{ raw, normalized }`; затем публикует доменные команды в **`KAFKA_TOPIC_DOMAIN_COMMANDS_MAIN`** или **`KAFKA_TOPIC_DOMAIN_COMMANDS_TRIGGER`** в зависимости от `MAIN_BOARD_ID` карточки (или один топик, если они совпадают).
3. Два процесса **`npd_domain_engine`** (или один при объединённом топике) последовательно вызывают checklist → scheduling → responsible под одним Redis-lock `card-flow`; триггер-холды координируют с workflow во время переносов.

Топик **`kafka_topic_raw`** в коде по умолчанию больше не используется в основном пайплайне (можно оставить в env для совместимости или побочных задач).

## Docker / точки входа

- См. [`docker_run/run_prod/docker-compose.yml`](../docker_run/run_prod/docker-compose.yml): каждый сервис из compose соответствует пакету `microservices.<имя_пакета>` (например `microservices.npd_domain_engine.entrypoint`).
- `main.py` запускает единый входной пайплайн: `microservices.npd_workflow_engine.entrypoint`.
