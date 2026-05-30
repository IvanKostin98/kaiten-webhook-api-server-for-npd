# `npd-checklist-engine`

## Назначение
Сервис обрабатывает события по карточкам/чек-листам, готовит metadata по пунктам, назначает участников и поддерживает иерархию пунктов.

## Входные события
- Kafka topic: `settings.kafka_topic_checklist_commands`
- Обрабатываемые события:
  - `card:update`
  - `checklist_item:update`

## Иерархия
- `entrypoint.py` — запуск и опциональный warmup metadata.
- `consumer.py` — Kafka runner.
- `router.py` — lock и делегирование.
- `checklist_manager.py` — фасад совместимости + orchestration.

### Application
- `application/metadata_preparation_service.py` — парсинг/merge metadata и очистка JSON из текста.
- `application/responsible_extraction_service.py` — извлечение ответственных из parent-card.
- `application/membership_service.py` — расчет участников карточки.
- `application/hierarchy_service.py` — создание подпунктов и назначение ответственных.

### Domain
- `domain/models.py` — доменные структуры (`PreparedCardMetadata`).

### Infrastructure
- `infrastructure/metadata_storage_gateway.py` — адаптер Redis/Postgres-хранилища metadata.

## Поток
```mermaid
flowchart LR
  KafkaCommand --> Router[ChecklistRouter]
  Router --> ManagerFacade[ChecklistManager]
  ManagerFacade --> MetadataService[MetadataPreparationService]
  ManagerFacade --> ResponsibleExtraction[ResponsibleExtractionService]
  ManagerFacade --> MembershipService[ChecklistMembershipService]
  ManagerFacade --> HierarchyService[ChecklistHierarchyService]
  ManagerFacade --> MetadataStore[ChecklistMetadataStorageGateway]
```

## Отладка
- Лог: `logs/npd_checklist_engine/npd_checklist_engine.log`
- Сначала проверить:
  1. пришло ли корректное событие в checklist-topic;
  2. есть ли lock `scope=checklist`;
  3. синхронизировалась ли metadata (`metadata_synced=true`);
  4. корректно ли распарсились маркеры вида `[Legal]` или `[Role A]`.
