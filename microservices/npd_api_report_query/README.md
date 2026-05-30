# `npd_api_report_query` (сервис в Docker: `npd-api-report-query`)

## Назначение
Периодический sync карточек `MAIN_BOARD` в reporting-схему PostgreSQL для аналитических запросов.

## Иерархия
- `entrypoint.py` — thin bootstrap.
- `application/sync_loop_service.py` — orchestration цикла и leader-lock.
- `infrastructure/syncer_gateway.py` — адаптер `MainBoardSyncer`.
- `syncer.py` — проверенная логика синхронизации (оставлена как рабочее ядро).
- `domain/models.py` — модели результатов синка.

## Поток
```mermaid
flowchart LR
  Entrypoint --> Loop[ApiReportQueryLoopService]
  Loop --> LeaderLock[Redis leader_lock]
  Loop --> Gateway[ApiReportSyncerGateway]
  Gateway --> Syncer[MainBoardSyncer]
  Syncer --> Kaiten[(Kaiten API)]
  Syncer --> ReportDb[(Postgres app_scheme)]
```

## Отладка
- Лог: `logs/api_report_query/api_report_query.log`
- Проверить:
  1. `main_board_id` и доступность Kaiten API;
  2. lock `api-report-query` в Redis;
  3. таблицу `kaiten_sync_runs` (статусы `running/completed/failed`).
