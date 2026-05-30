# `npd_log_to_bd` (сервис в Docker: `npd-log-to-bd`)

## Назначение
Сервис инкрементально считывает `.log` файлы и пишет события в PostgreSQL (`app_scheme.logs`) с leader-lock через Redis.

## Иерархия
- `entrypoint.py` — запуск и делегирование в application loop.
- `log_loader_service.py` — текущая рабочая логика парсинга/записи (сохранена без изменения поведения).
- `application/leader_loop_service.py` — orchestration leader-loop.
- `domain/models.py` — типы результата цикла.
- `infrastructure/log_ingest_runner.py` — адаптер вызова загрузчика.

## Поток
```mermaid
flowchart LR
  Entrypoint --> LoopService[LogToBdLeaderLoopService]
  LoopService --> LeaderLock[Redis leader_lock]
  LeaderLock --> Runner[LogIngestRunner]
  Runner --> Loader[log_loader_service.run_once]
  Loader --> Postgres[(Postgres)]
```

## Отладка
- Лог: `logs/log_to_bd/log_to_bd.log`
- Проверить:
  1. доступность Redis (leader lock);
  2. корректность `APP_*` настроек БД;
  3. состояние таблиц `log_to_bd_state` и `logs`.
