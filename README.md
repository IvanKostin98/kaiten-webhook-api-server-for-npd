# Сервер обработки webhook Kaiten для NPD

Микросервисная система на Python для автоматизации процессов **NPD** (New Product Development) в [Kaiten](https://kaiten.ru):

- приём и маршрутизация webhook-событий через Kafka;
- миграция досок и карточек;
- чек-листы, пересчёт сроков, назначение ответственных;
- синхронизация отчётности и логов в PostgreSQL;
- алерты и подписки в Яндекс.Мессенджере.

## Схема работы

```text
Kaiten (webhook) → Kafka → npd_workflow_engine
                                    ↓
                         доменные команды (Kafka)
                                    ↓
              npd_domain_engine (чек-лист → сроки → ответственные)
                                    ↓
                         Kaiten API + Redis + PostgreSQL
```

Подробнее о структуре кода: [`docs/PROJECT_STRUCTURE.md`](docs/PROJECT_STRUCTURE.md)  
Архитектура и план развития: [`docs/NPD_ARCHITECTURE_AND_PLAN.md`](docs/NPD_ARCHITECTURE_AND_PLAN.md)

## Требования

- Python 3.11+
- Kafka, Redis, PostgreSQL
- API-ключ Kaiten и настроенная доставка webhook в Kafka-топик

## Быстрый старт

### 1. Установка зависимостей

```bash
pip install -r requirements.txt
```

### 2. Настройка окружения

Выберите профиль и скопируйте шаблон:

**Тестовый контур:**

```bash
cp docker_run/run_test/.env.example docker_run/run_test/.env
```

**Боевой контур:**

```bash
cp docker_run/run_prod/.env.example docker_run/run_prod/.env
```

Заполните в `.env`:

- `KAITEN_BASE_URL`, `KAITEN_API_KEY`
- ID пространств, досок и колонок из вашего Kaiten
- параметры Kafka, Redis, PostgreSQL
- при необходимости — `YANDEX_BOT_API_KEY` и `BOT_ADMINS`

> **Важно:** файл `.env` в git не коммитится. В репозитории только `.env.example`.

### 3. Локальный запуск (без Docker)

Скрипт подхватывает `docker_run/run_test/.env`:

```bash
python run_local_microservices.py
```

Запуск отдельных сервисов:

```bash
python run_local_microservices.py --only npd-workflow-engine,npd-domain-engine
python run_local_microservices.py --exclude log-to-bd
```

### 4. Запуск через Docker Compose

**Тест:**

```bash
cd docker_run/run_test
cp .env.example .env
# отредактируйте .env
docker compose up -d --build
```

**Prod:**

```bash
cd docker_run/run_prod
cp .env.example .env
docker compose up -d --build
```

## Микросервисы

| Сервис | Модуль | Назначение |
|--------|--------|------------|
| Workflow | `microservices.npd_workflow_engine` | Webhook → handlers → доменные команды |
| Domain | `microservices.npd_domain_engine` | Чек-листы, сроки, ответственные |
| Report sync | `microservices.npd_api_report_query` | Снапшоты Kaiten в PostgreSQL |
| Log loader | `microservices.npd_log_to_bd` | Загрузка логов в БД |
| Bot alerts | `microservices.bot` | Алерты в Яндекс.Мессенджер |
| Bot subscription | `microservices.bot.subscription_entrypoint` | Подписка через бота |

## Конфигурация

Все настройки — через переменные окружения. Шаблоны с комментариями на русском:

| Файл | Назначение |
|------|------------|
| [`docker_run/run_test/.env.example`](docker_run/run_test/.env.example) | Тестовый профиль |
| [`docker_run/run_prod/.env.example`](docker_run/run_prod/.env.example) | Боевой профиль |
| [`.env.example`](.env.example) | Краткая инструкция, куда копировать |

### Основные группы переменных

| Группа | Ключевые переменные |
|--------|---------------------|
| Kaiten | `KAITEN_BASE_URL`, `KAITEN_API_KEY`, `*_SPACE_ID`, `*_BOARD_ID`, `*_COLUMN_ID` |
| Kafka | `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_TOPIC`, `KAFKA_TOPIC_DOMAIN_COMMANDS_*` |
| Redis | `REDIS_HOST`, `REDIS_PASSWORD`, `REDIS_KEY_PREFIX` |
| PostgreSQL | `POSTGRES_*`, `APP_*`, `CALENDAR_SCHEMA`, `CALENDAR_TABLE` |
| Бот | `YANDEX_BOT_API_KEY`, `BOT_ADMINS` |

### Маппинг ролей ответственных

Соответствие кастомных полей Kaiten и ролей задаётся в `core/config.py` → `field_mapping`.  
Замените `id_100001` … `id_100021` на реальные ID полей из вашего инстанса.

Если поля в Kaiten имеют префикс (например, «NPD Legal»), укажите:

```env
RESPONSIBLE_FIELD_PREFIX=NPD
```

## Структура проекта

```text
connection/          # Kaiten, Kafka, Redis, PostgreSQL
core/                # config, logger, утилиты
microservices/       # workflow, domain, bot, report, log-to-bd
services/            # calendar_calculator (timeline)
docker_run/          # docker-compose + .env.example
docs/                # документация
run_local_microservices.py
```

## Безопасность

- Не коммитьте `.env` — он в `.gitignore`.
- Секреты храните локально или в секретах CI/CD.
- Перед `git push` проверьте: `git status` не показывает `.env`, `*.log`, ключи.
- Если секреты когда-либо попали в файлы — **ротируйте** их в Kaiten, Kafka, Redis, PostgreSQL и Yandex Bot.

## Полезные команды

```bash
# Прогрев metadata чек-листов
python run_metadata_warmup.py

# Ресинхронизация ответственных
python run_responsibles_resync.py

# Тесты (если настроена папка tests/)
python -m pytest tests/pytests -v
```

## Лицензия

При публикации на GitHub добавьте файл `LICENSE`.
