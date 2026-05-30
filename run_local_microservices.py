#!/usr/bin/env python3
"""
Локальный запуск всех микросервисов без Docker.

По умолчанию поднимается полный стек: npd-workflow-engine (входной Kafka-топик → нормализация → handlers),
npd-domain-engine (или два процесса main/trigger при split-топиках), оба бота.

При разнесённых топиках (см. KAFKA_TOPIC_DOMAIN_COMMANDS_MAIN / TRIGGER в .env) локально стартуют
``npd-domain-engine-main`` и ``npd-domain-engine-trigger``; имя ``npd-domain-engine`` можно использовать
в --only/--exclude как синоним обоих.

Пример:
    python run_local_microservices.py
    python run_local_microservices.py --only npd-workflow-engine,npd-domain-engine
    python run_local_microservices.py --exclude log-to-bd
"""

from __future__ import annotations

import argparse
import os
import signal
import subprocess
import sys
import time
from pathlib import Path
from typing import Dict, List, Tuple

from dotenv import load_dotenv

_ServiceEnv = Dict[str, str]
_ServiceSpec = Tuple[str, _ServiceEnv]


def _service_specs() -> Dict[str, _ServiceSpec]:
    """Возвращает карту сервис → (module, дополнительные переменные окружения для процесса)."""
    from core.config import settings

    specs: Dict[str, _ServiceSpec] = {
        "npd-workflow-engine": ("microservices.npd_workflow_engine.entrypoint", {}),
        "npd-bot-service": ("microservices.bot.entrypoint", {}),
        "npd-bot-subscription": ("microservices.bot.subscription_entrypoint", {}),
        # "api-report-query": ("microservices.npd_api_report_query.entrypoint", {}),
        # "log-to-bd": ("microservices.npd_log_to_bd.entrypoint", {}),
    }
    split = settings.kafka_topic_domain_commands_publish_trigger != settings.kafka_topic_domain_commands_publish_main
    domain_mod = "microservices.npd_domain_engine.entrypoint"
    if split:
        gm = os.getenv("KAFKA_GROUP_ID_DOMAIN_MAIN") or f"{settings.kafka_group_id_domain}-main"
        gt = os.getenv("KAFKA_GROUP_ID_DOMAIN_TRIGGER") or f"{settings.kafka_group_id_domain}-trigger"
        specs["npd-domain-engine-main"] = (
            domain_mod,
            {
                "KAFKA_TOPIC_DOMAIN_COMMANDS": settings.kafka_topic_domain_commands_publish_main,
                "KAFKA_GROUP_ID_DOMAIN": gm,
            },
        )
        specs["npd-domain-engine-trigger"] = (
            domain_mod,
            {
                "KAFKA_TOPIC_DOMAIN_COMMANDS": settings.kafka_topic_domain_commands_publish_trigger,
                "KAFKA_GROUP_ID_DOMAIN": gt,
            },
        )
    else:
        specs["npd-domain-engine"] = (domain_mod, {})
    return specs


def _split_domain_services(specs: Dict[str, _ServiceSpec]) -> bool:
    return "npd-domain-engine-main" in specs and "npd-domain-engine-trigger" in specs


def _expand_domain_aliases(names: List[str], specs: Dict[str, _ServiceSpec]) -> List[str]:
    if not _split_domain_services(specs):
        return names
    out: List[str] = []
    for name in names:
        if name == "npd-domain-engine":
            out.extend(["npd-domain-engine-main", "npd-domain-engine-trigger"])
        else:
            out.append(name)
    return out


def _expand_exclude_domain(exclude: set, specs: Dict[str, _ServiceSpec]) -> set:
    if not _split_domain_services(specs):
        return exclude
    if "npd-domain-engine" not in exclude:
        return exclude
    result = set(exclude)
    result.discard("npd-domain-engine")
    result.update({"npd-domain-engine-main", "npd-domain-engine-trigger"})
    return result


def _split_csv(value: str) -> List[str]:
    """Разбирает CSV-строку в список непустых значений."""
    if not value:
        return []
    return [item.strip() for item in value.split(",") if item.strip()]


def _build_start_list(specs: Dict[str, _ServiceSpec], only_raw: str, exclude_raw: str) -> List[str]:
    """Формирует итоговый список сервисов для запуска."""
    all_names = list(specs.keys())
    only = _expand_domain_aliases(_split_csv(only_raw), specs)
    exclude = _expand_exclude_domain(set(_split_csv(exclude_raw)), specs)

    if only:
        unknown = [name for name in only if name not in specs]
        if unknown:
            raise ValueError(f"Неизвестные сервисы в --only: {', '.join(unknown)}")
        result = [name for name in only if name not in exclude]
    else:
        result = [name for name in all_names if name not in exclude]

    return result


def _start_process(service_name: str, module_path: str, env_overrides: _ServiceEnv | None = None) -> subprocess.Popen:
    """Запускает отдельный процесс выбранного микросервиса."""
    cmd = [sys.executable, "-m", module_path]
    print(f"[START] {service_name}: {' '.join(cmd)}")
    env = os.environ.copy()
    if env_overrides:
        env.update(env_overrides)
        for k, v in env_overrides.items():
            print(f"        env {k}={v}")
    return subprocess.Popen(
        cmd,
        cwd=os.path.dirname(os.path.abspath(__file__)),
        env=env,
    )


def _load_local_test_env() -> None:
    """Подгружает тестовый .env для локального запуска без Docker."""
    root_dir = Path(__file__).resolve().parent
    env_path = root_dir / "docker_run" / "run_test" / ".env"
    if not env_path.exists():
        example_path = root_dir / "docker_run" / "run_test" / ".env.example"
        if example_path.exists():
            logger_hint = (
                f"Файл {env_path} не найден. "
                f"Скопируйте {example_path} в .env и заполните секреты."
            )
            print(f"[WARN] {logger_hint}")
        return
    load_dotenv(env_path, override=True)


def _terminate_all(processes: Dict[str, subprocess.Popen]) -> None:
    """Останавливает все запущенные процессы микросервисов."""
    if not processes:
        return

    print("\n[STOP] Останавливаем все процессы...")
    for name, proc in processes.items():
        if proc.poll() is None:
            print(f"[STOP] {name} (pid={proc.pid})")
            proc.terminate()

    deadline = time.time() + 8
    while time.time() < deadline:
        alive = [p for p in processes.values() if p.poll() is None]
        if not alive:
            return
        time.sleep(0.2)

    for name, proc in processes.items():
        if proc.poll() is None:
            print(f"[KILL] {name} (pid={proc.pid})")
            proc.kill()


def main() -> int:
    """Точка входа локального запускатора микросервисов."""
    _load_local_test_env()
    parser = argparse.ArgumentParser(description="Запуск NPD микросервисов локально (без Docker).")
    parser.add_argument("--only", default="", help="CSV-список сервисов для запуска")
    parser.add_argument("--exclude", default="", help="CSV-список сервисов для исключения")
    parser.add_argument("--dry-run", action="store_true", help="Показать, что будет запущено, без запуска")
    args = parser.parse_args()

    specs = _service_specs()

    try:
        start_list = _build_start_list(specs, args.only, args.exclude)
    except ValueError as exc:
        print(f"[ERROR] {exc}")
        print(f"[INFO] Доступные сервисы: {', '.join(specs.keys())}")
        return 2

    if not start_list:
        print("[INFO] Нет сервисов для запуска (после фильтров).")
        return 0

    print("[INFO] Будут запущены сервисы:")
    for name in start_list:
        mod, extra = specs[name]
        print(f"  - {name} -> {mod}")
        if extra:
            print(f"      (+ env overrides: {', '.join(extra.keys())})")

    if args.dry_run:
        return 0

    processes: Dict[str, subprocess.Popen] = {}

    def _signal_handler(signum, frame):  # noqa: ARG001
        """Реагирует на SIGINT/SIGTERM и завершает все процессы."""
        _terminate_all(processes)
        raise SystemExit(0)

    signal.signal(signal.SIGINT, _signal_handler)
    signal.signal(signal.SIGTERM, _signal_handler)

    try:
        for name in start_list:
            module_path, env_overrides = specs[name]
            processes[name] = _start_process(name, module_path, env_overrides or None)

        print("[INFO] Все процессы запущены. Нажми Ctrl+C для остановки.")

        while True:
            dead = [(name, proc.returncode) for name, proc in processes.items() if proc.poll() is not None]
            if dead:
                for name, code in dead:
                    print(f"[WARN] Процесс завершился: {name}, code={code}")
                _terminate_all(processes)
                return 1
            time.sleep(1)

    except KeyboardInterrupt:
        _terminate_all(processes)
        return 0
    except Exception as exc:
        print(f"[ERROR] Неожиданная ошибка launcher: {exc}")
        _terminate_all(processes)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
