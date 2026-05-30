# -*- coding: utf-8 -*-
"""Схема БД для снапшотов Kaiten в заданной схеме (app_scheme): прогоны синка и сырые данные."""

import re

# Допустимы только идентификаторы PostgreSQL (защита от подстановки в SQL)
_SCHEMA_RE = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]*$")


def validate_schema(schema: str) -> str:
    """Проверяет схему."""
    if not schema or not _SCHEMA_RE.match(schema):
        raise ValueError(f"Недопустимое имя схемы: {schema!r}")
    return schema


def get_create_all_sql(schema: str) -> str:
    """Возвращает SQL для создания таблиц, индексов и вьюх."""
    s = validate_schema(schema)
    return "\n".join([
        f"CREATE SCHEMA IF NOT EXISTS {s};",
        f"""
CREATE TABLE IF NOT EXISTS {s}.kaiten_sync_runs (
    id              SERIAL PRIMARY KEY,
    board_id         BIGINT NOT NULL,
    started_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    finished_at      TIMESTAMPTZ,
    status           TEXT NOT NULL DEFAULT 'running',
    cards_count      INT DEFAULT 0,
    error_message    TEXT
);
""",
        f"""
CREATE TABLE IF NOT EXISTS {s}.kaiten_board_snapshots (
    id              SERIAL PRIMARY KEY,
    run_id          INT NOT NULL REFERENCES {s}.kaiten_sync_runs(id) ON DELETE CASCADE,
    board_id        BIGINT NOT NULL,
    space_id        BIGINT,
    title           TEXT,
    raw_json        JSONB NOT NULL,
    synced_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
""",
        f"""
CREATE TABLE IF NOT EXISTS {s}.kaiten_card_snapshots (
    id              SERIAL PRIMARY KEY,
    run_id          INT NOT NULL REFERENCES {s}.kaiten_sync_runs(id) ON DELETE CASCADE,
    card_id         BIGINT NOT NULL,
    board_id        BIGINT NOT NULL,
    column_id       BIGINT,
    lane_id         BIGINT,
    title           TEXT,
    state           TEXT,
    raw_json        JSONB NOT NULL,
    synced_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
""",
        f"""
CREATE INDEX IF NOT EXISTS idx_kaiten_sync_runs_board_started ON {s}.kaiten_sync_runs(board_id, started_at DESC);
CREATE INDEX IF NOT EXISTS idx_kaiten_board_snapshots_run ON {s}.kaiten_board_snapshots(run_id);
CREATE INDEX IF NOT EXISTS idx_kaiten_card_snapshots_run ON {s}.kaiten_card_snapshots(run_id);
CREATE INDEX IF NOT EXISTS idx_kaiten_card_snapshots_card_run ON {s}.kaiten_card_snapshots(card_id, run_id);
CREATE INDEX IF NOT EXISTS idx_kaiten_card_snapshots_board_run ON {s}.kaiten_card_snapshots(board_id, run_id);
""",
        f"""
CREATE OR REPLACE VIEW {s}.v_kaiten_latest_completed_runs AS
SELECT DISTINCT ON (r.board_id)
    r.id,
    r.board_id,
    r.started_at,
    r.finished_at,
    r.status,
    r.cards_count,
    r.error_message
FROM {s}.kaiten_sync_runs r
WHERE r.status = 'completed'
ORDER BY r.board_id, r.started_at DESC, r.id DESC;
""",
        f"""
CREATE OR REPLACE VIEW {s}.v_kaiten_cards_latest_snapshot AS
SELECT
    c.id,
    c.run_id,
    c.card_id,
    c.board_id,
    c.column_id,
    c.lane_id,
    c.title,
    c.state,
    c.raw_json,
    c.synced_at
FROM {s}.kaiten_card_snapshots c
JOIN {s}.v_kaiten_latest_completed_runs r
  ON r.id = c.run_id;
""",
    ])
