"""Debounce глобального каскада: ветки, chain_root, flush по таймеру."""

from __future__ import annotations

import time
from typing import Any, Dict, List, Optional, Tuple

from loguru import logger

from core.config import settings
from microservices.npd_domain_engine.scheduling_engine.infrastructure.cascade_debounce_store import (
    CascadeDebounceStore,
)


class SchedulingCascadeDebounceService:
    """Планирует и выполняет отложенный глобальный каскад по веткам цепочки."""

    def __init__(self, scheduler) -> None:
        self.scheduler = scheduler
        self.store = CascadeDebounceStore(scheduler.redis_runtime)

    @property
    def debounce_sec(self) -> int:
        return int(settings.scheduling_cascade_debounce_sec or 0)

    def is_enabled(self) -> bool:
        return self.debounce_sec > 0

    async def resolve_chain_root(self, card_id: str) -> Optional[str]:
        """Карточка на trigger_board: подъём по parents_ids."""
        trigger_board = str(settings.trigger_board_id or "").strip()
        if not trigger_board:
            return None
        visited: set[str] = set()
        current = str(card_id or "").strip()
        while current and current not in visited:
            visited.add(current)
            card = await self.scheduler._get_card_cached(current)
            if not card:
                return None
            if str(card.get("board_id") or "").strip() == trigger_board:
                return current
            parents = card.get("parents_ids") or []
            parent_id = ""
            for raw in parents:
                if isinstance(raw, dict):
                    parent_id = str(raw.get("id") or "").strip()
                else:
                    parent_id = str(raw or "").strip()
                if parent_id:
                    break
            if not parent_id:
                return None
            current = parent_id
        return None

    async def resolve_path_from_root(self, chain_root: str, card_id: str) -> List[str]:
        """Путь [chain_root, ..., card_id] по parents_ids."""
        root = str(chain_root or "").strip()
        target = str(card_id or "").strip()
        if not root or not target:
            return []
        if root == target:
            return [root]
        path_rev = [target]
        visited: set[str] = {target}
        current = target
        while current != root:
            card = await self.scheduler._get_card_cached(current)
            if not card:
                return []
            parents = card.get("parents_ids") or []
            parent_id = ""
            for raw in parents:
                if isinstance(raw, dict):
                    parent_id = str(raw.get("id") or "").strip()
                else:
                    parent_id = str(raw or "").strip()
                if parent_id:
                    break
            if not parent_id or parent_id in visited:
                return []
            path_rev.append(parent_id)
            visited.add(parent_id)
            current = parent_id
        path_rev.reverse()
        return path_rev

    @staticmethod
    def _branch_key(path: List[str]) -> str:
        return ">".join(str(p).strip() for p in path if str(p).strip())

    async def schedule_for_completed_card(self, card_id: str) -> Dict[str, Any]:
        """Регистрирует/обновляет ветки после полного согласования карточки."""
        if not self.is_enabled():
            return {"scheduled": False, "reason": "debounce_disabled"}

        chain_root = await self.resolve_chain_root(card_id)
        if not chain_root:
            return {"scheduled": False, "reason": "no_chain_root"}

        path = await self.resolve_path_from_root(chain_root, card_id)
        if not path or path[-1] != str(card_id):
            return {"scheduled": False, "reason": "path_not_in_chain", "chain_root": chain_root}

        card = await self.scheduler._get_card_cached(card_id)
        if not card:
            return {"scheduled": False, "reason": "card_not_found"}

        successor_ids = await self.scheduler.cascade_service.extract_successor_ids(
            card=card,
            current_card_id=str(card_id),
            cache_context=None,
        )
        flush_at = time.time() + float(self.debounce_sec)
        version = int(time.time() * 1000)
        updated: List[str] = []

        with self.scheduler.redis_runtime.card_lock(chain_root, scope="cascade-debounce") as acquired:
            if not acquired:
                return {"scheduled": False, "reason": "debounce_lock_busy", "chain_root": chain_root}

            self.store.prune_branches_where_hop_completed(chain_root, str(card_id), self.debounce_sec)

            if not successor_ids:
                branch_key = self._branch_key(path)
                self.store.upsert_branch(
                    chain_root,
                    branch_key,
                    anchor_id=str(card_id),
                    entry_hop=None,
                    flush_at=flush_at,
                    version=version,
                    ttl_sec=self.debounce_sec,
                )
                updated.append(branch_key)
            elif len(successor_ids) == 1:
                sid = str(successor_ids[0])
                branch_key = self._branch_key(path + [sid])
                self.store.upsert_branch(
                    chain_root,
                    branch_key,
                    anchor_id=str(card_id),
                    entry_hop=sid,
                    flush_at=flush_at,
                    version=version,
                    ttl_sec=self.debounce_sec,
                )
                updated.append(branch_key)
            else:
                for sid in successor_ids:
                    branch_key = self._branch_key(path + [str(sid)])
                    self.store.upsert_branch(
                        chain_root,
                        branch_key,
                        anchor_id=str(card_id),
                        entry_hop=str(sid),
                        flush_at=flush_at,
                        version=version,
                        ttl_sec=self.debounce_sec,
                    )
                    updated.append(branch_key)

        logger.debug(
            "Process|CascadeDebounceScheduled|chain_root={}|anchor_card={}|branches={}|flush_in_sec={}",
            chain_root,
            card_id,
            len(updated),
            self.debounce_sec,
        )
        return {
            "scheduled": True,
            "chain_root": chain_root,
            "anchor_card_id": str(card_id),
            "branch_keys": updated,
            "flush_at": flush_at,
        }

    async def flush_due_branches(self, limit: int = 32) -> Dict[str, Any]:
        """Выполняет наступившие flush для всех цепочек."""
        if not self.is_enabled():
            return {"flushed": 0, "skipped": 0}

        due = self.store.list_due_members(limit=limit)
        flushed = 0
        skipped = 0
        results: List[Dict[str, Any]] = []

        for chain_root, branch_key, flush_at in due:
            branch = self.store.get_branch(chain_root, branch_key)
            if not branch:
                self.store.remove_branch(chain_root, branch_key, self.debounce_sec)
                skipped += 1
                continue
            if float(branch.get("flush_at") or 0) > time.time():
                skipped += 1
                continue
            version = int(branch.get("version") or 0)
            if not self.store.try_claim_flush(chain_root, branch_key, version, ttl_sec=max(120, self.debounce_sec)):
                skipped += 1
                continue

            anchor_id = str(branch.get("anchor_id") or "").strip()
            entry_hop = branch.get("entry_hop")
            entry_hop_id = str(entry_hop).strip() if entry_hop else None

            with self.scheduler.redis_runtime.card_lock(
                chain_root,
                scope="cascade-debounce-flush",
                blocking_timeout_sec=settings.redis_scheduling_lock_blocking_timeout_sec,
            ) as acquired:
                if not acquired:
                    skipped += 1
                    continue
                outcome = await self.scheduler._execute_debounced_global_cascade(
                    anchor_id,
                    entry_hop_id=entry_hop_id,
                    chain_root=chain_root,
                    branch_key=branch_key,
                )
                results.append(outcome)
                if outcome.get("executed"):
                    flushed += 1
                    self.store.remove_branch(chain_root, branch_key, self.debounce_sec)
                else:
                    skipped += 1

        if flushed:
            logger.info(
                "Debounce cascade flush: executed={}, skipped={}",
                flushed,
                skipped,
            )
        return {"flushed": flushed, "skipped": skipped, "results": results}
