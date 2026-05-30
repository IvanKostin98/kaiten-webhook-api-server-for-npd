"""Redis-хранилище отложенного глобального каскада по веткам цепочки."""

from __future__ import annotations

import json
import time
from typing import Any, Dict, List, Optional, Tuple

from loguru import logger

from core.config import settings
from connection.redis.runtime import RedisRuntime


class CascadeDebounceStore:
    """Pending-ветки и очередь flush по истечении debounce-окна."""

    def __init__(self, redis_runtime: RedisRuntime) -> None:
        self._redis = redis_runtime

    @property
    def _client(self):
        return getattr(self._redis, "client", None)

    def _state_key(self, chain_root: str) -> str:
        return f"{settings.redis_key_prefix}:cascade:debounce:{chain_root}"

    def _due_key(self) -> str:
        return f"{settings.redis_key_prefix}:cascade:debounce-due"

    @staticmethod
    def branch_due_member(chain_root: str, branch_key: str) -> str:
        """Элемент ZSET: chain_root + разделитель + branch_key."""
        return f"{chain_root}\x1f{branch_key}"

    @staticmethod
    def parse_due_member(member: str) -> Tuple[str, str]:
        parts = str(member).split("\x1f", 1)
        if len(parts) != 2:
            return "", ""
        return parts[0].strip(), parts[1].strip()

    def load_state(self, chain_root: str) -> Dict[str, Any]:
        client = self._client
        if not client:
            return {"branches": {}}
        raw = client.get(self._state_key(chain_root))
        if not raw:
            return {"branches": {}}
        try:
            data = json.loads(raw)
        except json.JSONDecodeError:
            return {"branches": {}}
        if not isinstance(data, dict):
            return {"branches": {}}
        branches = data.get("branches")
        if not isinstance(branches, dict):
            data["branches"] = {}
        return data

    def save_state(self, chain_root: str, state: Dict[str, Any], ttl_sec: int) -> None:
        client = self._client
        if not client:
            return
        payload = json.dumps(state, ensure_ascii=False, separators=(",", ":"))
        ttl = max(int(ttl_sec) + 120, 300)
        client.set(self._state_key(chain_root), payload, ex=ttl)

    def upsert_branch(
        self,
        chain_root: str,
        branch_key: str,
        *,
        anchor_id: str,
        entry_hop: Optional[str],
        flush_at: float,
        version: int,
        ttl_sec: int,
    ) -> None:
        """Создаёт или обновляет ветку и ставит её в ZSET на flush."""
        client = self._client
        if not client:
            return
        state = self.load_state(chain_root)
        branches = state.setdefault("branches", {})
        branches[branch_key] = {
            "anchor_id": str(anchor_id),
            "entry_hop": str(entry_hop) if entry_hop else None,
            "flush_at": float(flush_at),
            "version": int(version),
        }
        self.save_state(chain_root, state, ttl_sec)
        member = self.branch_due_member(chain_root, branch_key)
        client.zadd(self._due_key(), {member: float(flush_at)})

    def prune_branches_where_hop_completed(self, chain_root: str, completed_card_id: str, ttl_sec: int) -> None:
        """Удаляет ветки, ждавшие согласования `completed_card_id` от предка."""
        client = self._client
        if not client:
            return
        cid = str(completed_card_id or "").strip()
        if not cid:
            return
        state = self.load_state(chain_root)
        branches = state.get("branches") or {}
        removed: List[str] = []
        for key, br in list(branches.items()):
            if not isinstance(br, dict):
                continue
            hop = str(br.get("entry_hop") or "").strip()
            anchor = str(br.get("anchor_id") or "").strip()
            if hop == cid and anchor != cid:
                removed.append(key)
        for key in removed:
            del branches[key]
            client.zrem(self._due_key(), self.branch_due_member(chain_root, key))
        if removed:
            if branches:
                self.save_state(chain_root, state, ttl_sec)
            else:
                client.delete(self._state_key(chain_root))

    def remove_branch(self, chain_root: str, branch_key: str, ttl_sec: int) -> None:
        client = self._client
        if not client:
            return
        state = self.load_state(chain_root)
        branches = state.get("branches") or {}
        if branch_key in branches:
            del branches[branch_key]
            if branches:
                self.save_state(chain_root, state, ttl_sec)
            else:
                client.delete(self._state_key(chain_root))
        client.zrem(self._due_key(), self.branch_due_member(chain_root, branch_key))

    def get_branch(self, chain_root: str, branch_key: str) -> Optional[Dict[str, Any]]:
        state = self.load_state(chain_root)
        branch = (state.get("branches") or {}).get(branch_key)
        return dict(branch) if isinstance(branch, dict) else None

    def list_due_members(self, now_ts: Optional[float] = None, limit: int = 32) -> List[Tuple[str, str, float]]:
        """Возвращает [(chain_root, branch_key, flush_at), ...] с наступившим flush_at."""
        client = self._client
        if not client:
            return []
        now = float(now_ts if now_ts is not None else time.time())
        members = client.zrangebyscore(self._due_key(), "-inf", now, start=0, num=max(1, limit))
        result: List[Tuple[str, str, float]] = []
        for member in members:
            chain_root, branch_key = self.parse_due_member(str(member))
            if not chain_root or not branch_key:
                continue
            score = client.zscore(self._due_key(), member)
            result.append((chain_root, branch_key, float(score or now)))
        return result

    def try_claim_flush(self, chain_root: str, branch_key: str, version: int, ttl_sec: int = 120) -> bool:
        """Идемпотентный claim: только один воркер выполняет flush ветки."""
        client = self._client
        if not client:
            return True
        key = f"{settings.redis_key_prefix}:cascade:flush-claim:{chain_root}:{branch_key}:{version}"
        try:
            return bool(client.set(key, "1", nx=True, ex=max(30, ttl_sec)))
        except Exception as exc:
            logger.warning("CascadeDebounce claim degraded: {}", exc)
            return True
