"""
Redis-backed Distributed Deduplication Store with Atomic Lua Scripts.

Provides distributed locking and task state coordination for multi-replica agents.
"""

from __future__ import annotations

import json
import time
from typing import List, Optional

from inkbox_idempotency.schemas import (
    LeaseAcquireResult,
    StepCheckpoint,
    TaskRecord,
    TaskResult,
    TaskStatus,
)
from inkbox_idempotency.storage.base import BaseDeduplicationStore

# Lua Script for Atomic Compare-And-Swap Task Lease Acquisition
# NOTE: Lua table constructors with string keys require ['key'] = val syntax for cjson.
LUA_ACQUIRE_LEASE = """
local key = KEYS[1]
local task_id = ARGV[1]
local context_id = ARGV[2]
local worker_id = ARGV[3]
local lease_ttl = tonumber(ARGV[4])
local now = tonumber(ARGV[5])

local existing = redis.call('GET', key)
if not existing then
    local new_rec = {}
    new_rec['task_id'] = task_id
    new_rec['context_id'] = context_id
    new_rec['status'] = 'EXECUTING'
    new_rec['worker_id'] = worker_id
    new_rec['lease_expires_at'] = now + lease_ttl
    new_rec['step_checkpoints'] = {}
    new_rec['created_at'] = now
    new_rec['updated_at'] = now
    local payload = cjson.encode(new_rec)
    redis.call('SET', key, payload)
    return {1, payload, 'NEW'}
end

local rec = cjson.decode(existing)
if rec['status'] == 'COMPLETED' then
    return {0, existing, 'ALREADY_COMPLETED'}
end

if rec['status'] == 'EXECUTING' then
    if rec['lease_expires_at'] and now < rec['lease_expires_at'] and rec['worker_id'] ~= worker_id then
        return {0, existing, 'LOCKED_BY_ANOTHER_WORKER'}
    end
end

rec['status'] = 'EXECUTING'
rec['worker_id'] = worker_id
rec['lease_expires_at'] = now + lease_ttl
rec['updated_at'] = now
local payload = cjson.encode(rec)
redis.call('SET', key, payload)
return {1, payload, 'LEASE_RENEWED_OR_STOLEN'}
"""


class RedisDeduplicationStore(BaseDeduplicationStore):
    """
    Distributed Redis Deduplication Store with atomic Lua scripts.
    """

    def __init__(self, redis_url: str = "redis://localhost:6379/0", key_prefix: str = "inkbox:a2a:"):
        self.redis_url = redis_url
        self.key_prefix = key_prefix
        self._redis_client = None
        self._acquire_script_sha = None

    async def _get_client(self):
        if self._redis_client is None:
            try:
                import redis.asyncio as aioredis
                self._redis_client = aioredis.from_url(self.redis_url, decode_responses=True)
            except ImportError:
                raise RuntimeError("redis package is required to use RedisDeduplicationStore (pip install redis)")
        return self._redis_client

    def _task_key(self, task_id: str) -> str:
        return f"{self.key_prefix}task:{task_id}"

    def _cursor_key(self) -> str:
        return f"{self.key_prefix}ledger:cursor"

    def _raw_to_record(self, raw_json: str) -> TaskRecord:
        data = json.loads(raw_json)
        return TaskRecord.model_validate(data)

    async def get(self, task_id: str) -> Optional[TaskRecord]:
        client = await self._get_client()
        raw = await client.get(self._task_key(task_id))
        return self._raw_to_record(raw) if raw else None

    async def get_by_context(self, context_id: str) -> List[TaskRecord]:
        client = await self._get_client()
        keys = await client.keys(f"{self.key_prefix}task:*")
        results = []
        for k in keys:
            raw = await client.get(k)
            if raw:
                rec = self._raw_to_record(raw)
                if rec.context_id == context_id:
                    results.append(rec)
        results.sort(key=lambda r: r.created_at)
        return results

    async def try_acquire_lease(
        self,
        task_id: str,
        context_id: str,
        worker_id: str,
        lease_ttl_seconds: int,
    ) -> LeaseAcquireResult:
        client = await self._get_client()
        now = time.time()
        key = self._task_key(task_id)

        res = await client.eval(
            LUA_ACQUIRE_LEASE,
            1,
            key,
            task_id,
            context_id,
            worker_id,
            str(lease_ttl_seconds),
            str(now),
        )

        acquired = bool(res[0])
        payload_str = res[1]
        reason = res[2] if len(res) > 2 else None
        rec = self._raw_to_record(payload_str)

        return LeaseAcquireResult(
            acquired=acquired,
            status=rec.status,
            record=rec,
            reason=reason,
        )

    async def renew_lease(
        self,
        task_id: str,
        worker_id: str,
        extend_seconds: int,
    ) -> bool:
        """Renew lease using WATCH for optimistic locking."""
        client = await self._get_client()
        key = self._task_key(task_id)
        async with client.pipeline(transaction=True) as pipe:
            try:
                await pipe.watch(key)
                raw = await pipe.get(key)
                if not raw:
                    await pipe.unwatch()
                    return False
                rec = json.loads(raw)
                if rec.get("worker_id") == worker_id and rec.get("status") == TaskStatus.EXECUTING.value:
                    now = time.time()
                    rec["lease_expires_at"] = now + extend_seconds
                    rec["updated_at"] = now
                    pipe.multi()
                    pipe.set(key, json.dumps(rec))
                    await pipe.execute()
                    return True
                await pipe.unwatch()
                return False
            except Exception:
                return False

    async def record_step_checkpoint(
        self,
        task_id: str,
        checkpoint: StepCheckpoint,
    ) -> bool:
        """Record step checkpoint using WATCH for optimistic locking."""
        client = await self._get_client()
        key = self._task_key(task_id)
        async with client.pipeline(transaction=True) as pipe:
            try:
                await pipe.watch(key)
                raw = await pipe.get(key)
                if not raw:
                    await pipe.unwatch()
                    return False
                rec = json.loads(raw)
                cps = rec.setdefault("step_checkpoints", {})
                cps[checkpoint.step_name] = checkpoint.model_dump()
                rec["updated_at"] = time.time()
                pipe.multi()
                pipe.set(key, json.dumps(rec))
                await pipe.execute()
                return True
            except Exception:
                return False

    async def mark_completed(
        self,
        task_id: str,
        result: TaskResult,
    ) -> bool:
        """Mark task completed using WATCH for optimistic locking."""
        client = await self._get_client()
        key = self._task_key(task_id)
        async with client.pipeline(transaction=True) as pipe:
            try:
                await pipe.watch(key)
                raw = await pipe.get(key)
                if not raw:
                    await pipe.unwatch()
                    return False
                rec = json.loads(raw)
                rec["status"] = TaskStatus.COMPLETED.value
                rec["result"] = result.model_dump()
                rec["error"] = None
                rec["lease_expires_at"] = None
                rec["updated_at"] = time.time()
                pipe.multi()
                pipe.set(key, json.dumps(rec))
                await pipe.execute()
                return True
            except Exception:
                return False

    async def mark_failed(
        self,
        task_id: str,
        error_message: str,
    ) -> bool:
        """Mark task failed using WATCH for optimistic locking."""
        client = await self._get_client()
        key = self._task_key(task_id)
        async with client.pipeline(transaction=True) as pipe:
            try:
                await pipe.watch(key)
                raw = await pipe.get(key)
                if not raw:
                    await pipe.unwatch()
                    return False
                rec = json.loads(raw)
                rec["status"] = TaskStatus.FAILED.value
                rec["error"] = error_message
                rec["lease_expires_at"] = None
                rec["updated_at"] = time.time()
                pipe.multi()
                pipe.set(key, json.dumps(rec))
                await pipe.execute()
                return True
            except Exception:
                return False

    async def list_pending_or_stale(
        self,
        stale_threshold_seconds: Optional[int] = None,
    ) -> List[TaskRecord]:
        client = await self._get_client()
        keys = await client.keys(f"{self.key_prefix}task:*")
        now = time.time()
        results = []
        for k in keys:
            raw = await client.get(k)
            if raw:
                rec = self._raw_to_record(raw)
                if rec.status == TaskStatus.PENDING:
                    results.append(rec)
                elif rec.status == TaskStatus.EXECUTING and rec.lease_expires_at and rec.lease_expires_at < now:
                    results.append(rec)
        return results

    async def get_cursor(self) -> Optional[str]:
        client = await self._get_client()
        return await client.get(self._cursor_key())

    async def set_cursor(self, cursor: str) -> None:
        client = await self._get_client()
        await client.set(self._cursor_key(), cursor)

    async def close(self) -> None:
        if self._redis_client:
            await self._redis_client.aclose()
            self._redis_client = None
