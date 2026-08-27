"""
Unit tests for Deduplication Storage Backends (SQLite, JSON, In-Memory).
"""

import asyncio
import os
import tempfile
import time
import pytest

from inkbox_idempotency.schemas import StepCheckpoint, TaskRecord, TaskResult, TaskStatus
from inkbox_idempotency.storage.sqlite_store import SQLiteDeduplicationStore
from inkbox_idempotency.storage.json_store import JsonFileDeduplicationStore
from inkbox_idempotency.storage.memory_store import InMemoryDeduplicationStore


@pytest.fixture(params=["sqlite", "json", "memory"])
def store(request, tmp_path):
    if request.param == "sqlite":
        db_file = tmp_path / "test_store.db"
        s = SQLiteDeduplicationStore(db_path=str(db_file))
    elif request.param == "json":
        json_file = tmp_path / "test_store.json"
        s = JsonFileDeduplicationStore(file_path=str(json_file))
    elif request.param == "memory":
        s = InMemoryDeduplicationStore()
    yield s


@pytest.mark.asyncio
async def test_lease_acquisition_lifecycle(store):
    task_id = "task_001"
    context_id = "ctx_001"
    worker_1 = "worker_1"
    worker_2 = "worker_2"

    # 1. First worker acquires lease
    res1 = await store.try_acquire_lease(task_id, context_id, worker_1, lease_ttl_seconds=2)
    assert res1.acquired is True
    assert res1.status == TaskStatus.EXECUTING
    assert res1.record.task_id == task_id
    assert res1.record.worker_id == worker_1

    # 2. Second worker attempts to acquire while lease is active
    res2 = await store.try_acquire_lease(task_id, context_id, worker_2, lease_ttl_seconds=2)
    assert res2.acquired is False
    assert res2.status == TaskStatus.EXECUTING
    assert res2.reason == "LOCKED_BY_ANOTHER_WORKER"

    # 3. Wait for lease to expire
    await asyncio.sleep(2.1)

    # 4. Second worker steals expired lease
    res3 = await store.try_acquire_lease(task_id, context_id, worker_2, lease_ttl_seconds=2)
    assert res3.acquired is True
    assert res3.record.worker_id == worker_2

    # 5. Record step checkpoint
    cp = StepCheckpoint(step_name="step_a", output={"data": 123})
    saved = await store.record_step_checkpoint(task_id, cp)
    assert saved is True

    record = await store.get(task_id)
    assert "step_a" in record.step_checkpoints
    assert record.step_checkpoints["step_a"].output == {"data": 123}

    # 6. Mark completed
    task_result = TaskResult(
        task_id=task_id,
        context_id=context_id,
        status=TaskStatus.COMPLETED,
        output={"final": "done"},
    )
    completed = await store.mark_completed(task_id, task_result)
    assert completed is True

    # 7. Check that subsequent lease acquisition returns COMPLETED with cached result
    res4 = await store.try_acquire_lease(task_id, context_id, "worker_3", lease_ttl_seconds=2)
    assert res4.acquired is False
    assert res4.status == TaskStatus.COMPLETED
    assert res4.reason == "ALREADY_COMPLETED"
    assert res4.record.result.output == {"final": "done"}


@pytest.mark.asyncio
async def test_cursor_tracking(store):
    assert await store.get_cursor() is None
    await store.set_cursor("cursor_100")
    assert await store.get_cursor() == "cursor_100"
    await store.set_cursor("cursor_200")
    assert await store.get_cursor() == "cursor_200"


@pytest.mark.asyncio
async def test_get_by_context(store):
    await store.try_acquire_lease("t1", "ctx_abc", "w1", 10)
    await store.try_acquire_lease("t2", "ctx_abc", "w1", 10)
    await store.try_acquire_lease("t3", "ctx_other", "w1", 10)

    records = await store.get_by_context("ctx_abc")
    assert len(records) == 2
    task_ids = {r.task_id for r in records}
    assert task_ids == {"t1", "t2"}
