"""
Unit and integration tests for InkboxIdempotencyManager.
"""

import asyncio
import pytest

from inkbox_idempotency.context import IdempotentExecutionContext
from inkbox_idempotency.manager import InkboxIdempotencyManager
from inkbox_idempotency.schemas import TaskPayload, TaskStatus, TaskLockContentionError
from inkbox_idempotency.sdk_mock.broker_simulator import InkboxBrokerSimulator
from inkbox_idempotency.sdk_mock.client import InkboxClient, create_identity
from inkbox_idempotency.storage.memory_store import InMemoryDeduplicationStore


@pytest.fixture
def test_setup():
    store = InMemoryDeduplicationStore()
    broker = InkboxBrokerSimulator()
    identity = create_identity("agent_test", "sk_test_123")
    client = InkboxClient(identity, broker_simulator=broker)
    manager = InkboxIdempotencyManager(
        store=store,
        inkbox_client=client,
        worker_id="w_test_1",
        default_lease_ttl=10,
        lock_wait_timeout=2.0,
    )
    return store, broker, client, manager


@pytest.mark.asyncio
async def test_idempotent_execution_and_caching(test_setup):
    store, broker, client, manager = test_setup

    execution_count = 0

    async def my_handler(ctx: IdempotentExecutionContext):
        nonlocal execution_count
        execution_count += 1
        return {"processed": True, "count": execution_count}

    payload = TaskPayload(
        task_id="task_idem_1",
        context_id="ctx_idem_1",
        caller_agent_id="caller_1",
        target_agent_id="agent_test",
        action="test_action",
        params={},
    )

    # 1. First execution
    res1 = await manager.handle_task(payload, my_handler)
    assert res1.status == TaskStatus.COMPLETED
    assert res1.output == {"processed": True, "count": 1}
    assert res1.cached is False
    assert execution_count == 1

    # 2. Second execution with same task_id (Simulated broker retry)
    res2 = await manager.handle_task(payload, my_handler)
    assert res2.status == TaskStatus.COMPLETED
    assert res2.output == {"processed": True, "count": 1}  # Same output!
    assert res2.cached is True  # Cached result returned
    assert execution_count == 1  # Underlying handler NOT re-invoked!
    assert manager.metrics["cache_hits"] == 1


@pytest.mark.asyncio
async def test_concurrent_double_delivery_locking(test_setup):
    store, broker, client, manager1 = test_setup

    manager2 = InkboxIdempotencyManager(
        store=store,
        inkbox_client=client,
        worker_id="w_test_2",
        default_lease_ttl=10,
        lock_wait_timeout=3.0,
    )

    execution_count = 0

    async def slow_handler(ctx: IdempotentExecutionContext):
        nonlocal execution_count
        execution_count += 1
        await asyncio.sleep(0.5)
        return {"slow_result": "done"}

    payload = TaskPayload(
        task_id="task_concurrent_1",
        context_id="ctx_concurrent_1",
        caller_agent_id="caller_1",
        target_agent_id="agent_test",
        action="slow_action",
        params={},
    )

    # Launch two concurrent handler requests for the exact same task_id
    res1, res2 = await asyncio.gather(
        manager1.handle_task(payload, slow_handler),
        manager2.handle_task(payload, slow_handler),
    )

    assert execution_count == 1  # Only one worker actually ran the handler!
    assert res1.output == {"slow_result": "done"}
    assert res2.output == {"slow_result": "done"}
    # One was real execution, one was served from lock-wait cache
    assert (res1.cached, res2.cached) in [(False, True), (True, False)]
