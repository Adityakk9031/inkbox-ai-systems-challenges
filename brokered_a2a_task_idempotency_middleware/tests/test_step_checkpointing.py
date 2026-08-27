"""
Tests for step-level side-effect memoization and crash resumption.
"""

import asyncio
import pytest

from inkbox_idempotency.context import IdempotentExecutionContext
from inkbox_idempotency.manager import InkboxIdempotencyManager
from inkbox_idempotency.schemas import TaskPayload, TaskStatus
from inkbox_idempotency.storage.sqlite_store import SQLiteDeduplicationStore


@pytest.mark.asyncio
async def test_step_memoization_on_partial_crash(tmp_path):
    db_file = tmp_path / "test_steps.db"
    store = SQLiteDeduplicationStore(db_path=str(db_file))

    manager1 = InkboxIdempotencyManager(
        store=store,
        worker_id="worker_pid_1",
        default_lease_ttl=1,  # short lease to simulate crash timeout
    )

    side_effects = {
        "step1_runs": 0,
        "step2_runs": 0,
        "step3_runs": 0,
    }

    async def crashing_workflow(ctx: IdempotentExecutionContext):
        # Step 1
        async with ctx.step("step_1") as s1:
            if not s1.skipped:
                side_effects["step1_runs"] += 1
                s1.set_output({"step1": "ok"})

        # Step 2
        async with ctx.step("step_2") as s2:
            if not s2.skipped:
                side_effects["step2_runs"] += 1
                s2.set_output({"step2": "ok"})

        # CRASH before Step 3
        raise RuntimeError("SIMULATED_CRASH_BEFORE_STEP_3")

        # Step 3
        async with ctx.step("step_3") as s3:
            if not s3.skipped:
                side_effects["step3_runs"] += 1
                s3.set_output({"step3": "ok"})

    payload = TaskPayload(
        task_id="task_steps_crash_1",
        context_id="ctx_steps_1",
        caller_agent_id="caller",
        target_agent_id="worker",
        action="multi_step_job",
        params={},
        lease_ttl_seconds=1,
    )

    # First attempt: crashes during step 2 / before step 3
    with pytest.raises(RuntimeError):
        await manager1.handle_task(payload, crashing_workflow)

    assert side_effects["step1_runs"] == 1
    assert side_effects["step2_runs"] == 1
    assert side_effects["step3_runs"] == 0

    # Wait for lease to expire
    await asyncio.sleep(1.2)

    # Second attempt: Worker 2 restarts and resumes workflow
    manager2 = InkboxIdempotencyManager(
        store=store,
        worker_id="worker_pid_2",
        default_lease_ttl=10,
    )

    async def recovered_workflow(ctx: IdempotentExecutionContext):
        # Step 1
        async with ctx.step("step_1") as s1:
            if not s1.skipped:
                side_effects["step1_runs"] += 1
                s1.set_output({"step1": "ok"})

        # Step 2
        async with ctx.step("step_2") as s2:
            if not s2.skipped:
                side_effects["step2_runs"] += 1
                s2.set_output({"step2": "ok"})

        # Step 3
        async with ctx.step("step_3") as s3:
            if not s3.skipped:
                side_effects["step3_runs"] += 1
                s3.set_output({"step3": "ok"})

        return {"final_status": "all_steps_completed"}

    result = await manager2.handle_task(payload, recovered_workflow)

    assert result.status == TaskStatus.COMPLETED
    assert result.output == {"final_status": "all_steps_completed"}

    # CRITICAL: Step 1 and Step 2 were NOT executed again (0 duplicate side effects!)
    assert side_effects["step1_runs"] == 1
    assert side_effects["step2_runs"] == 1
    assert side_effects["step3_runs"] == 1

    await store.close()
