# Brokered A2A Task Idempotency & Ephemeral Reconnection Middleware

> **Solves task replay vulnerabilities, double-delivery storms, and side-effect duplication when ephemeral CLI/serverless agents crash or reconnect during Inkbox Agent-to-Agent (A2A) execution.**

---

## Architecture Overview

```mermaid
flowchart TD
    subgraph InkboxBroker["Inkbox Central Broker Ledger"]
        Ledger[Atomic Task State Ledger]
        WebhookDispatcher[Webhook Delivery Engine (24h Retry SLA)]
    end

    subgraph EphemeralWorker["Ephemeral Worker Agent / CLI Harness"]
        FastAPIWebhook["Webhook Interceptor (FastAPI / ASGI)"]
        IdempotencyMgr["InkboxIdempotencyManager"]
        Reconciler["Crash Recovery Reconciler (Boot-Time)"]
        
        subgraph StorageLayer["Deduplication & State Store"]
            SQLiteStore["SQLite Store (WAL, ACID)"]
            JSONStore["JSON File Store (Atomic Rename)"]
            RedisStore["Redis Store (Lua CAS)"]
            MemStore["In-Memory Store"]
        end
        
        subgraph ExecutionEngine["Idempotent Execution Context"]
            Step1["Step 1: Compute (Memoized Checkpoint)"]
            Step2["Step 2: External Payment (Memoized Checkpoint)"]
            Step3["Step 3: Email Notification (Memoized Checkpoint)"]
        end
    end

    WebhookDispatcher -->|Webhook Ingestion / Retry| FastAPIWebhook
    FastAPIWebhook --> IdempotencyMgr
    Reconciler -->|Boot-Time Ledger Cursor Sync| Ledger
    Reconciler --> IdempotencyMgr
    IdempotencyMgr <--> StorageLayer
    IdempotencyMgr --> ExecutionEngine
    IdempotencyMgr -->|Atomic Acknowledgment / Result| Ledger
```

---

## Core Capabilities

1. **Deduplication Stores**:
   - **SQLite** (`SQLiteDeduplicationStore`): High-concurrency WAL mode, ACID transactions, process-safe lease locking across container/CLI restarts.
   - **JSON File** (`JsonFileDeduplicationStore`): Atomic tempfile write-and-replace for lightweight single-process scripts.
   - **In-Memory** (`InMemoryDeduplicationStore`): Fast asynchronous in-memory dictionary with `asyncio.Lock` for unit testing.
   - **Redis** (`RedisDeduplicationStore`): Distributed atomic Lua compare-and-swap scripts for multi-replica fleets.

2. **Three-Way Webhook Ingestion Protocol**:
   - **`COMPLETED`**: Immediate `200 OK` return with cached `TaskResult` (`X-Inkbox-Idempotency-Cache: HIT`). Underlying side-effects (payment, emails, bash commands) are **never re-run**.
   - **`EXECUTING`**: Double-delivery / concurrent fast-retry lock. Automatically blocks up to `lock_wait_timeout` and returns result when ready, or steals expired lease if prior worker died.
   - **`PENDING` / New**: Acquires worker lease, executes handler with step checkpointing context, persists state as `COMPLETED`, and atomically acknowledges the Inkbox Central Broker Ledger.

3. **Step-Level Side-Effect Checkpointing**:
   - Discrete sub-steps inside multi-step workflows (`async with ctx.step("charge_card") as s: ...`) are memoized.
   - If an ephemeral agent dies midway through Step 3, the resumed execution skips Step 1 and Step 2, preventing duplicate credit card charges or duplicate emails!

4. **Boot-Time Crash Recovery Reconciler**:
   - `reconcile_pending_tasks(inkbox_client, idempotency_manager, handlers)` queries the Inkbox A2A ledger cursor API upon agent startup, finds interrupted tasks, and resumes them cleanly.

---

## Quickstart

### 1. Installation

```bash
cd "d:/inbox challeges/brokered_a2a_task_idempotency_middleware"
pip install -e .
```

### 2. Running the Crash & Recovery CLI Demo

```bash
python demo_a2a_crash_recovery.py
```

### 3. FastAPI Webhook Integration

```python
from fastapi import FastAPI
from inkbox_idempotency import (
    InkboxIdempotencyManager,
    SQLiteDeduplicationStore,
    InkboxClient,
    create_identity,
    create_inkbox_webhook_router,
    IdempotentExecutionContext,
)

app = FastAPI()

# 1. Identity & Idempotency Setup
identity = create_identity(agent_id="agent_order_worker", api_key="sk_inkbox_...")
client = InkboxClient(identity=identity)
store = SQLiteDeduplicationStore(db_path="agent_idempotency.db")
manager = InkboxIdempotencyManager(store=store, inkbox_client=client)

# 2. Define Idempotent Action Handler
async def handle_order(ctx: IdempotentExecutionContext):
    # Step 1: Memoized computation
    async with ctx.step("compute_total") as s1:
        if not s1.skipped:
            total = ctx.params["price"] * ctx.params["qty"]
            s1.set_output({"total": total})

    # Step 2: Irreversible External Side-Effect
    async with ctx.step("charge_customer") as s2:
        if not s2.skipped:
            charge = await payment_gateway.charge(ctx.params["customer_id"], s1.output["total"])
            s2.set_output(charge)

    return {"status": "success", "charge": s2.output}

# 3. Mount Webhook Router
app.include_router(
    create_inkbox_webhook_router(
        idempotency_manager=manager,
        handlers={"process_order": handle_order},
        path="/api/v1/inkbox/a2a/webhook",
    )
)
```

### 4. Running the Test Suite

```bash
pytest -v
```
