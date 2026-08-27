"""
Live FastAPI Webhook Server for Inkbox A2A Task Idempotency.

Run with:
    python server.py
"""

from __future__ import annotations

import asyncio
import logging
import time
from typing import Any, Dict

import uvicorn
from fastapi import FastAPI
from fastapi.responses import JSONResponse

from inkbox_idempotency import (
    IdempotentExecutionContext,
    InkboxClient,
    InkboxIdempotencyManager,
    SQLiteDeduplicationStore,
    create_identity,
    create_inkbox_webhook_router,
)

# Setup logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("inkbox.server")

# 1. Initialize Deduplication Store & Inkbox Idempotency Manager
store = SQLiteDeduplicationStore(db_path="server_tasks.db")
identity = create_identity(agent_id="agent_server_v1", api_key="sk_inkbox_live_key_9918")
client = InkboxClient(identity=identity)
manager = InkboxIdempotencyManager(
    store=store,
    inkbox_client=client,
    worker_id="server_worker_node_1",
    default_lease_ttl=30,
)

# 2. Initialize FastAPI Application
app = FastAPI(
    title="Inkbox A2A Task Idempotency Webhook Server",
    description="Live FastAPI server demonstrating brokered A2A task deduplication and step checkpointing.",
    version="1.0.0",
)


# 3. Define Business Handlers with Step-Level Side-Effect Memoization
async def process_checkout(ctx: IdempotentExecutionContext) -> Dict[str, Any]:
    """
    Multi-step checkout handler with side-effect memoization.
    """
    amount = ctx.params.get("amount", 100.0)
    customer_id = ctx.params.get("customer_id", "cust_123")
    email = ctx.params.get("email", "user@example.com")

    # Step 1: Compute Quote / Taxes
    async with ctx.step("validate_and_quote") as s1:
        if not s1.skipped:
            logger.info(f"[{ctx.task_id}] Step 1: Validating cart and calculating total...")
            await asyncio.sleep(0.2)
            s1.set_output({"total": amount * 1.08, "currency": "USD"})

    # Step 2: Irreversible Payment Charge
    async with ctx.step("charge_customer") as s2:
        if not s2.skipped:
            logger.info(f"[{ctx.task_id}] Step 2: Charging {customer_id} ${s1.output['total']:.2f}...")
            await asyncio.sleep(0.3)
            charge_id = f"ch_live_{int(time.time()*1000)}"
            s2.set_output({"charge_id": charge_id, "amount_charged": s1.output["total"], "status": "succeeded"})
        else:
            logger.info(f"[{ctx.task_id}] Step 2: [SKIPPED] Charge already completed: {s2.output.get('charge_id')}")

    # Step 3: Send Email Receipt
    async with ctx.step("send_receipt") as s3:
        if not s3.skipped:
            logger.info(f"[{ctx.task_id}] Step 3: Sending email receipt to {email}...")
            await asyncio.sleep(0.2)
            s3.set_output({"email_id": f"mail_{int(time.time()*1000)}", "recipient": email, "status": "delivered"})
        else:
            logger.info(f"[{ctx.task_id}] Step 3: [SKIPPED] Email already sent: {s3.output.get('email_id')}")

    return {
        "status": "COMPLETED",
        "task_id": ctx.task_id,
        "quote": s1.output,
        "payment": s2.output,
        "receipt": s3.output,
    }


async def echo_action(ctx: IdempotentExecutionContext) -> Dict[str, Any]:
    """Simple test action."""
    return {"echo": ctx.params, "received_at": time.time()}


# 4. Mount Inkbox A2A Webhook Router
webhook_router = create_inkbox_webhook_router(
    idempotency_manager=manager,
    handlers={
        "process_checkout": process_checkout,
        "echo": echo_action,
    },
    path="/api/v1/inkbox/a2a/webhook",
    verify_signature=False,
)
app.include_router(webhook_router)


# 5. Diagnostic & Monitoring Endpoints
@app.get("/")
async def root():
    return {
        "message": "Inkbox A2A Idempotency Webhook Server is running.",
        "docs_url": "/docs",
        "webhook_endpoint": "/api/v1/inkbox/a2a/webhook",
        "registered_actions": ["process_checkout", "echo"],
        "metrics": manager.metrics,
    }


@app.get("/stats")
async def stats():
    return {
        "metrics": manager.metrics,
        "worker_id": manager.worker_id,
    }


if __name__ == "__main__":
    print("\n" + "=" * 70)
    print("  🚀 Starting Inkbox A2A Idempotency Webhook Server on http://127.0.0.1:8000")
    print("  📖 Interactive Swagger API Docs: http://127.0.0.1:8000/docs")
    print("  ⚡ Webhook Endpoint: POST http://127.0.0.1:8000/api/v1/inkbox/a2a/webhook")
    print("=" * 70 + "\n")
    uvicorn.run("server:app", host="127.0.0.1", port=8000, reload=False)
