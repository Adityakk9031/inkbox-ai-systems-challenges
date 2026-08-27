"""
Tests for FastAPI Webhook Interceptor and Decorator.
"""

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from inkbox_idempotency.context import IdempotentExecutionContext
from inkbox_idempotency.manager import InkboxIdempotencyManager
from inkbox_idempotency.middleware.fastapi_interceptor import (
    create_inkbox_webhook_router,
    idempotent_task_webhook,
)
from inkbox_idempotency.schemas import TaskPayload
from inkbox_idempotency.sdk_mock.client import InkboxClient, create_identity
from inkbox_idempotency.storage.memory_store import InMemoryDeduplicationStore


def test_fastapi_webhook_router_and_decorator():
    store = InMemoryDeduplicationStore()
    identity = create_identity("agent_srv", "sk_test_secret_key")
    client = InkboxClient(identity)
    manager = InkboxIdempotencyManager(store=store, inkbox_client=client)

    app = FastAPI()

    execution_count = 0

    async def handle_order(ctx: IdempotentExecutionContext):
        nonlocal execution_count
        execution_count += 1
        return {"order_status": "confirmed", "item": ctx.params.get("item")}

    router = create_inkbox_webhook_router(
        idempotency_manager=manager,
        handlers={"process_order": handle_order},
        path="/api/v1/inkbox/a2a/webhook",
        verify_signature=False,
    )
    app.include_router(router)

    test_client = TestClient(app)

    payload = {
        "task_id": "t_http_101",
        "context_id": "ctx_http_101",
        "caller_agent_id": "caller_agent",
        "target_agent_id": "agent_srv",
        "action": "process_order",
        "params": {"item": "Quantum Computer"},
        "lease_ttl_seconds": 30,
        "delivery_attempt": 1,
    }

    # 1. First POST delivery
    resp1 = test_client.post("/api/v1/inkbox/a2a/webhook", json=payload)
    assert resp1.status_code == 200
    assert resp1.headers["X-Inkbox-Idempotency-Cache"] == "MISS"
    data1 = resp1.json()
    assert data1["status"] == "COMPLETED"
    assert data1["output"]["order_status"] == "confirmed"
    assert execution_count == 1

    # 2. Second duplicate POST delivery (Broker retry)
    payload["delivery_attempt"] = 2
    resp2 = test_client.post("/api/v1/inkbox/a2a/webhook", json=payload)
    assert resp2.status_code == 200
    assert resp2.headers["X-Inkbox-Idempotency-Cache"] == "HIT"
    data2 = resp2.json()
    assert data2["cached"] is True
    assert data2["output"]["order_status"] == "confirmed"
    assert execution_count == 1  # 0 side effects!
