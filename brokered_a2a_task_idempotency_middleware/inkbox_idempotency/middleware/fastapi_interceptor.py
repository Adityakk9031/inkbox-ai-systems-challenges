"""
FastAPI / Starlette Webhook Interceptor for Inkbox A2A Tasks.

Provides route handlers and decorators that intercept incoming Inkbox A2A
webhook deliveries, enforcing idempotency, signature validation, and deduplication.
"""

from __future__ import annotations

import functools
import logging
from typing import Any, Awaitable, Callable, Dict, Optional

from fastapi import APIRouter, Header, HTTPException, Request, status
from fastapi.responses import JSONResponse

from inkbox_idempotency.context import IdempotentExecutionContext
from inkbox_idempotency.manager import InkboxIdempotencyManager
from inkbox_idempotency.schemas import (
    TaskLockContentionError,
    TaskPayload,
    TaskResult,
)

logger = logging.getLogger("inkbox.middleware")

HandlerType = Callable[[IdempotentExecutionContext], Awaitable[Any]]


def create_inkbox_webhook_router(
    idempotency_manager: InkboxIdempotencyManager,
    handlers: Dict[str, HandlerType],
    path: str = "/api/v1/inkbox/a2a/webhook",
    verify_signature: bool = False,
) -> APIRouter:
    """
    Factory creating a FastAPI APIRouter configured to handle Inkbox A2A webhooks.

    Args:
        idempotency_manager: InkboxIdempotencyManager instance
        handlers: Map of action name -> async handler function(ctx)
        path: Webhook endpoint path
        verify_signature: If True, validates HMAC signature via inkbox_client
    """
    router = APIRouter()

    @router.post(path, response_model=TaskResult)
    async def handle_inkbox_webhook(
        payload: TaskPayload,
        request: Request,
        x_inkbox_signature: Optional[str] = Header(None, alias="X-Inkbox-Signature"),
    ):
        # Attach signature from header if not present in body
        if x_inkbox_signature and not payload.signature:
            payload.signature = x_inkbox_signature

        # Verify signature if enabled
        if verify_signature and idempotency_manager.inkbox_client:
            if not idempotency_manager.inkbox_client.verify_payload_signature(payload):
                raise HTTPException(
                    status_code=status.HTTP_401_UNAUTHORIZED,
                    detail="Invalid Inkbox webhook HMAC signature",
                )

        # Lookup action handler
        handler = handlers.get(payload.action)
        if not handler:
            # Check for fallback '*' handler
            handler = handlers.get("*")
            if not handler:
                raise HTTPException(
                    status_code=status.HTTP_404_NOT_FOUND,
                    detail=f"No handler registered for Inkbox action '{payload.action}'",
                )

        try:
            result = await idempotency_manager.handle_task(payload, handler)

            headers = {
                "X-Inkbox-Task-Id": result.task_id,
                "X-Inkbox-Idempotency-Cache": "HIT" if result.cached else "MISS",
                "X-Inkbox-Status": result.status.value,
            }

            return JSONResponse(
                status_code=status.HTTP_200_OK,
                content=result.model_dump(),
                headers=headers,
            )

        except TaskLockContentionError as exc:
            # 429 / 503 indicates in-flight lock contention; broker will retry
            return JSONResponse(
                status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                content={
                    "error": "TaskLockContention",
                    "message": str(exc),
                    "task_id": payload.task_id,
                },
                headers={"Retry-After": "5"},
            )

        except Exception as exc:
            logger.exception(f"Unhandled error processing Inkbox task {payload.task_id}: {exc}")
            return JSONResponse(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                content={
                    "error": type(exc).__name__,
                    "message": str(exc),
                    "task_id": payload.task_id,
                },
            )

    return router


def idempotent_task_webhook(
    idempotency_manager: InkboxIdempotencyManager,
    verify_signature: bool = False,
) -> Callable:
    """
    Decorator for wrapping an individual FastAPI route with Inkbox idempotency guarantees.

    Example:
        @app.post("/tasks/execute")
        @idempotent_task_webhook(manager)
        async def my_task_handler(ctx: IdempotentExecutionContext):
            return {"status": "ok"}
    """

    def decorator(fn: HandlerType) -> Callable:
        @functools.wraps(fn)
        async def wrapper(
            payload: TaskPayload,
            request: Optional[Request] = None,
            x_inkbox_signature: Optional[str] = Header(None, alias="X-Inkbox-Signature"),
            **kwargs: Any,
        ):
            if x_inkbox_signature and not payload.signature:
                payload.signature = x_inkbox_signature

            if verify_signature and idempotency_manager.inkbox_client:
                if not idempotency_manager.inkbox_client.verify_payload_signature(payload):
                    raise HTTPException(
                        status_code=status.HTTP_401_UNAUTHORIZED,
                        detail="Invalid Inkbox webhook HMAC signature",
                    )

            try:
                result = await idempotency_manager.handle_task(payload, fn)
                headers = {
                    "X-Inkbox-Task-Id": result.task_id,
                    "X-Inkbox-Idempotency-Cache": "HIT" if result.cached else "MISS",
                    "X-Inkbox-Status": result.status.value,
                }
                return JSONResponse(
                    status_code=status.HTTP_200_OK,
                    content=result.model_dump(),
                    headers=headers,
                )
            except TaskLockContentionError as exc:
                return JSONResponse(
                    status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                    content={
                        "error": "TaskLockContention",
                        "message": str(exc),
                        "task_id": payload.task_id,
                    },
                    headers={"Retry-After": "5"},
                )

        return wrapper

    return decorator
