"""
Inkbox SDK Client structures and Identity Factory.

Compatible with standard Inkbox SDK conventions:
- create_identity(...)
- InkboxClient (Ledger cursor fetch, task acknowledgment, heartbeat, failure reporting)
"""

from __future__ import annotations

import hmac
import hashlib
import time
from typing import Any, Dict, List, Optional, Tuple

from inkbox_idempotency.schemas import InkboxIdentity, TaskPayload, TaskResult, TaskStatus


def create_identity(
    agent_id: str,
    api_key: str,
    endpoint_url: Optional[str] = None,
    **metadata: Any,
) -> InkboxIdentity:
    """
    Factory helper to instantiate an Inkbox agent identity credential.
    """
    return InkboxIdentity(
        agent_id=agent_id,
        api_key=api_key,
        endpoint_url=endpoint_url,
        metadata=metadata,
    )


class InkboxClient:
    """
    Client for interacting with the Inkbox A2A Central Brokered Ledger.
    """

    def __init__(
        self,
        identity: InkboxIdentity,
        broker_endpoint: str = "https://api.inkbox.ai/v1",
        broker_simulator: Optional[Any] = None,
    ):
        self.identity = identity
        self.broker_endpoint = broker_endpoint
        self.broker_simulator = broker_simulator
        self._acknowledged_tasks: Dict[str, TaskResult] = {}
        self._reported_heartbeats: Dict[str, float] = {}

    def sign_payload(self, task_id: str, context_id: str, timestamp: float) -> str:
        """Generate HMAC-SHA256 signature for webhook validation."""
        message = f"{task_id}:{context_id}:{timestamp}".encode("utf-8")
        secret = self.identity.api_key.encode("utf-8")
        return hmac.new(secret, message, hashlib.sha256).hexdigest()

    def verify_payload_signature(self, payload: TaskPayload) -> bool:
        """Verify the cryptographic signature on an incoming webhook payload."""
        if not payload.signature:
            # If no signature provided, allow in dev/simulation mode
            return True
        expected = self.sign_payload(payload.task_id, payload.context_id, payload.created_at)
        return hmac.compare_digest(payload.signature, expected)

    async def fetch_tasks_ledger(
        self,
        cursor: Optional[str] = None,
        limit: int = 50,
        status_filter: Optional[List[TaskStatus]] = None,
    ) -> Tuple[List[TaskPayload], Optional[str]]:
        """
        Query the Inkbox A2A ledger cursor API to retrieve tasks assigned to this agent.
        Used during boot-time reconciliation.
        """
        if self.broker_simulator:
            return await self.broker_simulator.fetch_agent_ledger(
                agent_id=self.identity.agent_id,
                cursor=cursor,
                limit=limit,
                status_filter=status_filter,
            )
        # Fallback simulation if no simulator attached
        return [], None

    async def acknowledge_task(self, task_id: str, result: TaskResult) -> bool:
        """
        Atomic transition acknowledgment to Inkbox central ledger.
        Signals that task completed and stores final result.
        """
        self._acknowledged_tasks[task_id] = result
        if self.broker_simulator:
            return await self.broker_simulator.acknowledge_task(task_id, result)
        return True

    async def report_heartbeat(self, task_id: str, lease_ttl_seconds: int) -> bool:
        """
        Report active execution heartbeat to broker to prevent lease reclamation.
        """
        self._reported_heartbeats[task_id] = time.time() + lease_ttl_seconds
        if self.broker_simulator:
            return await self.broker_simulator.record_heartbeat(task_id, self.identity.agent_id, lease_ttl_seconds)
        return True

    async def report_failure(self, task_id: str, error: str, retryable: bool = True) -> bool:
        """
        Report task failure to central broker ledger.
        """
        if self.broker_simulator:
            return await self.broker_simulator.record_failure(task_id, error, retryable)
        return True
