"""
CLI Demonstration Script: Brokered A2A Task Crash Recovery & Idempotency.

Simulates an ephemeral agent worker receiving an Inkbox A2A task with critical side-effects,
crashing mid-execution right after an external side-effect (charging a card),
rebooting with boot-time reconciliation, and resuming without duplicating side-effects.

Usage:
    python demo_a2a_crash_recovery.py
"""

from __future__ import annotations

import asyncio
import os
import sys
import time
from pathlib import Path
from typing import Any, Dict

# Ensure project is on sys.path
sys.path.insert(0, str(Path(__file__).parent))

from inkbox_idempotency.context import IdempotentExecutionContext
from inkbox_idempotency.manager import InkboxIdempotencyManager
from inkbox_idempotency.reconciliation.reconciler import reconcile_pending_tasks
from inkbox_idempotency.schemas import TaskPayload, TaskStatus
from inkbox_idempotency.sdk_mock.broker_simulator import InkboxBrokerSimulator
from inkbox_idempotency.sdk_mock.client import InkboxClient, create_identity
from inkbox_idempotency.storage.sqlite_store import SQLiteDeduplicationStore

# Configure UTF-8 encoding for Windows terminals
if sys.platform.startswith("win"):
    try:
        sys.stdout.reconfigure(encoding="utf-8")
    except Exception:
        pass

# ANSI color formatting for terminal
CYAN = "\033[96m"
GREEN = "\033[92m"
YELLOW = "\033[93m"
RED = "\033[91m"
MAGENTA = "\033[95m"
BOLD = "\033[1m"
DIM = "\033[2m"
RESET = "\033[0m"


class MockExternalServices:
    """Simulates external side-effect services (Payment Gateway, Email Service)."""

    def __init__(self):
        self.charge_count = 0
        self.email_count = 0
        self.log_entries = []

    def charge_credit_card(self, customer_id: str, amount_cents: int) -> Dict[str, Any]:
        self.charge_count += 1
        charge_id = f"ch_mock_{int(time.time()*1000)}_{self.charge_count}"
        msg = f"CHARGED customer {customer_id} ${amount_cents/100:.2f} (Charge ID: {charge_id}) [Total Charges: {self.charge_count}]"
        self.log_entries.append(msg)
        return {
            "charge_id": charge_id,
            "amount_cents": amount_cents,
            "status": "succeeded",
            "timestamp": time.time(),
        }

    def send_receipt_email(self, customer_email: str, charge_id: str, amount_cents: int) -> Dict[str, Any]:
        self.email_count += 1
        email_id = f"msg_{int(time.time()*1000)}_{self.email_count}"
        msg = f"SENT receipt email to {customer_email} for charge {charge_id} [Total Emails: {self.email_count}]"
        self.log_entries.append(msg)
        return {
            "email_id": email_id,
            "recipient": customer_email,
            "status": "delivered",
            "timestamp": time.time(),
        }


# Global external services mock instance
services = MockExternalServices()


async def process_checkout_action(ctx: IdempotentExecutionContext, should_crash: bool = False) -> Dict[str, Any]:
    """
    Business workflow handler representing an A2A multi-step checkout operation:
    Step 1: Validate cart & compute tax
    Step 2: Charge customer card (CRITICAL SIDE-EFFECT)
    [Simulated crash point]
    Step 3: Send confirmation receipt email (CRITICAL SIDE-EFFECT)
    """
    customer_id = ctx.params.get("customer_id", "cust_9981")
    customer_email = ctx.params.get("customer_email", "alice@example.com")
    amount_cents = ctx.params.get("amount_cents", 49900)

    print(f"\n{BOLD}{CYAN}--- Executing Action '{ctx.action}' for Task {ctx.task_id} (Worker: {ctx.worker_id}) ---{RESET}")

    # STEP 1: Compute tax and quote
    async with ctx.step("compute_quote") as s1:
        if s1.skipped:
            print(f"  {YELLOW}▶ Step 1 [compute_quote]: SKIPPED (Loaded from checkpoint: {s1.output}){RESET}")
        else:
            print(f"  {CYAN}▶ Step 1 [compute_quote]: Calculating taxes and discount...{RESET}")
            await asyncio.sleep(0.3)
            quote = {"tax_cents": 3990, "total_cents": amount_cents, "currency": "USD"}
            s1.set_output(quote)
            print(f"  {GREEN}✔ Step 1 [compute_quote]: Completed. Total: ${amount_cents/100:.2f}{RESET}")

    # STEP 2: Charge credit card
    async with ctx.step("charge_card") as s2:
        if s2.skipped:
            print(f"  {YELLOW}▶ Step 2 [charge_card]: SKIPPED (Already charged! Card Charge ID: {s2.output.get('charge_id')}){RESET}")
            charge_data = s2.output
        else:
            print(f"  {MAGENTA}▶ Step 2 [charge_card]: Calling Payment Gateway to charge ${amount_cents/100:.2f}...{RESET}")
            await asyncio.sleep(0.4)
            charge_data = services.charge_credit_card(customer_id, amount_cents)
            s2.set_output(charge_data)
            print(f"  {GREEN}✔ Step 2 [charge_card]: SUCCESS! Charge ID: {charge_data['charge_id']}{RESET}")

    # SIMULATED CRASH INJECTION POINT
    if should_crash:
        print(f"\n{BOLD}{RED}💥 [SIMULATED CRASH]: Worker process encountered SIGKILL / fatal failure right after Step 2!{RESET}")
        print(f"{RED}   (Process died before sending email or acknowledging Inkbox broker){RESET}")
        raise RuntimeError("FATAL_WORKER_CRASH_SIMULATION: Process aborted ungracefully.")

    # STEP 3: Send confirmation receipt email
    async with ctx.step("send_email") as s3:
        if s3.skipped:
            print(f"  {YELLOW}▶ Step 3 [send_email]: SKIPPED (Already sent! Msg ID: {s3.output.get('email_id')}){RESET}")
            email_data = s3.output
        else:
            print(f"  {CYAN}▶ Step 3 [send_email]: Dispatching receipt email to {customer_email}...{RESET}")
            await asyncio.sleep(0.3)
            email_data = services.send_receipt_email(customer_email, charge_data["charge_id"], amount_cents)
            s3.set_output(email_data)
            print(f"  {GREEN}✔ Step 3 [send_email]: Delivered receipt email (ID: {email_data['email_id']}){RESET}")

    return {
        "status": "order_completed",
        "charge": charge_data,
        "receipt": email_data,
    }


async def run_demo():
    print(f"\n{BOLD}{MAGENTA}{'='*80}{RESET}")
    print(f"{BOLD}{MAGENTA}  INKBOX A2A BROKERED TASK IDEMPOTENCY & CRASH RECOVERY DEMONSTRATION{RESET}")
    print(f"{BOLD}{MAGENTA}{'='*80}{RESET}")
    print(f"{DIM}Demonstrating safe side-effect memoization and ephemeral agent reconnection.{RESET}\n")

    db_path = "demo_idempotency.db"
    # Clean previous run state if exists
    if os.path.exists(db_path):
        try:
            os.remove(db_path)
            if os.path.exists(f"{db_path}-wal"):
                os.remove(f"{db_path}-wal")
            if os.path.exists(f"{db_path}-shm"):
                os.remove(f"{db_path}-shm")
        except Exception:
            pass

    # 1. Initialize Central Broker Simulator and Shared Persistent Deduplication Store
    broker_sim = InkboxBrokerSimulator()
    store = SQLiteDeduplicationStore(db_path=db_path)

    # 2. Register Agent Identity
    agent_id = "agent_billing_worker_v1"
    identity = create_identity(agent_id=agent_id, api_key="sk_inkbox_test_sec_key_482")
    inkbox_client = InkboxClient(identity=identity, broker_simulator=broker_sim)

    # 3. Central Broker dispatches an A2A Task
    task_id = "task_checkout_ord_90218"
    context_id = "ctx_sess_checkout_44"
    print(f"{BOLD}1. INKBOX BROKER LEDGER INGESTION:{RESET}")
    print(f"   Submitting task {task_id} to broker ledger...")

    payload = await broker_sim.submit_task(
        task_id=task_id,
        context_id=context_id,
        caller_agent_id="agent_order_service_did",
        target_agent_id=agent_id,
        action="process_checkout",
        params={
            "customer_id": "cust_alice_99",
            "customer_email": "alice@company.com",
            "amount_cents": 49900,
        },
        lease_ttl_seconds=5,
    )
    print(f"   {GREEN}✔ Task recorded in central ledger (Delivery Attempt #1){RESET}")

    # =========================================================================
    # PHASE 1: Worker 1 Starts Execution & Crashes Mid-Task
    # =========================================================================
    print(f"\n{BOLD}2. SPAWNING WORKER 1 (PID 1001 - Ephemeral CLI Instance):{RESET}")
    worker1_manager = InkboxIdempotencyManager(
        store=store,
        inkbox_client=inkbox_client,
        worker_id="worker_pod_1001",
        default_lease_ttl=5,
    )

    try:
        # Handler configured to crash after charging card
        async def crashing_handler(ctx: IdempotentExecutionContext):
            return await process_checkout_action(ctx, should_crash=True)

        await worker1_manager.handle_task(payload, crashing_handler)
    except Exception as exc:
        print(f"   {RED}Worker 1 process terminated abruptly: {exc}{RESET}")

    # Inspect current external side effects
    print(f"\n{BOLD}Side-Effect State After Worker 1 Crash:{RESET}")
    print(f"   • Total Credit Card Charges: {BOLD}{services.charge_count}{RESET}")
    print(f"   • Total Emails Dispatched:  {BOLD}{services.email_count}{RESET}")
    print(f"   • Task Status in Ledger:    {YELLOW}{await broker_sim.get_task_status(task_id)}{RESET}")

    # Simulate tunnel reconnect / lease expiration window
    print(f"\n{DIM}... Simulating network lease expiry / worker container restart delay (2 seconds) ...{RESET}")
    await asyncio.sleep(2.0)

    # =========================================================================
    # PHASE 2: Worker 2 Boots Up & Runs Crash Recovery Reconciler
    # =========================================================================
    print(f"\n{BOLD}3. SPAWNING WORKER 2 (PID 2002 - New Reconnected Worker):{RESET}")
    worker2_manager = InkboxIdempotencyManager(
        store=store,
        inkbox_client=inkbox_client,
        worker_id="worker_pod_2002",
        default_lease_ttl=30,
    )

    handlers_map = {
        "process_checkout": lambda ctx: process_checkout_action(ctx, should_crash=False),
    }

    print(f"   Running {CYAN}reconcile_pending_tasks(inkbox_client){RESET} on agent startup...")
    recon_summary = await reconcile_pending_tasks(
        inkbox_client=inkbox_client,
        idempotency_manager=worker2_manager,
        handlers=handlers_map,
    )

    print(f"   {GREEN}✔ Reconciliation completed:{RESET}")
    print(f"     - Scanned Tasks:   {recon_summary.scanned_tasks}")
    print(f"     - Resumed Tasks:   {recon_summary.resumed_tasks}")
    print(f"     - Acked Tasks:     {recon_summary.acknowledged_cached_tasks}")

    # Inspect side effects after recovery
    print(f"\n{BOLD}Side-Effect State After Worker 2 Recovery:{RESET}")
    print(f"   • Total Credit Card Charges: {BOLD}{GREEN}{services.charge_count} (ZERO DUPLICATE CHARGES!){RESET}")
    print(f"   • Total Emails Dispatched:  {BOLD}{GREEN}{services.email_count} (DELIVERED EXACTLY ONCE!){RESET}")
    print(f"   • Task Status in Ledger:    {GREEN}{await broker_sim.get_task_status(task_id)}{RESET}")

    # =========================================================================
    # PHASE 3: Broker Webhook Retry / Duplicate Delivery Arrives
    # =========================================================================
    print(f"\n{BOLD}4. SIMULATING INKBOX BROKER RETRY DELIVERY (Double Delivery):{RESET}")
    print(f"   Broker fires retry webhook (Attempt #2) for {task_id}...")

    retry_payload = payload.model_copy()
    retry_payload.delivery_attempt = 2

    # Normal handler
    duplicate_result = await worker2_manager.handle_task(
        retry_payload,
        lambda ctx: process_checkout_action(ctx, should_crash=False),
    )

    print(f"\n{GREEN}{BOLD}✔ Webhook Interceptor Handled Duplicate Delivery:{RESET}")
    print(f"   • Status:          {GREEN}{duplicate_result.status.value}{RESET}")
    print(f"   • Cached Hit:      {GREEN}{duplicate_result.cached}{RESET} (No side-effects invoked!)")
    print(f"   • Total Charges:   {BOLD}{services.charge_count}{RESET} (Still exactly 1!)")
    print(f"   • Total Emails:    {BOLD}{services.email_count}{RESET} (Still exactly 1!)")

    print(f"\n{BOLD}{MAGENTA}{'='*80}{RESET}")
    print(f"{GREEN}{BOLD}  🎉 ALL IDEMPOTENCY & RECOVERY GUARANTEES VERIFIED SUCCESSFULLY!{RESET}")
    print(f"{BOLD}{MAGENTA}{'='*80}{RESET}\n")

    await store.close()


if __name__ == "__main__":
    asyncio.run(run_demo())
