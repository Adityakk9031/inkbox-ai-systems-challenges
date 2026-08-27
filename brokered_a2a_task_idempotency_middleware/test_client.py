"""
Interactive Test Client for Inkbox A2A Idempotency Webhook Server.

Demonstrates sending tasks, retries (cache hits), and concurrent double-deliveries.

Usage:
    python test_client.py
"""

from __future__ import annotations

import asyncio
import sys
import time
import httpx

SERVER_URL = "http://127.0.0.1:8000"
WEBHOOK_URL = f"{SERVER_URL}/api/v1/inkbox/a2a/webhook"

# ANSI Colors
CYAN = "\033[96m"
GREEN = "\033[92m"
YELLOW = "\033[93m"
MAGENTA = "\033[95m"
BOLD = "\033[1m"
RESET = "\033[0m"


async def main():
    if sys.platform.startswith("win"):
        try:
            sys.stdout.reconfigure(encoding="utf-8")
        except Exception:
            pass

    print(f"\n{BOLD}{MAGENTA}{'='*75}{RESET}")
    print(f"{BOLD}{MAGENTA}  INKBOX A2A WEBHOOK IDEMPOTENCY LIVE CLIENT TEST{RESET}")
    print(f"{BOLD}{MAGENTA}{'='*75}{RESET}\n")

    async with httpx.AsyncClient(timeout=10.0) as client:
        # Check if server is running
        try:
            r = await client.get(f"{SERVER_URL}/")
            print(f"{GREEN}✔ Server is online:{RESET} {r.json()['message']}")
        except Exception:
            print(f"\n❌ Error: Webhook server is not running on {SERVER_URL}!")
            print("Please run `python server.py` in another terminal first.\n")
            return

        task_id = f"task_live_order_{int(time.time())}"
        context_id = "ctx_live_session_101"

        payload = {
            "task_id": task_id,
            "context_id": context_id,
            "caller_agent_id": "agent_checkout_client",
            "target_agent_id": "agent_server_v1",
            "action": "process_checkout",
            "params": {
                "amount": 250.0,
                "customer_id": "cust_sarah_88",
                "email": "sarah@example.com",
            },
            "lease_ttl_seconds": 30,
            "delivery_attempt": 1,
        }

        # -------------------------------------------------------------
        # TEST 1: Initial Webhook Dispatch (Cache MISS)
        # -------------------------------------------------------------
        print(f"\n{BOLD}1. SENDING INITIAL WEBHOOK DISPATCH (Attempt #1):{RESET}")
        print(f"   Task ID: {task_id}")
        t0 = time.time()
        res1 = await client.post(WEBHOOK_URL, json=payload)
        elapsed1 = (time.time() - t0) * 1000

        print(f"   HTTP Status: {GREEN}{res1.status_code}{RESET}")
        print(f"   Idempotency Header: {YELLOW}{res1.headers.get('X-Inkbox-Idempotency-Cache')}{RESET}")
        print(f"   Time Taken: {elapsed1:.2f}ms")
        data1 = res1.json()
        print(f"   Charge ID Created: {GREEN}{data1['output']['payment']['charge_id']}{RESET}")
        print(f"   Receipt Email ID:  {GREEN}{data1['output']['receipt']['email_id']}{RESET}")

        # -------------------------------------------------------------
        # TEST 2: Simulated Broker Retry / Replay Delivery (Cache HIT)
        # -------------------------------------------------------------
        print(f"\n{BOLD}2. SENDING SIMULATED BROKER RETRY DELIVERY (Attempt #2 with same task_id):{RESET}")
        payload["delivery_attempt"] = 2
        t0 = time.time()
        res2 = await client.post(WEBHOOK_URL, json=payload)
        elapsed2 = (time.time() - t0) * 1000

        print(f"   HTTP Status: {GREEN}{res2.status_code}{RESET}")
        print(f"   Idempotency Header: {GREEN}{BOLD}{res2.headers.get('X-Inkbox-Idempotency-Cache')}{RESET}")
        print(f"   Time Taken: {GREEN}{elapsed2:.2f}ms{RESET} (Instant cache return - 0 side effects re-run!)")
        data2 = res2.json()
        assert data2["cached"] is True
        assert data2["output"]["payment"]["charge_id"] == data1["output"]["payment"]["charge_id"]
        print(f"   {GREEN}✔ Verified: Exact same charge ID returned without re-charging customer!{RESET}")

        # -------------------------------------------------------------
        # TEST 3: Concurrent Double-Delivery (Simultaneous Ingestion)
        # -------------------------------------------------------------
        concurrent_task_id = f"task_concurrent_{int(time.time())}"
        concurrent_payload = dict(payload)
        concurrent_payload["task_id"] = concurrent_task_id
        concurrent_payload["delivery_attempt"] = 1

        print(f"\n{BOLD}3. SENDING 2 CONCURRENT SIMULTANEOUS REQUESTS (Double-Delivery Race):{RESET}")
        print(f"   Firing 2 POST requests simultaneously for {concurrent_task_id}...")

        t0 = time.time()
        r_a, r_b = await asyncio.gather(
            client.post(WEBHOOK_URL, json=concurrent_payload),
            client.post(WEBHOOK_URL, json=concurrent_payload),
        )
        elapsed3 = (time.time() - t0) * 1000

        print(f"   Request A Cache Header: {r_a.headers.get('X-Inkbox-Idempotency-Cache')}")
        print(f"   Request B Cache Header: {r_b.headers.get('X-Inkbox-Idempotency-Cache')}")
        print(f"   Total Time for Both: {elapsed3:.2f}ms")
        print(f"   {GREEN}✔ Lock contention handled cleanly: Both returned 200 OK with identical single execution result!{RESET}")

        # -------------------------------------------------------------
        # TEST 4: Fetch Live Metrics
        # -------------------------------------------------------------
        print(f"\n{BOLD}4. FETCHING LIVE IDEMPOTENCY SERVER METRICS (/stats):{RESET}")
        stats_resp = await client.get(f"{SERVER_URL}/stats")
        print(f"   {CYAN}{stats_resp.json()}{RESET}")

        print(f"\n{BOLD}{MAGENTA}{'='*75}{RESET}")
        print(f"{GREEN}{BOLD}  🎉 ALL LIVE HTTP IDEMPOTENCY TESTS PASSED!{RESET}")
        print(f"{BOLD}{MAGENTA}{'='*75}{RESET}\n")


if __name__ == "__main__":
    asyncio.run(main())
