# 🚀 Inkbox AI Core Platform Extensions

Production-grade distributed systems and real-time audio streaming infrastructure built for the **Inkbox AI Agent Framework**.

---

## 📑 Table of Contents
- [Executive Overview](#-executive-overview)
- [Challenge 1: Brokered A2A Task Idempotency & Ephemeral Crash Recovery](#-challenge-1-brokered-a2a-task-idempotency--ephemeral-crash-recovery)
  - [Problem Statement](#problem-statement)
  - [Architecture & Key Mechanisms](#architecture--key-mechanisms)
  - [Crash Recovery Demo & Execution Evidence](#crash-recovery-demo--execution-evidence)
  - [Unit Test Verification (14/14 Passed)](#unit-test-verification-1414-passed)
  - [How to Run](#how-to-run-challenge-1)
- [Challenge 2: Non-Blocking Async Tool Execution for Realtime Voice Streaming](#-challenge-2-non-blocking-async-tool-execution-for-realtime-voice-streaming)
  - [Problem Statement](#problem-statement-1)
  - [Architecture & Key Mechanisms](#architecture--key-mechanisms-1)
  - [Voice Benchmark Results & Streaming Evidence](#voice-benchmark-results--streaming-evidence)
  - [Unit Test Verification (3/3 Passed)](#unit-test-verification-33-passed)
  - [How to Run](#how-to-run-challenge-2)
- [Repository Structure](#-repository-structure)
- [Quick Start Guide](#-quick-start-guide)

---

## 🌟 Executive Overview

This repository contains implementations for two foundational AI agent engineering challenges:

1. **A2A Task Idempotency Middleware (`brokered_a2a_task_idempotency_middleware`)**: Solves task replay vulnerabilities and duplicate side-effects (e.g. double-charging credit cards) when ephemeral CLI/serverless worker agents crash mid-task.
2. **Real-Time Voice Tool Dispatcher (`realtime_voice_tool_dispatcher`)**: Solves audio stream stuttering, dead air, and buffer underruns during live 50Hz (20ms) WebSocket voice calls when the agent invokes heavy background tools (such as encrypted credential vault lookups or database searches).

---

## 🛡️ Challenge 1: Brokered A2A Task Idempotency & Ephemeral Crash Recovery

### Problem Statement
In distributed Agent-to-Agent (A2A) architectures, tasks are written atomically to a central ledger and delivered to workers via webhook retries (up to 24 hours). If an ephemeral worker agent crashes or loses network mid-execution after performing a critical side effect (e.g. charging a payment gateway), broker retry deliveries would repeat those external side effects, causing double-billing and state corruption.

### Architecture & Key Mechanisms

```
+---------------------------------------------------------------------------------+
|                                Inkbox Central Broker                            |
+---------------------------------------------------------------------------------+
        │ (Webhook Delivery Attempt #1)                 │ (Retry Attempt #2)
        ▼                                               ▼
+───────────────────────────────────+   +───────────────────────────────────+
|     Worker 1 (Crashes mid-task)   |   |     Worker 2 (Reconnected Agent)  |
|                                   |   |                                   |
| 1. Step 1: compute_quote [DONE]   |   | 1. Boot-time Ledger Reconciler    |
| 2. Step 2: charge_card   [DONE]   |   | 2. Query SQLite Checkpoint Store  |
|    💥 CRASH (SIGKILL)             |   | 3. Step 1: SKIPPED (Memoized)     |
|    (No Email, No Broker ACK)      |   | 4. Step 2: SKIPPED (Already Paid) |
+───────────────────────────────────+   | 5. Step 3: send_email    [DONE]   |
                  │                     | 6. ACK Ledger & Cache Result      |
                  ▼                     +───────────────────────────────────+
       [SQLite WAL Checkpoints]                           │
       - Step 1: quote_data                               ▼
       - Step 2: charge_id (ch_mock_...)         [Result: Exactly 1 Charge]
```

- **Pluggable Deduplication Stores**: High-performance backend implementations with ACID safety:
  - **SQLite Store**: WAL mode (`PRAGMA journal_mode=WAL`), busy timeouts, process-safe.
  - **Redis Store**: Atomic Compare-And-Swap via Lua scripts and `WATCH`/`MULTI`/`EXEC` pipelines.
  - **JSON File Store**: Atomic writes via temporary files and rename operations.
  - **In-Memory Store**: `asyncio.Lock` protected for fast unit testing.
- **Step-Level Checkpointing & Memoization**: `ctx.step()` and `ctx.run_step()` memoize individual step outputs. If execution restarts, completed steps are skipped automatically.
- **Distributed Lease Locking**: Automatic lease acquisition prevents dual-worker race conditions. Stolen lease handling safely recovers dead worker locks after timeout.
- **Boot-Time Ledger Reconciliation**: `reconcile_pending_tasks()` scans ledger cursors upon container boot to recover unfinished tasks.
- **FastAPI Webhook Interceptor**: `@idempotent_task_webhook` decorator & router factory with HMAC SHA-256 signature verification and `X-Inkbox-Idempotency-Cache: HIT/MISS` headers.

---

### Crash Recovery Demo & Execution Evidence

#### Phase 1: Worker 1 Charges Card and Crashes
Worker 1 processes `compute_quote`, successfully charges the credit card (`Charge ID: ch_mock_1787746478333_1`), and immediately encounters a fatal process abort (`SIGKILL`).

![Worker 1 Execution & Simulated Crash](assets/images/a2a_crash_recovery_step1.png)

#### Phase 2: Worker 2 Reconnects, Skips Charge & Broker Retry Yields Cache Hit
Worker 2 boots, inspects checkpoints, **skips** Step 1 and Step 2, and dispatches the receipt email. Total credit card charges remain **exactly 1**. When the broker delivers Retry Attempt #2, the interceptor immediately serves `Cached Hit: True` in `<20ms` without re-running any code.

![Worker 2 Safe Recovery & Cache Hit](assets/images/a2a_crash_recovery_step2.png)

---

### Unit Test Verification (14/14 Passed)

Full test coverage spanning SQLite WAL mode, Redis CAS, Memory locks, multi-threaded lease contention, and FastAPI webhook interceptors:

![A2A Idempotency 14 Pytest Passing](assets/images/a2a_pytest_14_passed.png)

```bash
============================= 14 passed in 9.43s =============================
```

---

### How to Run Challenge 1

```powershell
# 1. Run the Crash Recovery CLI Demonstration
cd "brokered_a2a_task_idempotency_middleware"
python demo_a2a_crash_recovery.py

# 2. Run the Full Automated Test Suite (14 Tests)
python -m pytest -v

# 3. Start Live FastAPI Webhook Server & Test Client
# Terminal 1:
python server.py
# Terminal 2:
python test_client.py
```

---

## 🎙️ Challenge 2: Non-Blocking Async Tool Execution for Realtime Voice Streaming

### Problem Statement
During live telephony and WebSockets voice sessions (OpenAI Realtime API / Asterisk / AWS Chime), audio is streamed in continuous 20ms frames (50Hz). When an agent triggers heavy mid-call tools (e.g. fetching 2FA credentials from an encrypted vault or querying email history), executing synchronously on the audio loop blocks frame delivery, causing audio stuttering, robotic voice artifacts, or dropped calls.

### Architecture & Key Mechanisms

```
+─────────────────────────────────────────────────────────────────────────────────+
|                  Real-Time WebSocket Audio Loop (50Hz / 20ms Frames)            |
+─────────────────────────────────────────────────────────────────────────────────+
        │ (Continuous Audio Transmission)
        ├── Frame 1..29: Voice Audio
        │
        ├── Frame 30: Fast Tool (<250ms) ───────────► Instant Result ──► Merge Context
        │
        ├── Frame 70: Heavy Vault Lookup (>250ms)
        │       │
        │       └──► Offload to Async Task Queue (Non-blocking)
        │                 │
        │                 ├── Timeout Check: >250ms elapsed?
        │                 │        ▼
        │                 ├── 🔉 Inject Conversational Filler into Buffer:
        │                 │   "Let me check that in your vault, one moment please..."
        │                 │        ▼
        │                 └── 🔒 Vault Secret Decrypted (900ms)
        │                          ▼
        │                 🧠 Merge into LLM System Context
        │                          ▼
        │                 🔉 Stream Fresh Voice Synthesis Audio
        │
        └── Total Loop Impact: Max Latency < 0.5ms (Constraint: < 50ms)
```

- **Strict Audio Loop Isolation**: Tool requests are offloaded into background tasks using `asyncio.create_task`, decoupling heavy I/O from the 20ms audio event loop.
- **Optimistic Conversational Filler Injection**: If tool execution latency exceeds **250ms**, the dispatcher dynamically synthesizes a natural dialogue filler phrase (e.g., *"Let me check that in your vault, one moment please..."*) into the audio queue to eliminate dead air.
- **Mid-Call Context Merger**: When the background tool completes, the structured result is formatted directly into the LLM system context, immediately triggering updated voice synthesis without breaking audio stream continuity.
- **Sub-Millisecond Loop Jitter**: Stream latency remains `< 0.5ms` per frame, far below the critical 50ms stutter threshold.

---

### Voice Benchmark Results & Streaming Evidence

The benchmark simulation verifies a live WebSocket session with continuous 20ms frame streaming, executing both fast tools (<250ms) and heavy vault lookups (>250ms):

![Voice Stream Benchmark Report](assets/images/voice_benchmark_stream.png)

```
===========================================================================
📊 INKBOX ASYNC VOICE TOOL DISPATCHER - BENCHMARK REPORT
===========================================================================
Total Frames Processed:    175 frames (Target ~175 @ 50Hz)
Average Loop Latency:      0.0148 ms
Max Frame Loop Latency:    0.409 ms (Strict Constraint: < 50.0 ms)
Audio Stutter Events:      0 (Required: 0)
Tools Dispatched:          2
Filler Frames Injected:    25 frames (Optimistic bridging)
Context Merges Completed:  2
✅ BENCHMARK PASSED: Zero audio underruns. Strict WebSocket stream isolation verified!
===========================================================================
```

---

### Unit Test Verification (3/3 Passed)

Automated test suite verifying non-blocking dispatch, filler injection triggers, and error boundary handling:

![Voice Dispatcher 3 Pytest Passing](assets/images/voice_pytest_3_passed.png)

```bash
============================== 3 passed in 1.08s ==============================
```

---

### How to Run Challenge 2

```powershell
# 1. Run the Real-Time Voice Streaming Benchmark Simulation
cd "realtime_voice_tool_dispatcher"
python simulated_voice_call_benchmark.py

# 2. Run Automated Unit Tests (3 Tests)
python -m pytest -v
```

---

## 📁 Repository Structure

```
.
├── .gitignore
├── README.md                                          # Top-level documentation
├── assets/
│   └── images/                                        # Benchmark & test run screenshots
│       ├── a2a_crash_recovery_step1.png
│       ├── a2a_crash_recovery_step2.png
│       ├── a2a_pytest_14_passed.png
│       ├── voice_benchmark_stream.png
│       └── voice_pytest_3_passed.png
│
├── brokered_a2a_task_idempotency_middleware/          # Challenge 1
│   ├── demo_a2a_crash_recovery.py                     # Crash recovery CLI demo
│   ├── server.py                                      # FastAPI webhook server
│   ├── test_client.py                                 # Webhook test harness
│   ├── pyproject.toml
│   ├── requirements.txt
│   ├── inkbox_idempotency/
│   │   ├── schemas.py                                 # Core data models & exceptions
│   │   ├── context.py                                 # StepCheckpoint & IdempotentExecutionContext
│   │   ├── manager.py                                 # InkboxIdempotencyManager engine
│   │   ├── storage/
│   │   │   ├── base.py                                # Abstract store interface
│   │   │   ├── sqlite_store.py                        # SQLite WAL mode store
│   │   │   ├── redis_store.py                         # Redis store with Lua CAS scripts
│   │   │   ├── json_store.py                          # Atomic JSON file store
│   │   │   └── memory_store.py                        # In-memory store
│   │   ├── middleware/
│   │   │   └── fastapi_interceptor.py                 # FastAPI webhook router & decorator
│   │   ├── reconciliation/
│   │   │   └── reconciler.py                          # Boot-time ledger reconciler
│   │   └── sdk_mock/
│   │       ├── client.py                              # InkboxClient mock
│   │       └── broker_simulator.py                    # Central ledger simulator
│   └── tests/
│       ├── test_stores.py                             # Store unit tests (SQLite, JSON, Memory)
│       ├── test_idempotency_manager.py                # Locking & caching tests
│       ├── test_step_checkpointing.py                 # Step memoization tests
│       ├── test_fastapi_interceptor.py                # Webhook router tests
│       └── test_reconciler.py                         # Reconciliation tests
│
└── realtime_voice_tool_dispatcher/                    # Challenge 2
    ├── simulated_voice_call_benchmark.py              # 50Hz WebSocket simulation benchmark
    ├── dispatcher.py                                  # InkboxAsyncVoiceToolDispatcher
    ├── models.py                                      # AudioFrame & ToolRequest models
    ├── tools.py                                       # Encrypted vault & email mock tools
    ├── __init__.py
    └── tests/
        └── test_voice_dispatcher.py                   # Unit tests (fast, slow, error cases)
```

---

## ⚡ Quick Start Guide

### Prerequisites
- Python 3.10+
- Installed packages: `fastapi`, `uvicorn`, `pydantic`, `pytest`, `pytest-asyncio`, `httpx`

```powershell
# Clone the repository
git clone https://github.com/Adityakk9031/inkbox-ai-systems-challenges.git
cd inkbox-ai-systems-challenges

# Run Challenge 1 (A2A Idempotency)
cd brokered_a2a_task_idempotency_middleware
python demo_a2a_crash_recovery.py
python -m pytest -v

# Run Challenge 2 (Voice Tool Dispatcher)
cd ../realtime_voice_tool_dispatcher
python simulated_voice_call_benchmark.py
python -m pytest -v
```
