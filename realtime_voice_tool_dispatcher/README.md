# Inkbox Async Voice Tool Dispatcher

Non-Blocking Asynchronous Tool Execution for Real-Time Voice Streaming Agents.

## Problem Solved
During live voice conversations over WebSockets (e.g. OpenAI Realtime API, Asterisk, AWS Chime), voice frames must be continuously transferred every 20ms (50Hz). Executing slow mid-call tools (such as encrypted credential vault lookups or email searches) on the main loop blocks audio frames, causing audio underruns, latency spikes, and severe voice stuttering.

## Key Features
1. **Audio Stream Decoupling**: Offloads tool executions off the primary audio WebSockets loop into an async task queue.
2. **Optimistic Audio Filler Injection**: If tool execution exceeds 250ms, automatically streams a natural dialogue filler (*"Let me check that in your vault, one moment please..."*) over the WebSocket buffer.
3. **Mid-Call Context Merger**: Formats structured results back into the LLM context seamlessly and triggers immediate speech synthesis.
4. **Zero-Stutter Performance**: Max frame impact `< 1.0ms` (far below the `< 50ms` stutter threshold).

## How to Run

### 1. Run the Voice Call Benchmark Simulation
```powershell
cd "d:\inbox challeges\realtime_voice_tool_dispatcher"
python simulated_voice_call_benchmark.py
```

### 2. Run Automated Unit Tests
```powershell
python -m pytest -v
```
