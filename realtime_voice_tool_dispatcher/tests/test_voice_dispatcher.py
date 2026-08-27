import asyncio
import pytest
import sys
from pathlib import Path

# Add parent directory to sys.path
sys.path.insert(0, str(Path(__file__).parent.parent))

from models import ToolRequest, AudioFrame
from dispatcher import InkboxAsyncVoiceToolDispatcher


@pytest.mark.asyncio
async def test_fast_tool_no_filler():
    """Verify that fast tools (< 250ms) complete without injecting filler audio."""
    fillers = []
    merges = []

    async def mock_inject(text: str):
        fillers.append(text)

    async def mock_merge(ctx: dict):
        merges.append(ctx)

    dispatcher = InkboxAsyncVoiceToolDispatcher(
        audio_injection_callback=mock_inject,
        context_merger_callback=mock_merge,
        latency_threshold_ms=250.0,
    )

    req = ToolRequest(
        call_id="call_01",
        tool_name="inkbox_fast_cache_lookup",
        params={}
    )

    task = dispatcher.dispatch(req)
    await task
    await dispatcher.close()

    assert len(fillers) == 0, "Fast tool should NOT trigger filler audio"
    assert len(merges) == 1
    assert merges[0]["tool"] == "inkbox_fast_cache_lookup"
    assert merges[0]["result"]["status"] == "success"
    assert merges[0]["filler_injected"] is False


@pytest.mark.asyncio
async def test_slow_tool_triggers_filler():
    """Verify that slow tools (> 250ms) trigger filler audio and then merge context."""
    fillers = []
    merges = []

    async def mock_inject(text: str):
        fillers.append(text)

    async def mock_merge(ctx: dict):
        merges.append(ctx)

    dispatcher = InkboxAsyncVoiceToolDispatcher(
        audio_injection_callback=mock_inject,
        context_merger_callback=mock_merge,
        latency_threshold_ms=100.0,  # low threshold for fast testing
    )

    req = ToolRequest(
        call_id="call_02",
        tool_name="inkbox_get_vault_secret",
        params={"vault_id": "vlt_test"}
    )

    task = dispatcher.dispatch(req)
    await task
    await dispatcher.close()

    assert len(fillers) == 1, "Slow tool MUST trigger filler audio"
    assert "vault" in fillers[0].lower()
    assert len(merges) == 1
    assert merges[0]["tool"] == "inkbox_get_vault_secret"
    assert merges[0]["result"]["status"] == "success"
    assert merges[0]["filler_injected"] is True


@pytest.mark.asyncio
async def test_unregistered_tool_error_handling():
    """Verify that unregistered tools gracefully merge an error context rather than crashing."""
    fillers = []
    merges = []

    async def mock_inject(text: str):
        fillers.append(text)

    async def mock_merge(ctx: dict):
        merges.append(ctx)

    dispatcher = InkboxAsyncVoiceToolDispatcher(
        audio_injection_callback=mock_inject,
        context_merger_callback=mock_merge,
    )

    req = ToolRequest(
        call_id="call_03",
        tool_name="non_existent_tool",
        params={}
    )

    task = dispatcher.dispatch(req)
    await task
    await dispatcher.close()

    assert len(fillers) == 0
    assert len(merges) == 1
    assert merges[0]["status"] == "error"
    assert "not found" in merges[0]["error"]
