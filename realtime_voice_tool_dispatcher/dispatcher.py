import asyncio
import logging
from typing import Callable, Awaitable, Dict, Any, Optional

from models import ToolRequest
from tools import TOOLS_REGISTRY

logger = logging.getLogger("inkbox.voice.dispatcher")

DEFAULT_FILLER_TEMPLATES = {
    "inkbox_get_vault_secret": "Let me check that in your vault, one moment please...",
    "inkbox_search_emails": "One moment while I look at your emails...",
    "default": "Let me look that up for you, one moment please...",
}

class InkboxAsyncVoiceToolDispatcher:
    """
    Non-blocking event-driven worker bridge.
    Offloads heavy tool execution off the primary audio WebSockets loop.
    Implements optimistic audio filler injection for latencies > 250ms.
    """
    
    def __init__(
        self, 
        audio_injection_callback: Callable[[str], Awaitable[None]], 
        context_merger_callback: Callable[[Dict[str, Any]], Awaitable[None]],
        latency_threshold_ms: float = 250.0,
        filler_templates: Optional[Dict[str, str]] = None,
        tool_registry: Optional[Dict[str, Callable[[dict], Awaitable[dict]]]] = None,
    ):
        self.inject_filler = audio_injection_callback
        self.merge_context = context_merger_callback
        self.latency_threshold_seconds = latency_threshold_ms / 1000.0
        self.filler_templates = filler_templates or DEFAULT_FILLER_TEMPLATES
        self.tool_registry = tool_registry or TOOLS_REGISTRY
        self.active_tasks = set()

    def dispatch(self, request: ToolRequest) -> asyncio.Task:
        """
        Fire-and-forget dispatch from the main WebSocket loop.
        Returns immediately, completely isolating tool execution from the audio stream.
        """
        task = asyncio.create_task(self._execute_with_optimistic_filler(request))
        self.active_tasks.add(task)
        task.add_done_callback(self.active_tasks.discard)
        return task

    def get_filler_text(self, tool_name: str) -> str:
        """Returns a natural dialogue filler phrase for the specific tool lookup."""
        if tool_name in self.filler_templates:
            return self.filler_templates[tool_name]
        
        clean_name = tool_name.replace("inkbox_", "").replace("_", " ")
        return f"One moment while I check your {clean_name}..."

    async def _execute_with_optimistic_filler(self, request: ToolRequest):
        """
        Background task that wraps tool execution. 
        Automatically injects filler audio if the tool latency exceeds threshold (250ms).
        """
        tool_fn = self.tool_registry.get(request.tool_name)
        if not tool_fn:
            logger.error(f"[{request.call_id}] Tool '{request.tool_name}' not registered.")
            await self.merge_context({
                "call_id": request.call_id,
                "tool": request.tool_name,
                "status": "error",
                "error": f"Tool '{request.tool_name}' not found",
            })
            return

        logger.info(f"[{request.call_id}] Starting async execution of {request.tool_name}...")
        
        # Start the heavy tool in background
        tool_task = asyncio.create_task(tool_fn(request.params))
        
        # Wait up to threshold (default 250ms) for the tool to finish optimistically
        done, pending = await asyncio.wait([tool_task], timeout=self.latency_threshold_seconds)
        
        filler_injected = False
        if pending:
            # Latency exceeded threshold! Inject natural filler audio over the WebSocket buffer
            filler_text = self.get_filler_text(request.tool_name)
            filler_injected = True
            
            logger.info(f"[{request.call_id}] ⏳ Latency >250ms detected! Injecting optimistic filler audio: '{filler_text}'")
            try:
                await self.inject_filler(filler_text)
            except Exception as e:
                logger.error(f"[{request.call_id}] Error injecting filler audio: {e}")
            
            # Await the actual tool completion
            try:
                result = await tool_task
            except Exception as e:
                logger.exception(f"[{request.call_id}] Tool execution failed with exception: {e}")
                result = {"status": "error", "error": str(e)}
        else:
            # Finished fast (< 250ms), no filler needed
            try:
                result = done.pop().result()
                logger.info(f"[{request.call_id}] ⚡ Tool {request.tool_name} finished fast (<250ms). Zero filler needed.")
            except Exception as e:
                logger.exception(f"[{request.call_id}] Tool execution failed: {e}")
                result = {"status": "error", "error": str(e)}

        # Mid-Call Context Merger: Format structured result into LLM system context
        logger.info(f"[{request.call_id}] 🔄 Tool complete. Merging context and triggering voice synthesis...")
        try:
            await self.merge_context({
                "call_id": request.call_id,
                "tool": request.tool_name, 
                "result": result,
                "filler_injected": filler_injected
            })
        except Exception as e:
            logger.error(f"[{request.call_id}] Error merging context to LLM: {e}")

    async def close(self):
        """Cancel and clean up any remaining active background tasks."""
        if self.active_tasks:
            for t in list(self.active_tasks):
                t.cancel()
            await asyncio.gather(*self.active_tasks, return_exceptions=True)
            self.active_tasks.clear()
