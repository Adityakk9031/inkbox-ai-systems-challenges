import time
from dataclasses import dataclass, field
from typing import Any, Dict

@dataclass
class AudioFrame:
    """Represents a single 20ms chunk of audio payload for WebSocket transmission."""
    payload: bytes
    timestamp: float = field(default_factory=time.time)
    is_filler: bool = False
    metadata: Dict[str, Any] = field(default_factory=dict)

@dataclass
class ToolRequest:
    """Represents a tool execution requested by the Voice LLM."""
    call_id: str
    tool_name: str
    params: Dict[str, Any]
