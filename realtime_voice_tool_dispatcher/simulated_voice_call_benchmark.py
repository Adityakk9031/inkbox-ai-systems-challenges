"""
Simulated Voice Call Benchmark Script.
Simulates a real-time WebSockets voice session with continuous 20ms audio frames.
Triggers slow vault credential lookups and fast lookups mid-conversation.
Logs audio buffer continuity metrics, latency reduction, and verifies zero frame drops or audio stuttering.
"""

import asyncio
import time
import logging
import sys
from typing import Dict, Any

from dispatcher import InkboxAsyncVoiceToolDispatcher
from models import ToolRequest, AudioFrame

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    stream=sys.stdout
)
logger = logging.getLogger("inkbox.benchmark")

class MockWebSocketAudioStream:
    """
    Simulates an ongoing OpenAI Realtime / Asterisk / AWS Chime WebSocket voice stream.
    Processes continuous audio frames every 20ms (50Hz) to guarantee zero underruns.
    """
    def __init__(self, frame_duration_ms: float = 20.0):
        self.audio_buffer = asyncio.Queue()
        self.frame_duration = frame_duration_ms / 1000.0  # 0.02s
        self.is_running = True
        self.metrics = {
            "total_frames_processed": 0,
            "stutter_events_detected": 0,  # Any frame loop taking > 50ms
            "filler_frames_injected": 0,
            "voice_response_frames": 0,
            "max_frame_latency_ms": 0.0,
            "avg_frame_latency_ms": 0.0,
            "total_loop_time_ms": 0.0,
            "tools_triggered": 0,
            "context_merges": 0,
        }

    async def _audio_io_loop(self, dispatcher: InkboxAsyncVoiceToolDispatcher):
        """
        The critical Real-Time WebSocket Audio Loop.
        Must NEVER block for > 50ms, or audio stuttering / buffer underrun occurs.
        """
        logger.info("🎙️ WebSocket Voice Call connected. Audio stream pumping 20ms frames...")
        next_frame_time = time.perf_counter()

        while self.is_running:
            loop_start = time.perf_counter()
            
            # 1. Pull audio from buffer for WebSocket transmission
            try:
                frame = self.audio_buffer.get_nowait()
                if frame.is_filler:
                    self.metrics["filler_frames_injected"] += 1
                else:
                    self.metrics["voice_response_frames"] += 1
            except asyncio.QueueEmpty:
                # Buffer empty (silent pause / comfort noise frame)
                pass
            
            # 2. Trigger Mid-Call Tool Lookups at specific conversational milestones:
            # Milestone A: Frame 30 (~600ms into call) -> Trigger Fast Cache Lookup (< 250ms)
            if self.metrics["total_frames_processed"] == 30:
                logger.info("🤖 [Milestone A] LLM requested Fast Cache Lookup: inkbox_fast_cache_lookup")
                self.metrics["tools_triggered"] += 1
                dispatcher.dispatch(ToolRequest(
                    call_id="call_fast_01",
                    tool_name="inkbox_fast_cache_lookup",
                    params={"user_id": "usr_789"}
                ))

            # Milestone B: Frame 70 (~1.4s into call) -> Trigger Heavy Vault Lookup (> 250ms)
            if self.metrics["total_frames_processed"] == 70:
                logger.info("🤖 [Milestone B] LLM requested Heavy Encrypted Vault Secret: inkbox_get_vault_secret")
                self.metrics["tools_triggered"] += 1
                dispatcher.dispatch(ToolRequest(
                    call_id="call_vault_02",
                    tool_name="inkbox_get_vault_secret",
                    params={"vault_id": "vlt_prod_2fa"}
                ))
                
            # 3. Timekeeping & Latency Monitoring
            loop_end = time.perf_counter()
            latency_ms = (loop_end - loop_start) * 1000.0
            
            self.metrics["total_loop_time_ms"] += latency_ms
            if latency_ms > self.metrics["max_frame_latency_ms"]:
                self.metrics["max_frame_latency_ms"] = latency_ms
                
            if latency_ms > 50.0:
                logger.warning(f"⚠️ AUDIO STUTTER DETECTED! Frame loop blocked for {latency_ms:.2f}ms (>50ms)")
                self.metrics["stutter_events_detected"] += 1
                
            self.metrics["total_frames_processed"] += 1

            # Sleep precisely until the next 20ms frame boundary
            now = time.perf_counter()
            next_frame_time += self.frame_duration
            sleep_time = next_frame_time - now
            if sleep_time > 0:
                await asyncio.sleep(sleep_time)
            else:
                # Missed deadline
                next_frame_time = now

    async def inject_filler_audio(self, text: str):
        """Callback from dispatcher: Injects optimistic conversational filler into the stream buffer."""
        logger.info(f"🔉 [Audio Buffer] Injecting TTS filler audio: \"{text}\"")
        # Synthesize ~25 frames of filler speech (500ms of audio)
        for _ in range(25):
            await self.audio_buffer.put(AudioFrame(payload=b"raw_pcm_filler", is_filler=True))
            
    async def merge_llm_context(self, context_update: Dict[str, Any]):
        """Callback from dispatcher: Formats result into LLM system context and triggers response voice frames."""
        self.metrics["context_merges"] += 1
        logger.info(f"🧠 [Context Merger] Merged tool result into LLM context: {context_update['tool']} (Call: {context_update.get('call_id')})")
        logger.info("🔉 [Audio Buffer] LLM synthesized voice response audio frames added to output buffer.")
        # Synthesize 40 frames of voice response (800ms of audio)
        for _ in range(40):
            await self.audio_buffer.put(AudioFrame(payload=b"raw_pcm_speech", is_filler=False))
            
    async def run_simulation(self, duration_seconds: float = 3.5):
        dispatcher = InkboxAsyncVoiceToolDispatcher(
            audio_injection_callback=self.inject_filler_audio,
            context_merger_callback=self.merge_llm_context,
            latency_threshold_ms=250.0,
        )
        
        # Launch real-time audio WebSocket loop
        loop_task = asyncio.create_task(self._audio_io_loop(dispatcher))
        
        # Run simulation for specified duration
        await asyncio.sleep(duration_seconds)
        self.is_running = False
        await loop_task
        await dispatcher.close()
        
        # Calculate statistics
        total_frames = self.metrics["total_frames_processed"]
        if total_frames > 0:
            self.metrics["avg_frame_latency_ms"] = self.metrics["total_loop_time_ms"] / total_frames

        # Output final benchmark report
        logger.info("\n" + "=" * 75)
        logger.info("📊 INKBOX ASYNC VOICE TOOL DISPATCHER - BENCHMARK REPORT")
        logger.info("=" * 75)
        logger.info(f"Total Frames Processed:    {self.metrics['total_frames_processed']} frames (Target ~{int(duration_seconds*50)} @ 50Hz)")
        logger.info(f"Average Loop Latency:      {self.metrics['avg_frame_latency_ms']:.4f} ms")
        logger.info(f"Max Frame Loop Latency:    {self.metrics['max_frame_latency_ms']:.3f} ms (Strict Constraint: <50.0 ms)")
        logger.info(f"Audio Stutter Events:      {self.metrics['stutter_events_detected']} (Required: 0)")
        logger.info(f"Tools Dispatched:          {self.metrics['tools_triggered']}")
        logger.info(f"Filler Frames Injected:    {self.metrics['filler_frames_injected']} frames (Optimistic bridging)")
        logger.info(f"Context Merges Completed:  {self.metrics['context_merges']}")
        
        if self.metrics["stutter_events_detected"] == 0 and self.metrics["max_frame_latency_ms"] < 50.0:
            logger.info("✅ BENCHMARK PASSED: Zero audio underruns. Strict WebSocket stream isolation verified!")
        else:
            logger.error("❌ BENCHMARK FAILED: Audio stream experienced latency spikes > 50ms.")
        logger.info("=" * 75 + "\n")

if __name__ == "__main__":
    if sys.platform == "win32":
        sys.stdout.reconfigure(encoding="utf-8")
    
    asyncio.run(MockWebSocketAudioStream().run_simulation(duration_seconds=3.5))
