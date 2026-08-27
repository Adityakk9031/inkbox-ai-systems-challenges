import asyncio
import random
import logging
from typing import Dict, Any

logger = logging.getLogger("inkbox.voice.tools")

async def inkbox_get_vault_secret(params: dict) -> dict:
    """Mock heavy encrypted vault credential lookup (800ms - 1400ms)."""
    logger.info("🔒 Accessing Inkbox Encrypted Credential Vault...")
    delay = random.uniform(0.8, 1.4)
    await asyncio.sleep(delay)
    return {
        "status": "success", 
        "secret_value": "729-104", 
        "vault_id": params.get("vault_id", "vlt_master"),
        "latency_ms": round(delay * 1000, 1)
    }

async def inkbox_search_emails(params: dict) -> dict:
    """Mock heavy email index search (900ms - 1500ms)."""
    logger.info("📧 Searching Email History Index...")
    delay = random.uniform(0.9, 1.5)
    await asyncio.sleep(delay)
    query = params.get("query", "recent")
    return {
        "status": "success", 
        "results": [
            {"subject": "2FA Confirmation Code", "code": "840291", "date": "2026-08-26"},
            {"subject": "Flight details", "date": "2026-08-25"}
        ], 
        "query": query,
        "latency_ms": round(delay * 1000, 1)
    }

async def inkbox_fast_cache_lookup(params: dict) -> dict:
    """Fast cache lookup (< 50ms) to test instant execution without filler."""
    logger.info("⚡ Performing Fast In-Memory Cache Lookup...")
    await asyncio.sleep(0.04)
    return {
        "status": "success",
        "cached_data": {"user_tier": "VIP_PREMIUM", "agent_status": "ONLINE"},
        "latency_ms": 40.0
    }

TOOLS_REGISTRY = {
    "inkbox_get_vault_secret": inkbox_get_vault_secret,
    "inkbox_search_emails": inkbox_search_emails,
    "inkbox_fast_cache_lookup": inkbox_fast_cache_lookup,
}
