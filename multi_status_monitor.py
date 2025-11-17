#!/usr/bin/env python3
"""
Multi-Provider Status Monitor (async SSE)
- Add providers in PROVIDERS dict as: "Name": "SSE_URL"
- Run: python multi_status_monitor.py
"""

import asyncio
import aiohttp
import json
from datetime import datetime
from typing import Dict, Optional
import traceback
import sys
import math

# -----------------------
# Configuration
# -----------------------
# Replace or add providers here. SSE endpoints required.
# Example: OpenAI SSE stream:
#   "OpenAI": "https://status.openai.com/events.json?stream=true"
# If a provider has no SSE feed, provide a webhook or API instead (not handled by this script).
PROVIDERS: Dict[str, str] = {
    "OpenAI": "https://status.openai.com/events.json?stream=true",
    # Add other providers' SSE endpoints here (if available):
    # "GitHub": "https://www.githubstatus.com/events.json?stream=true",
    # "Stripe": "https://status.stripe.com/events.json?stream=true",
    # "Cloudflare": "https://www.cloudflarestatus.com/events.json?stream=true",
}

# Max number of event IDs to keep per provider to avoid duplicates (bounded memory)
EVENT_CACHE_SIZE = 1000

# Reconnect backoff parameters (seconds)
BACKOFF_BASE = 1.0
BACKOFF_MAX = 300.0

# -----------------------
# Helpers
# -----------------------
def now_ts() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")

def print_event(provider: str, product: str, message: str):
    print(f"[{now_ts()}] Provider: {provider}")
    print(f"Product: {product}")
    print(f"Status: {message}")
    print("-" * 60)

# Simple fixed-size set for seen ids (FIFO)
class FixedSet:
    def __init__(self, limit: int):
        self.limit = limit
        self._order = []
        self._set = set()
    def add(self, item):
        if item in self._set:
            return
        self._order.append(item)
        self._set.add(item)
        if len(self._order) > self.limit:
            old = self._order.pop(0)
            self._set.remove(old)
    def __contains__(self, item):
        return item in self._set

# -----------------------
# SSE parsing
# -----------------------
# Minimal line-based SSE parser (handles 'data:' lines, and multi-line data)
async def read_sse_events(response: aiohttp.ClientResponse):
    """
    Async generator yielding dicts: {"id":..., "event":..., "data": ...}
    """
    data_lines = []
    event_id: Optional[str] = None
    event_type: Optional[str] = None

    async for raw_line in response.content:
        try:
            line = raw_line.decode("utf-8")
        except Exception:
            line = raw_line.decode("latin-1", errors="ignore")

        # split into lines if chunk contained multiple newlines
        for ln in line.splitlines():
            ln = ln.rstrip("\r\n")
            if ln == "":  # blank line -> dispatch event
                if data_lines:
                    data = "\n".join(data_lines)
                    yield {"id": event_id, "event": event_type, "data": data}
                data_lines = []
                event_id = None
                event_type = None
            elif ln.startswith(":"):
                # comment line per SSE spec; ignore
                continue
            else:
                # format: field: value
                if ":" in ln:
                    field, val = ln.split(":", 1)
                    val = val.lstrip()
                else:
                    field = ln
                    val = ""
                if field == "data":
                    data_lines.append(val)
                elif field == "id":
                    event_id = val
                elif field == "event":
                    event_type = val
                # ignore other fields (retry, etc.)

# -----------------------
# Listener per provider
# -----------------------
async def provider_listener(name: str, url: str, session: aiohttp.ClientSession):
    """
    Connects to SSE `url` and yields events (printed).
    Handles reconnects with exponential backoff.
    """
    seen = FixedSet(EVENT_CACHE_SIZE)
    attempt = 0

    while True:
        try:
            attempt += 1
            backoff = min(BACKOFF_BASE * (2 ** (attempt - 1)), BACKOFF_MAX)
            # Use long timeout to keep connection open
            timeout = aiohttp.ClientTimeout(total=None, sock_connect=30, sock_read=None)
            headers = {"Accept": "text/event-stream, text/plain;q=0.9,*/*;q=0.8", "Cache-Control": "no-cache"}
            async with session.get(url, headers=headers, timeout=timeout) as resp:
                if resp.status != 200:
                    # treat non-200 as temporary error and reconnect
                    print(f"[{now_ts()}] {name}: unexpected HTTP status {resp.status} on {url}")
                    # consume small body for diagnostics
                    try:
                        text = await resp.text()
                        print(f"  server response (truncated): {text[:500]}")
                    except Exception:
                        pass
                    await asyncio.sleep(backoff)
                    continue

                # Reset backoff after successful connect
                attempt = 0
                print(f"[{now_ts()}] Connected to {name} SSE stream: {url}")

                async for evt in read_sse_events(resp):
                    # evt is dict with "data" (string), "id", "event"
                    raw = evt.get("data", "").strip()
                    if not raw:
                        continue
                    # Try to parse JSON safely
                    parsed = None
                    try:
                        parsed = json.loads(raw)
                    except Exception:
                        # Many providers prefix data with JSON but sometimes as non-JSON proto.
                        # Try to robustly extract JSON substring.
                        try:
                            # find first '{' and last '}' and json.loads that substring
                            start = raw.find("{")
                            end = raw.rfind("}")
                            if start != -1 and end != -1 and end > start:
                                parsed = json.loads(raw[start:end+1])
                        except Exception:
                            parsed = None

                    # If parsed JSON available, try to extract meaningful fields
                    event_id = evt.get("id") or (parsed.get("id") if isinstance(parsed, dict) else None)
                    if event_id and event_id in seen:
                        continue
                    if event_id:
                        seen.add(event_id)

                    # Heuristics for message extraction (many statuspage events include "payload" or top-level keys)
                    product = "Unknown"
                    message = raw  # fallback to raw data

                    if isinstance(parsed, dict):
                        # Common patterns: "component_name", "components", "incident", "payload"
                        if "component_name" in parsed:
                            product = parsed.get("component_name") or product
                        if "message" in parsed:
                            message = parsed.get("message") or message
                        # statuspage.io often wraps more info under "payload", "incident", or "body"
                        if "payload" in parsed and isinstance(parsed["payload"], dict):
                            payload = parsed["payload"]
                            # payload may contain "components", "status", "body", etc.
                            if "body" in payload:
                                message = payload.get("body") or message
                            if "summary" in payload:
                                message = payload.get("summary") or message
                            if "components" in payload and isinstance(payload["components"], list) and payload["components"]:
                                # example: take first component name
                                comp = payload["components"][0]
                                if isinstance(comp, dict):
                                    product = comp.get("name") or product
                        if "incident" in parsed and isinstance(parsed["incident"], dict):
                            inc = parsed["incident"]
                            message = inc.get("title") or inc.get("shortlink") or message
                            # incident may reference impacted components
                            if "components" in inc and isinstance(inc["components"], list) and inc["components"]:
                                comp0 = inc["components"][0]
                                product = comp0.get("name") if isinstance(comp0, dict) else str(comp0)
                        if "status" in parsed and isinstance(parsed["status"], str):
                            # sometimes status is short text like 'degraded_performance'
                            status_val = parsed.get("status")
                            message = f"{status_val} — {message}"
                    # Print the event (provider, product, message)
                    print_event(name, product, message)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            print(f"[{now_ts()}] {name}: exception in listener: {exc}")
            traceback.print_exc(limit=2)
            # exponential backoff before retry
            attempt = max(1, attempt)
            backoff = min(BACKOFF_BASE * (2 ** (attempt - 1)), BACKOFF_MAX)
            jitter = min(2.0, backoff * 0.1)
            await asyncio.sleep(backoff + (jitter * (0.5 - math.random() if hasattr(math, 'random') else 0)))
            continue

# -----------------------
# Main entry
# -----------------------
async def main():
    if not PROVIDERS:
        print("No providers configured. Edit PROVIDERS dict in the script.")
        return

    async with aiohttp.ClientSession() as session:
        tasks = []
        for name, url in PROVIDERS.items():
            task = asyncio.create_task(provider_listener(name, url, session))
            tasks.append(task)

        # Run until cancelled (Ctrl+C)
        try:
            await asyncio.gather(*tasks)
        except asyncio.CancelledError:
            print("Shutting down listeners...")
        except KeyboardInterrupt:
            print("\nInterrupted — shutting down.")
            for t in tasks:
                t.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\nExiting.")
        sys.exit(0)
