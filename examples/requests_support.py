"""Optional HTTP integration implemented with the normal Python package ecosystem."""

import asyncio

import requests


async def fetch_status(url: str) -> int:
    """Fetch a URL without blocking the bot's asyncio event loop."""
    response = await asyncio.to_thread(requests.get, url, timeout=5)
    response.raise_for_status()
    return response.status_code
