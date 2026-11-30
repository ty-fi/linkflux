"""Miniflux integration: REST API client and webhook signature verification."""

from __future__ import annotations

import hashlib
import hmac

import httpx


def verify_signature(secret: str, body: bytes, signature: str | None) -> bool:
    """Miniflux signs webhook bodies with hex HMAC-SHA256 in X-Miniflux-Signature."""
    if not secret or not signature:
        return False
    expected = hmac.new(secret.encode(), body, hashlib.sha256).hexdigest()
    return hmac.compare_digest(expected, signature.strip().lower())


class MinifluxClient:
    def __init__(self, base_url: str, api_key: str, *, timeout: float = 30.0, transport=None):
        self._client = httpx.AsyncClient(
            base_url=base_url.rstrip("/"),
            headers={"X-Auth-Token": api_key, "User-Agent": "linkflux"},
            timeout=timeout,
            transport=transport,
        )

    async def entries_after(
        self, after_entry_id: int, limit: int = 100, published_after: int | None = None
    ) -> list[dict]:
        """Entries (any status) with id > after_entry_id, oldest first.

        ``published_after`` (unix seconds) makes Miniflux skip older posts server-side, so a backfill
        over years of history only transfers what's inside the retention window.
        """
        params = {"order": "id", "direction": "asc", "limit": limit}
        if after_entry_id > 0:  # Miniflux rejects after_entry_id=0 on some endpoints
            params["after_entry_id"] = after_entry_id
        if published_after:
            params["published_after"] = published_after
        resp = await self._client.get("/v1/entries", params=params)
        resp.raise_for_status()
        return resp.json().get("entries") or []

    async def feeds(self) -> list[dict]:
        """All feeds, each with its category (folder)."""
        resp = await self._client.get("/v1/feeds")
        resp.raise_for_status()
        return resp.json() or []

    async def aclose(self) -> None:
        await self._client.aclose()
