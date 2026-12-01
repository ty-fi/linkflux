"""Turn Miniflux entries into stored links, from webhooks or the API sweep."""

from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timedelta, timezone

import httpx
from psycopg_pool import AsyncConnectionPool

from . import db
from .config import Settings
from .extract import entry_url_link, extract_links, host_of, is_noise, text_length
from .miniflux import MinifluxClient

log = logging.getLogger("linkflux")

CURSOR_KEY = "last_entry_id"
FILTERS_KEY = "filter_signature"


async def apply_filter_changes(pool: AsyncConnectionPool, settings: Settings) -> bool:
    """If the filters changed since the last run, purge newly blocked links and re-extract everything.

    Purging covers links from entries Miniflux has already deleted; resetting the cursor makes the
    next sweep re-extract every entry still in Miniflux under the new rules.
    """
    signature = settings.filter_signature
    previous = await db.get_state(pool, FILTERS_KEY)
    if previous == signature:
        return False
    # No signature + existing links = an install from before signatures existed; treat it as changed.
    changed = previous is not None or await db.has_links(pool)
    if changed:
        purged = await db.delete_links_where(
            pool, lambda url: is_noise(url, settings.blocked_domains, settings.block_retailers)
        )
        await db.set_state(pool, CURSOR_KEY, "0")
        log.info("filters changed: purged %s links, re-extracting all entries", purged)
    await db.set_state(pool, FILTERS_KEY, signature)
    return changed


def _parse_time(value: str | None) -> datetime:
    if value:
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
            if parsed.year > 1970:
                return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)
        except ValueError:
            pass
    return datetime.now(timezone.utc)


async def ingest_entry(pool: AsyncConnectionPool, settings: Settings, entry: dict, feed: dict | None) -> int:
    """Extract and store links for one entry. Returns the number of links stored."""
    feed = feed or entry.get("feed") or {}
    entry_url = entry.get("url") or ""
    # The feed's own site (or, failing that, the entry's host) counts as "self".
    site_host = host_of(feed.get("site_url"))
    self_hosts = {site_host} if site_host else {host_of(entry_url)}
    links = extract_links(
        entry.get("content"),
        base_url=entry_url or feed.get("site_url"),
        self_hosts=self_hosts,
        blocked_domains=settings.blocked_domains,
        exclude_self=settings.exclude_self_links,
        block_retailers=settings.block_retailers,
    )
    if settings.include_entry_url and site_host:
        own = entry_url_link(entry_url, entry.get("title"), {site_host}, settings.blocked_domains,
                             settings.block_retailers)
        if own is not None and own.url not in {link.url for link in links}:
            links.insert(0, own)
    published_at = _parse_time(entry.get("published_at") or entry.get("created_at"))
    expired = (settings.retention_days > 0
               and published_at < datetime.now(timezone.utc) - timedelta(days=settings.retention_days))
    if expired:
        links = []  # older than the retention window: store nothing (and clear anything stored before)
    if feed.get("id") and feed.get("category"):
        await db.upsert_feeds(pool, [feed])
    entry_id = int(entry["id"])
    feed_id = int(entry.get("feed_id") or feed.get("id") or 0)
    if expired:
        await db.forget_entry(pool, entry_id)
    else:
        await db.record_entry(
            pool, entry_id=entry_id, feed_id=feed_id, entry_host=host_of(entry_url),
            content_chars=text_length(entry.get("content")), links=len(links), published_at=published_at,
        )
    await db.replace_entry_links(
        pool,
        entry_id=entry_id,
        feed_id=feed_id,
        feed_title=feed.get("title") or "",
        entry_title=entry.get("title") or "",
        entry_url=entry_url,
        published_at=published_at,
        links=links,
    )
    return len(links)


async def ingest_entries(
    pool: AsyncConnectionPool, settings: Settings, pairs: list[tuple[dict, dict | None]], *, refresh: bool = True
) -> int:
    total = 0
    for entry, feed in pairs:
        try:
            total += await ingest_entry(pool, settings, entry, feed)
        except Exception:
            log.exception("failed to ingest entry %s", entry.get("id"))
    if refresh and pairs:
        await refresh_signals(pool, settings)
    return total


async def refresh_signals(pool: AsyncConnectionPool, settings: Settings) -> None:
    changed = await db.refresh_feed_signals(pool, exclude_self=settings.exclude_self_links)
    if changed:
        log.info("feed signals refreshed: %s mentions changed visibility", changed)


async def sweep(pool: AsyncConnectionPool, client: MinifluxClient, settings: Settings) -> dict:
    """Process every entry newer than the stored cursor. The first run is the backfill."""
    # Refresh feed -> folder first, so moving a feed between folders takes effect without reprocessing.
    await db.upsert_feeds(pool, await client.feeds())
    cursor = int(await db.get_state(pool, CURSOR_KEY, "0") or 0)
    entries_seen = links_stored = 0
    while True:
        published_after = (
            int((datetime.now(timezone.utc) - timedelta(days=settings.retention_days)).timestamp())
            if settings.retention_days > 0 else None
        )
        entries = await client.entries_after(cursor, settings.sweep_batch_size, published_after)
        if not entries:
            break
        links_stored += await ingest_entries(pool, settings, [(e, e.get("feed")) for e in entries], refresh=False)
        entries_seen += len(entries)
        cursor = max(int(e["id"]) for e in entries)
        await db.set_state(pool, CURSOR_KEY, str(cursor))
    if entries_seen:
        await refresh_signals(pool, settings)
    await db.set_state(pool, "last_sweep_at", db.utcnow_iso())
    result = {"entries": entries_seen, "links": links_stored, "cursor": cursor}
    log.info("sweep complete: %s", result)
    return result


async def prune_forever(pool: AsyncConnectionPool, settings: Settings) -> None:
    """Enforce RETENTION_DAYS hourly (and once at startup)."""
    while True:
        try:
            result = await db.prune_expired(pool, settings.retention_days)
            if result["mentions"] or result["links"]:
                log.info("pruned past %s-day retention: %s", settings.retention_days, result)
                await refresh_signals(pool, settings)
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("prune failed")
        await asyncio.sleep(3600)


def describe_sweep_error(exc: Exception, settings: Settings) -> str | None:
    """A one-line, actionable explanation for common Miniflux connection problems (None if unknown)."""
    url = settings.miniflux_url
    if isinstance(exc, httpx.ConnectError):
        return (f"can't reach Miniflux at {url} ({exc}). Check MINIFLUX_URL: a container name only works "
                "if linkflux shares Miniflux's Docker network; otherwise use the host's IP and Miniflux's port")
    if isinstance(exc, httpx.TimeoutException):
        return f"Miniflux at {url} didn't respond in time ({type(exc).__name__})"
    if isinstance(exc, httpx.HTTPStatusError):
        code = exc.response.status_code
        if code in (401, 403):
            return f"Miniflux rejected MINIFLUX_API_KEY (HTTP {code}). Create a new key in Settings → API Keys"
        if code == 404:
            return (f"{exc.request.url} returned 404. If Miniflux runs under a path (BASE_URL), "
                    "include it in MINIFLUX_URL")
        return f"Miniflux returned HTTP {code} for {exc.request.url}"
    return None


async def sweep_forever(pool: AsyncConnectionPool, client: MinifluxClient, settings: Settings, lock: asyncio.Lock) -> None:
    interval = max(settings.sweep_interval_minutes, 1) * 60
    retry = 30  # after a failure, retry quickly (30s, 60s, 120s, ...) up to the normal interval
    while True:
        try:
            async with lock:
                await sweep(pool, client, settings)
            retry = 30
            delay = interval
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            delay = min(retry, interval)
            retry *= 2
            reason = describe_sweep_error(exc, settings)
            if reason:
                log.error("sweep failed: %s. Retrying in %ss", reason, delay)
            else:
                log.exception("sweep failed; retrying in %ss", delay)
        await asyncio.sleep(delay)
