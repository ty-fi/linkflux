"""Link previews: fetch a linked page's OpenGraph metadata (image, title, description).

Links come from arbitrary feeds, so fetching them is a server-side request
forgery risk. Every hop (including redirects) must resolve only to public IP
addresses, responses are capped in size, and only HTML is parsed.
"""

from __future__ import annotations

import asyncio
import ipaddress
import logging
import socket
from dataclasses import dataclass
from urllib.parse import urljoin, urlsplit

import httpx
from psycopg_pool import AsyncConnectionPool
from selectolax.lexbor import LexborHTMLParser

from . import db
from .config import Settings
from .extract import squash

log = logging.getLogger("linkflux")

MAX_BYTES = 1_000_000
MAX_IMAGE_BYTES = 5_000_000
# Raster formats only: SVG can carry script, and images are served from linkflux's own origin.
IMAGE_TYPES = ("image/jpeg", "image/png", "image/gif", "image/webp", "image/avif")
MAX_REDIRECTS = 5
TIMEOUT = httpx.Timeout(10.0, connect=5.0)
DEADLINE = 15.0  # total seconds per page, so a slow drip-feeding server can't stall a batch
USER_AGENT = "Mozilla/5.0 (compatible; linkflux/0.3; +https://github.com/ty-fi/linkflux)"


@dataclass(frozen=True)
class Preview:
    title: str = ""
    description: str = ""
    image: str = ""
    site_name: str = ""


class BlockedAddress(Exception):
    pass


def _meta(tree: LexborHTMLParser, *keys: str) -> str:
    for key in keys:
        for attr in ("property", "name"):
            node = tree.css_first(f'meta[{attr}="{key}"]')
            if node is not None:
                value = squash(node.attributes.get("content"))
                if value:
                    return value
    return ""


def parse_preview(html: str, page_url: str) -> Preview:
    tree = LexborHTMLParser(html)
    title = _meta(tree, "og:title", "twitter:title")
    if not title:
        node = tree.css_first("title")
        title = squash(node.text()) if node is not None else ""
    image = _meta(tree, "og:image:secure_url", "og:image", "og:image:url", "twitter:image", "twitter:image:src")
    if image:
        image = urljoin(page_url, image)
        if urlsplit(image).scheme not in ("http", "https"):
            image = ""
    return Preview(
        title=title[:300],
        description=_meta(tree, "og:description", "twitter:description", "description")[:500],
        image=image[:2000],
        site_name=_meta(tree, "og:site_name")[:200],
    )


def is_public_ip(address: str) -> bool:
    ip = ipaddress.ip_address(address)
    if isinstance(ip, ipaddress.IPv6Address) and ip.ipv4_mapped:
        ip = ip.ipv4_mapped
    return ip.is_global and not ip.is_multicast


async def check_public_host(host: str) -> None:
    """Raise BlockedAddress unless every address ``host`` resolves to is public."""
    try:
        infos = await asyncio.get_running_loop().getaddrinfo(host, None, type=socket.SOCK_STREAM)
    except socket.gaierror as exc:
        raise BlockedAddress(f"cannot resolve {host}: {exc}") from exc
    addresses = {info[4][0] for info in infos}
    if not addresses or not all(is_public_ip(a) for a in addresses):
        raise BlockedAddress(f"{host} resolves to a non-public address")


@dataclass(frozen=True)
class Fetched:
    url: str
    content_type: str
    body: bytes
    encoding: str | None


async def guarded_get(
    client: httpx.AsyncClient, url: str, *, accept, max_bytes: int, check_host=None,
    headers: dict | None = None,
) -> Fetched | None:
    """GET ``url``, checking every redirect hop resolves publicly.

    Returns None when the response's content type isn't accepted by ``accept(content_type)``;
    the body is read up to ``max_bytes`` + 1 bytes, so callers can tell when it was cut off.
    """
    check_host = check_host or check_public_host
    for _ in range(MAX_REDIRECTS + 1):
        parts = urlsplit(url)
        if parts.scheme not in ("http", "https") or not parts.hostname:
            raise BlockedAddress(f"unsupported URL {url}")
        await check_host(parts.hostname)
        async with client.stream("GET", url, headers=headers) as resp:
            if resp.is_redirect and "location" in resp.headers:
                url = urljoin(url, resp.headers["location"])
                continue
            resp.raise_for_status()
            content_type = resp.headers.get("content-type", "").split(";")[0].strip().lower()
            if not accept(content_type):
                return None
            body = bytearray()
            async for chunk in resp.aiter_bytes():
                body += chunk
                if len(body) > max_bytes:
                    break
            return Fetched(str(resp.url), content_type, bytes(body), resp.encoding)
    raise httpx.TooManyRedirects(f"too many redirects for {url}")


async def fetch_preview(client: httpx.AsyncClient, url: str, check_host=None) -> Preview | None:
    """Fetch ``url`` and return its preview, or None if it isn't an HTML page."""
    page = await guarded_get(client, url, accept=lambda t: "html" in t, max_bytes=MAX_BYTES, check_host=check_host)
    if page is None:
        return None
    html = page.body[:MAX_BYTES].decode(page.encoding or "utf-8", errors="replace")
    return parse_preview(html, page.url)


async def fetch_image(client: httpx.AsyncClient, url: str, check_host=None) -> Fetched | None:
    """Fetch a preview image for serving through linkflux. None if it isn't a raster image or is too big."""
    image = await asyncio.wait_for(
        guarded_get(client, url, accept=lambda t: t in IMAGE_TYPES, max_bytes=MAX_IMAGE_BYTES,
                    check_host=check_host, headers={"Accept": "image/avif,image/webp,image/*;q=0.8"}),
        DEADLINE,
    )
    if image is None or len(image.body) > MAX_IMAGE_BYTES:
        return None
    return image


def make_client(transport=None, proxy: str | None = None) -> httpx.AsyncClient:
    """HTTP client for fetching linked pages; ``proxy`` (http://, https:// or socks5://) hides our IP."""
    return httpx.AsyncClient(
        follow_redirects=False,  # redirects are followed by hand so each hop is checked
        timeout=TIMEOUT,
        headers={"User-Agent": USER_AGENT, "Accept": "text/html,application/xhtml+xml"},
        transport=transport,
        proxy=proxy,
    )


async def enrich_batch(
    pool: AsyncConnectionPool, client: httpx.AsyncClient, settings: Settings, check_host=None
) -> int:
    """Fetch previews for the most-cited links that don't have one yet. Returns the count attempted."""
    pending = await db.links_needing_preview(pool, settings.preview_batch_size)
    semaphore = asyncio.Semaphore(settings.preview_concurrency)

    async def one(link_id: int, url: str) -> None:
        async with semaphore:
            try:
                preview = await asyncio.wait_for(fetch_preview(client, url, check_host), DEADLINE)
                status = "ok" if preview else "not_html"
            except BlockedAddress as exc:
                preview, status = None, "blocked"
                log.info("preview blocked for %s: %s", url, exc)
            except (asyncio.TimeoutError, TimeoutError):
                preview, status = None, "error: timeout"
            except Exception as exc:  # network errors, 4xx/5xx
                preview, status = None, f"error: {type(exc).__name__}"
            await db.save_preview(pool, link_id, preview, status)

    await asyncio.gather(*(one(row["id"], row["url"]) for row in pending))
    return len(pending)


async def enrich_forever(pool: AsyncConnectionPool, settings: Settings, client: httpx.AsyncClient) -> None:
    while True:
        try:
            count = await enrich_batch(pool, client, settings)
            if count:
                log.info("fetched %s link previews", count)
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("preview batch failed")
            count = 0
        # Keep going while there's a backlog; otherwise check back in a minute.
        await asyncio.sleep(1 if count >= settings.preview_batch_size else 60)
