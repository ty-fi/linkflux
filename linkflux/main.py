from __future__ import annotations

import asyncio
import json
import logging
from contextlib import asynccontextmanager
from importlib import resources

from fastapi import BackgroundTasks, FastAPI, HTTPException, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse, Response

from . import db
from .config import Settings
from .ingest import apply_filter_changes, ingest_entries, prune_forever, sweep_forever
from .miniflux import MinifluxClient, verify_signature
from .previews import enrich_forever, fetch_image, make_client

log = logging.getLogger("linkflux")


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or Settings.from_env()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        app.state.pool = await db.open_pool(settings.database_url)
        await db.migrate(app.state.pool)
        await apply_filter_changes(app.state.pool, settings)
        app.state.sweep_lock = asyncio.Lock()
        client = sweeper = None
        if settings.sweep_enabled:
            client = MinifluxClient(settings.miniflux_url, settings.miniflux_api_key)
            sweeper = asyncio.create_task(sweep_forever(app.state.pool, client, settings, app.state.sweep_lock))
            log.info("sweeping %s every %s min", settings.miniflux_url, settings.sweep_interval_minutes)
        else:
            log.warning("MINIFLUX_URL/MINIFLUX_API_KEY not set: webhook-only mode, no backfill or sweep")
        pruner = asyncio.create_task(prune_forever(app.state.pool, settings)) if settings.retention_days > 0 else None
        # One client for all outbound fetches of linked sites, so PREVIEW_PROXY covers pages and images.
        app.state.http = make_client(proxy=settings.preview_proxy)
        if settings.preview_proxy:
            log.info("fetching linked pages and images through PREVIEW_PROXY")
        enricher = (asyncio.create_task(enrich_forever(app.state.pool, settings, app.state.http))
                    if settings.fetch_previews else None)
        if not settings.webhook_secret:
            log.info("WEBHOOK_SECRET not set: webhook disabled, relying on the sweep")
        try:
            yield
        finally:
            for task in (sweeper, enricher, pruner):
                if task:
                    task.cancel()
                    await asyncio.gather(task, return_exceptions=True)
            if client:
                await client.aclose()
            await app.state.http.aclose()
            await app.state.pool.close()

    app = FastAPI(title="linkflux", lifespan=lifespan)
    if settings.cors_origins:
        app.add_middleware(
            CORSMiddleware, allow_origins=list(settings.cors_origins), allow_methods=["GET"], allow_headers=["*"]
        )

    def image_url(row: dict) -> str | None:
        """Relative URL the page should load the thumbnail from (proxied through linkflux by default)."""
        if not row.get("preview_image"):
            return None
        return f"api/links/{row['id']}/image" if settings.proxy_images else row["preview_image"]

    index_html = resources.files("linkflux").joinpath("static/index.html").read_text()
    feeds_html = resources.files("linkflux").joinpath("static/feeds.html").read_text()

    @app.get("/", response_class=HTMLResponse, include_in_schema=False)
    async def index():
        return index_html

    @app.get("/feeds", response_class=HTMLResponse, include_in_schema=False)
    async def feeds_page():
        return feeds_html

    @app.get("/healthz")
    async def healthz(request: Request):
        async with request.app.state.pool.connection() as conn:
            await conn.execute("SELECT 1")
        return {"status": "ok"}

    @app.post("/webhook")
    async def webhook(request: Request, background: BackgroundTasks):
        if not settings.webhook_secret:
            raise HTTPException(404)
        body = await request.body()
        if not verify_signature(settings.webhook_secret, body, request.headers.get("X-Miniflux-Signature")):
            raise HTTPException(403, "invalid signature")
        try:
            payload = json.loads(body)
        except ValueError:
            raise HTTPException(400, "invalid JSON")

        event = payload.get("event_type") or request.headers.get("X-Miniflux-Event-Type")
        if event == "new_entries":
            feed = payload.get("feed") or {}
            pairs = [(entry, feed) for entry in payload.get("entries") or []]
        elif event == "save_entry" and payload.get("entry"):
            entry = payload["entry"]
            pairs = [(entry, entry.get("feed"))]
        else:
            return {"status": "ignored", "event_type": event}
        # Respond immediately; Miniflux doesn't retry, and the sweep backstops any failure here.
        background.add_task(ingest_entries, request.app.state.pool, settings, pairs)
        return {"status": "accepted", "entries": len(pairs)}

    @app.get("/api/links")
    async def api_links(
        request: Request,
        days: int = Query(7, ge=0, le=3650, description="Look-back window; 0 = all time"),
        min_feeds: int = Query(1, ge=1),
        q: str | None = Query(None, description="Full-text search over anchor text, context, entry title, URL"),
        domain: str | None = None,
        feed_id: int | None = None,
        category_id: int | None = Query(None, description="Miniflux category (folder) id"),
        sort: str = Query("feeds", pattern="^(feeds|mentions|recent)$",
                          description="feeds = most distinct feeds, mentions = most mentions, recent = latest citation"),
        limit: int = Query(50, ge=1, le=500),
        offset: int = Query(0, ge=0),
    ):
        rows = await db.top_links(
            request.app.state.pool, days=days, min_feeds=min_feeds, q=q, domain=domain,
            feed_id=feed_id, category_id=category_id, sort=sort, limit=limit, offset=offset,
        )
        for row in rows:
            row["image_url"] = image_url(row)
        return rows

    @app.get("/api/links/{link_id}")
    async def api_link(request: Request, link_id: int):
        link = await db.link_detail(request.app.state.pool, link_id)
        if link is None:
            raise HTTPException(404)
        link["image_url"] = image_url(link)
        return link

    @app.get("/api/links/{link_id}/image", include_in_schema=False)
    async def api_link_image(request: Request, link_id: int):
        """The link's preview image, fetched by linkflux so the viewer's browser never contacts the image host."""
        source = await db.preview_image(request.app.state.pool, link_id)
        if not source:
            raise HTTPException(404)
        try:
            image = await fetch_image(request.app.state.http, source)
        except Exception as exc:
            log.info("image fetch failed for link %s: %s", link_id, exc)
            image = None
        if image is None:
            raise HTTPException(404)
        return Response(
            image.body,
            media_type=image.content_type,
            headers={
                "Cache-Control": "public, max-age=604800, immutable",
                "Content-Security-Policy": "default-src 'none'; sandbox",
                "X-Content-Type-Options": "nosniff",
            },
        )

    @app.get("/api/domains")
    async def api_domains(request: Request, days: int = Query(7, ge=0, le=3650), limit: int = Query(50, ge=1, le=500)):
        return await db.top_domains(request.app.state.pool, days=days, limit=limit)

    @app.get("/api/feeds")
    async def api_feeds(request: Request, days: int = Query(30, ge=0, le=3650, description="Look-back window; 0 = all retained")):
        """Per-feed coverage: entries seen, content size and links per entry, with a status.

        status is one of needs_original_content (entries look like summaries; turn on Miniflux's
        "Fetch original content"), quiet (no entries in the window), ok, fetching_original (already on),
        or disabled.
        """
        return await db.feed_coverage(request.app.state.pool, days=days)

    @app.get("/api/categories")
    async def api_categories(request: Request):
        return await db.categories(request.app.state.pool)

    @app.get("/api/stats")
    async def api_stats(request: Request):
        return {**await db.stats(request.app.state.pool), "retention_days": settings.retention_days}

    return app
