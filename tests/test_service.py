"""Integration tests: need a scratch Postgres in TEST_DATABASE_URL (CI provides one)."""

import hashlib
import hmac
import json
import os
from datetime import datetime, timedelta, timezone

import httpx
import psycopg
import pytest
from fastapi.testclient import TestClient

from linkflux import db
from linkflux.config import Settings
from linkflux.ingest import CURSOR_KEY, apply_filter_changes, ingest_entry, sweep
from linkflux.main import create_app
from linkflux.miniflux import MinifluxClient, verify_signature

DATABASE_URL = os.environ.get("TEST_DATABASE_URL")
pytestmark = pytest.mark.skipif(not DATABASE_URL, reason="TEST_DATABASE_URL not set")
SECRET = "s3cret"


def days_ago(n):
    return (datetime.now(timezone.utc) - timedelta(days=n)).isoformat()


def entry(eid, feed_id, content, url="https://blog-a.example/post", published=None):
    published = published or days_ago(1)
    return {"id": eid, "feed_id": feed_id, "title": f"Entry {eid}", "url": url,
            "content": content, "published_at": published}


FEED_A = {"id": 1, "title": "Blog A", "site_url": "https://blog-a.example/"}
FEED_B = {"id": 2, "title": "Blog B", "site_url": "https://blog-b.example/"}


@pytest.fixture
def settings():
    with psycopg.connect(DATABASE_URL, autocommit=True) as conn:
        conn.execute("DROP SCHEMA IF EXISTS linkflux CASCADE")
    return Settings(database_url=DATABASE_URL, webhook_secret=SECRET, fetch_previews=False)


@pytest.fixture
async def pool(settings):
    pool = await db.open_pool(DATABASE_URL)
    await db.migrate(pool)
    yield pool
    await pool.close()


def test_verify_signature():
    body = b'{"a":1}'
    sig = hmac.new(b"k", body, hashlib.sha256).hexdigest()
    assert verify_signature("k", body, sig)
    assert not verify_signature("k", body, "0" * 64)
    assert not verify_signature("k", body, None)
    assert not verify_signature("", body, sig)


async def test_ingest_is_idempotent_and_ranks_by_feeds(pool, settings):
    shared = '<p><a href="https://shared.example/story?utm_source=x">Big story</a></p>'
    await ingest_entry(pool, settings, entry(1, 1, shared + '<a href="https://only-a.example/">A thing</a>'), FEED_A)
    await ingest_entry(pool, settings, entry(1, 1, shared + '<a href="https://only-a.example/">A thing</a>'), FEED_A)
    await ingest_entry(pool, settings, entry(2, 2, shared, url="https://blog-b.example/p"), FEED_B)

    rows = await db.top_links(pool, days=0)
    assert [r["url"] for r in rows] == ["https://shared.example/story", "https://only-a.example/"]
    assert rows[0]["feeds"] == 2 and rows[0]["mentions"] == 2
    assert rows[0]["title"] == "Big story"
    assert rows[0]["feed_titles"] == ["Blog A", "Blog B"]  # distinct, earliest citer first
    assert [r["url"] for r in await db.top_links(pool, days=0, sort="recent")][0] == "https://shared.example/story"
    assert (await db.top_links(pool, days=0, min_feeds=2))[0]["url"] == "https://shared.example/story"
    assert [r["url"] for r in await db.top_links(pool, days=0, q="thing")] == ["https://only-a.example/"]
    assert len(await db.top_links(pool, days=0, domain="shared.example")) == 1

    # Re-ingesting an entry with changed content replaces its mentions.
    await ingest_entry(pool, settings, entry(1, 1, "<p>edited, no links</p>"), FEED_A)
    rows = await db.top_links(pool, days=0)
    assert [(r["url"], r["feeds"]) for r in rows] == [("https://shared.example/story", 1)]
    assert await db.prune_orphans(pool) == 1

    detail = await db.link_detail(pool, rows[0]["id"])
    assert detail["mentions"][0]["feed_title"] == "Blog B"
    stats = await db.stats(pool)
    assert stats["links"] == 1 and stats["mentions"] == 1


async def test_sweep_pages_through_api_and_advances_cursor(pool, settings):
    entries = [
        {**entry(i, 1, f'<a href="https://site{i}.example/">Site {i}</a>'), "feed": FEED_A}
        for i in range(10, 15)
    ]
    calls = []

    def handler(request: httpx.Request):
        assert request.headers["X-Auth-Token"] == "key"
        if request.url.path == "/v1/feeds":
            return httpx.Response(200, json=[{**FEED_A, "category": {"id": 5, "title": "Blogs"}}])
        after = int(request.url.params.get("after_entry_id", 0))
        assert int(request.url.params["published_after"]) > 0  # backfill only asks for the retention window
        limit = int(request.url.params["limit"])
        calls.append(after)
        page = [e for e in entries if e["id"] > after][:limit]
        return httpx.Response(200, json={"total": len(page), "entries": page})

    client = MinifluxClient("http://miniflux", "key", transport=httpx.MockTransport(handler))
    small_batches = Settings(database_url=DATABASE_URL, sweep_batch_size=2)
    result = await sweep(pool, client, small_batches)
    assert result == {"entries": 5, "links": 5, "cursor": 14}
    assert calls == [0, 11, 13, 14]
    assert await db.get_state(pool, "last_entry_id") == "14"

    assert await db.categories(pool) == [{"id": 5, "title": "Blogs", "feeds": 1}]
    assert len(await db.top_links(pool, days=0, category_id=5)) == 5
    assert await db.top_links(pool, days=0, category_id=6) == []

    calls.clear()
    assert (await sweep(pool, client, small_batches))["entries"] == 0
    assert calls == [14]
    await client.aclose()


async def test_entry_url_counts_for_link_aggregator_feeds(pool, settings):
    hn = {"id": 3, "title": "Hacker News", "site_url": "https://news.ycombinator.com/"}
    comments = '<a href="https://news.ycombinator.com/item?id=1">Comments</a>'
    await ingest_entry(pool, settings, entry(7, 3, comments, url="https://shared.example/story"), hn)
    await ingest_entry(pool, settings, entry(8, 1, '<a href="https://shared.example/story">wow</a>'), FEED_A)
    rows = await db.top_links(pool, days=0)
    assert [(r["url"], r["feeds"]) for r in rows] == [("https://shared.example/story", 2)]

    off = Settings(database_url=DATABASE_URL, include_entry_url=False)
    await ingest_entry(pool, off, entry(7, 3, comments, url="https://shared.example/story"), hn)
    assert (await db.top_links(pool, days=0))[0]["feeds"] == 1


async def test_folder_filter_follows_feed_moves(pool, settings):
    tech = {**FEED_A, "category": {"id": 1, "title": "Tech"}}
    news = {**FEED_B, "category": {"id": 2, "title": "News"}}
    await ingest_entry(pool, settings, entry(1, 1, '<a href="https://x.example/a">A</a>'), tech)
    await ingest_entry(pool, settings, entry(2, 2, '<a href="https://x.example/b">B</a>', url="https://blog-b.example/p"), news)
    assert [r["url"] for r in await db.top_links(pool, days=0, category_id=1)] == ["https://x.example/a"]
    # Moving feed 2 into Tech (as a sweep's /v1/feeds refresh would) re-files its links.
    await db.upsert_feeds(pool, [{**FEED_B, "category": {"id": 1, "title": "Tech"}}])
    assert len(await db.top_links(pool, days=0, category_id=1)) == 2
    assert [c["title"] for c in await db.categories(pool)] == ["Tech"]


async def test_enricher_stores_previews_most_cited_first(pool, settings):
    from linkflux import previews

    await ingest_entry(pool, settings, entry(1, 1, '<a href="https://ok.example/">x</a><a href="https://pdf.example/">y</a>'), FEED_A)
    await ingest_entry(pool, settings, entry(2, 2, '<a href="https://ok.example/">x</a><a href="https://down.example/">z</a>', url="https://blog-b.example/p"), FEED_B)

    def handler(request):
        if request.url.host == "ok.example":
            return httpx.Response(200, headers={"content-type": "text/html"}, text=(
                '<meta property="og:title" content="OK Page"><meta property="og:image" content="https://ok.example/i.png">'))
        if request.url.host == "pdf.example":
            return httpx.Response(200, headers={"content-type": "application/pdf"}, content=b"x")
        return httpx.Response(503)

    async def allow(host):
        return None

    one_at_a_time = Settings(database_url=DATABASE_URL, preview_batch_size=1)
    async with previews.make_client(httpx.MockTransport(handler)) as client:
        assert await previews.enrich_batch(pool, client, one_at_a_time, allow) == 1
        top = (await db.top_links(pool, days=0))[0]
        assert (top["url"], top["title"], top["preview_image"]) == ("https://ok.example/", "OK Page", "https://ok.example/i.png")
        assert await previews.enrich_batch(pool, client, settings, allow) == 2
        assert await previews.enrich_batch(pool, client, settings, allow) == 0
    statuses = {r["url"]: (await db.link_detail(pool, r["id"]))["preview_status"] for r in await db.top_links(pool, days=0)}
    assert statuses == {"https://ok.example/": "ok", "https://pdf.example/": "not_html",
                        "https://down.example/": "error: HTTPStatusError"}
    # Search also matches the fetched page title.
    assert [r["url"] for r in await db.top_links(pool, days=0, q="OK Page")] == ["https://ok.example/"]


async def test_retention_skips_and_prunes_old_links(pool, settings):
    await ingest_entry(pool, settings, entry(1, 1, '<a href="https://old.example/">old</a>', published=days_ago(45)), FEED_A)
    assert await db.top_links(pool, days=0) == []  # never stored: older than 30 days

    # A link cited 20 days ago and 2 days ago keeps its recent mention once the window moves past the old one.
    await ingest_entry(pool, settings, entry(2, 1, '<a href="https://both.example/">both</a>', published=days_ago(20)), FEED_A)
    await ingest_entry(pool, settings, entry(3, 2, '<a href="https://both.example/">both</a>', url="https://blog-b.example/p", published=days_ago(2)), FEED_B)
    await ingest_entry(pool, settings, entry(4, 1, '<a href="https://gone.example/">gone</a>', published=days_ago(20)), FEED_A)
    assert await db.prune_expired(pool, 30) == {"mentions": 0, "links": 0}
    assert await db.prune_expired(pool, 10) == {"mentions": 2, "links": 1}
    rows = await db.top_links(pool, days=0)
    assert [(r["url"], r["feeds"]) for r in rows] == [("https://both.example/", 1)]
    assert await db.prune_expired(pool, 0) == {"mentions": 0, "links": 0}  # 0 = keep forever

    keep_all = Settings(database_url=DATABASE_URL, retention_days=0)
    await ingest_entry(pool, keep_all, entry(5, 1, '<a href="https://ancient.example/">a</a>', published=days_ago(400)), FEED_A)
    assert "https://ancient.example/" in {r["url"] for r in await db.top_links(pool, days=0)}


async def test_filter_changes_purge_and_trigger_reextract(pool, settings):
    assert await apply_filter_changes(pool, settings) is False  # fresh install: nothing to redo
    await ingest_entry(pool, settings, entry(1, 1, '<a href="https://spam.example/x">s</a><a href="https://good.example/">g</a>'), FEED_A)
    await db.set_state(pool, CURSOR_KEY, "99")
    assert await apply_filter_changes(pool, settings) is False  # unchanged

    stricter = Settings(database_url=DATABASE_URL, blocked_domains=("spam.example",))
    assert await apply_filter_changes(pool, stricter) is True
    assert [r["url"] for r in await db.top_links(pool, days=0)] == ["https://good.example/"]
    assert await db.get_state(pool, CURSOR_KEY) == "0"  # next sweep re-extracts everything
    assert await apply_filter_changes(pool, stricter) is False


async def test_upgrade_without_signature_purges_retailers(pool, settings):
    lax = Settings(database_url=DATABASE_URL, block_retailers=False)
    await ingest_entry(pool, lax, entry(1, 1, '<a href="https://amazon.com/dp/1">buy</a>'), FEED_A)
    assert await apply_filter_changes(pool, settings) is True  # existing links, no stored signature
    assert await db.top_links(pool, days=0) == []


def test_image_proxy(settings, monkeypatch):
    import linkflux.main as main_mod
    import linkflux.previews as previews_mod

    def handler(request):
        return httpx.Response(200, headers={"content-type": "image/jpeg"}, content=b"JPEGDATA")

    async def allow(host):
        return None

    monkeypatch.setattr(main_mod, "make_client", lambda proxy=None: previews_mod.make_client(httpx.MockTransport(handler)))
    monkeypatch.setattr(previews_mod, "check_public_host", allow)
    with TestClient(create_app(settings)) as client:
        import asyncio
        from linkflux.previews import Preview

        pool = client.app.state.pool
        async def seed():
            await ingest_entry(pool, settings, entry(1, 1, '<a href="https://pic.example/">p</a>'), FEED_A)
            [row] = await db.top_links(pool, days=0)
            await db.save_preview(pool, row["id"], Preview(title="P", image="https://cdn.example/p.jpg"), "ok")
            return row["id"]
        link_id = client.portal.call(seed)

        [row] = client.get("/api/links", params={"days": 0}).json()
        assert row["image_url"] == f"api/links/{link_id}/image"
        resp = client.get(f"/api/links/{link_id}/image")
        assert resp.status_code == 200 and resp.content == b"JPEGDATA"
        assert resp.headers["content-type"] == "image/jpeg"
        assert "sandbox" in resp.headers["content-security-policy"]
        assert client.get("/api/links/999999/image").status_code == 404


async def test_sort_orders(pool, settings):
    # a: 2 feeds, 2 mentions, oldest.  b: 1 feed, 3 mentions.  c: 1 feed, 1 mention, newest.
    await ingest_entry(pool, settings, entry(1, 1, '<a href="https://a.example/">a</a>', published=days_ago(5)), FEED_A)
    await ingest_entry(pool, settings, entry(2, 2, '<a href="https://a.example/">a</a>', url="https://blog-b.example/2", published=days_ago(5)), FEED_B)
    for i in (3, 4, 5):
        await ingest_entry(pool, settings, entry(i, 1, '<a href="https://b.example/">b</a>', published=days_ago(3)), FEED_A)
    await ingest_entry(pool, settings, entry(6, 1, '<a href="https://c.example/">c</a>', published=days_ago(1)), FEED_A)
    order = lambda rows: [r["url"].split("//")[1][0] for r in rows]
    assert order(await db.top_links(pool, days=0)) == ["a", "b", "c"]
    assert order(await db.top_links(pool, days=0, sort="mentions")) == ["b", "a", "c"]
    assert order(await db.top_links(pool, days=0, sort="recent")) == ["c", "b", "a"]


def test_webhook_and_api(settings):
    payload = {
        "event_type": "new_entries",
        "feed": FEED_A,
        "entries": [entry(100, 1, '<p>Read <a href="https://news.example/a">the news</a></p>')],
    }
    body = json.dumps(payload).encode()
    good = hmac.new(SECRET.encode(), body, hashlib.sha256).hexdigest()

    with TestClient(create_app(settings)) as client:
        assert client.get("/healthz").json() == {"status": "ok"}
        assert client.post("/webhook", content=body, headers={"X-Miniflux-Signature": "bad"}).status_code == 403
        resp = client.post("/webhook", content=body, headers={"X-Miniflux-Signature": good})
        assert resp.json() == {"status": "accepted", "entries": 1}

        other = json.dumps({"event_type": "something_else"}).encode()
        sig = hmac.new(SECRET.encode(), other, hashlib.sha256).hexdigest()
        assert client.post("/webhook", content=other, headers={"X-Miniflux-Signature": sig}).json()["status"] == "ignored"

        links = client.get("/api/links", params={"days": 0}).json()
        assert [(l["url"], l["title"]) for l in links] == [("https://news.example/a", "the news")]
        detail = client.get(f"/api/links/{links[0]['id']}").json()
        assert detail["mentions"][0]["entry_title"] == "Entry 100"
        assert client.get("/api/links/999999").status_code == 404
        assert client.get("/api/domains", params={"days": 0}).json()[0]["domain"] == "news.example"
        assert client.get("/api/categories").json() == []
        assert client.get("/api/links", params={"sort": "bogus"}).status_code == 422
        assert client.get("/api/links", params={"sort": "recent", "days": 0}).status_code == 200
        assert client.get("/api/stats").json()["retention_days"] == 30
        assert "linkflux" in client.get("/").text
        assert "Feeds" in client.get("/feeds").text
        feeds = client.get("/api/feeds").json()
        assert feeds == []  # webhook feed had no category, so it isn't in the feeds table


def test_webhook_disabled_without_secret(settings):
    with TestClient(create_app(Settings(database_url=DATABASE_URL))) as client:
        assert client.post("/webhook", content=b"{}").status_code == 404


async def test_feed_boilerplate_is_hidden_but_real_repeats_count(pool, settings):
    footer = '<p>Support us: <a href="https://patreon.example/me">Patreon</a></p>'
    for i in (1, 2, 3):
        cites = f'<p>Today {i}, see <a href="https://story.example/">the story</a> again.</p>'
        await ingest_entry(pool, settings, entry(i, 1, cites + footer), FEED_A)
    await ingest_entry(pool, settings, entry(9, 2, footer, url="https://blog-b.example/p"), FEED_B)
    assert await db.refresh_feed_signals(pool) == 3  # only feed A's three footer mentions
    rows = await db.top_links(pool, days=0)
    # Feed A's repeated footer no longer counts; feed B's single citation of it still does.
    assert [(r["url"], r["feeds"], r["mentions"]) for r in rows] == [
        ("https://story.example/", 1, 3), ("https://patreon.example/me", 1, 1)]
    detail = await db.link_detail(pool, rows[1]["id"])
    assert [m["feed_title"] for m in detail["mentions"]] == ["Blog B"]
    assert await db.refresh_feed_signals(pool) == 0  # idempotent


async def test_home_host_catches_feeds_whose_site_url_points_elsewhere(pool, settings):
    proxied = {"id": 4, "title": "Mag", "site_url": "https://old-mag.example/"}
    hn = {"id": 3, "title": "Hacker News", "site_url": "https://news.ycombinator.com/"}
    await db.upsert_feeds(pool, [proxied, hn])  # as the sweep's /v1/feeds refresh does
    for i in range(1, 6):
        body = f'<p><a href="https://mag.example/subscribe">Subscribe</a> or read <a href="https://news{i}.example/">news</a></p>'
        await ingest_entry(pool, settings, entry(i, 4, body, url=f"https://mag.example/2026/{i}"), proxied)
    for i in range(10, 16):
        await ingest_entry(pool, settings, entry(i, 3, "", url=f"https://site{i}.example/post"), hn)
    await db.refresh_feed_signals(pool)
    rows = await db.top_links(pool, days=0, feed_id=4)
    assert sorted(r["domain"] for r in rows) == [f"news{i}.example" for i in range(1, 6)]
    assert len(await db.top_links(pool, days=0, feed_id=3)) == 6  # aggregator: entries on many hosts
    coverage = {f["id"]: f for f in await db.feed_coverage(pool)}
    assert coverage[4]["home_host"] == "mag.example" and coverage[3]["home_host"] is None

    keep_self = Settings(database_url=DATABASE_URL, exclude_self_links=False)
    await db.refresh_feed_signals(pool, exclude_self=keep_self.exclude_self_links)
    assert any(r["domain"] == "mag.example" for r in await db.top_links(pool, days=0, feed_id=4))


async def test_feed_coverage_flags_summary_feeds(pool, settings):
    teaser = {"id": 5, "title": "Teasers", "site_url": "https://teaser.example/", "crawler": False,
              "category": {"id": 1, "title": "News"}}
    full = {"id": 6, "title": "Full", "site_url": "https://full.example/", "crawler": False,
            "category": {"id": 1, "title": "News"}}
    crawled = {"id": 7, "title": "Crawled", "site_url": "https://crawled.example/", "crawler": True}
    silent = {"id": 8, "title": "Silent", "site_url": "https://silent.example/"}
    await db.upsert_feeds(pool, [teaser, full, crawled, silent])
    for i in (1, 2):
        await ingest_entry(pool, settings, entry(i, 5, "<p>Short summary…</p>", url="https://teaser.example/p"), teaser)
        long = "<p>" + "word " * 400 + '<a href="https://cited.example/">cited</a></p>'
        await ingest_entry(pool, settings, entry(10 + i, 6, long, url="https://full.example/p"), full)
        await ingest_entry(pool, settings, entry(20 + i, 7, "<p>short</p>", url="https://crawled.example/p"), crawled)
    await ingest_entry(pool, settings, entry(30, 6, "<p>old</p>", published=days_ago(45)), full)  # outside retention
    coverage = await db.feed_coverage(pool)
    by_title = {f["title"]: f for f in coverage}
    assert {t: f["status"] for t, f in by_title.items()} == {
        "Teasers": "needs_original_content", "Full": "ok", "Crawled": "fetching_original", "Silent": "quiet"}
    assert coverage[0]["title"] == "Teasers"  # recommendations first
    assert by_title["Teasers"]["entries"] == 2 and by_title["Teasers"]["entries_with_links"] == 0
    assert by_title["Full"]["entries"] == 2 and by_title["Full"]["median_links"] == 1
    assert by_title["Full"]["median_chars"] > 1000

    # Webhook feed objects lack the crawler flag; it must not be wiped.
    await db.upsert_feeds(pool, [{"id": 7, "title": "Crawled", "site_url": "https://crawled.example/"}])
    assert {f["title"]: f for f in await db.feed_coverage(pool)}["Crawled"]["crawler"] is True

    assert await db.prune_expired(pool, 1) == {"mentions": 2, "links": 1}
    assert {f["title"]: f["status"] for f in await db.feed_coverage(pool, days=0)}["Teasers"] == "quiet"
