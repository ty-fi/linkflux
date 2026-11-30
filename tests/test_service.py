"""Integration tests: need a scratch Postgres in TEST_DATABASE_URL (CI provides one)."""

import hashlib
import hmac
import json
import os

import httpx
import psycopg
import pytest
from fastapi.testclient import TestClient

from linkflux import db
from linkflux.config import Settings
from linkflux.ingest import ingest_entry, sweep
from linkflux.main import create_app
from linkflux.miniflux import MinifluxClient, verify_signature

DATABASE_URL = os.environ.get("TEST_DATABASE_URL")
pytestmark = pytest.mark.skipif(not DATABASE_URL, reason="TEST_DATABASE_URL not set")
SECRET = "s3cret"


def entry(eid, feed_id, content, url="https://blog-a.example/post", published="2026-11-29T12:00:00Z"):
    return {"id": eid, "feed_id": feed_id, "title": f"Entry {eid}", "url": url,
            "content": content, "published_at": published}


FEED_A = {"id": 1, "title": "Blog A", "site_url": "https://blog-a.example/"}
FEED_B = {"id": 2, "title": "Blog B", "site_url": "https://blog-b.example/"}


@pytest.fixture
def settings():
    with psycopg.connect(DATABASE_URL, autocommit=True) as conn:
        conn.execute("DROP SCHEMA IF EXISTS linkflux CASCADE")
    return Settings(database_url=DATABASE_URL, webhook_secret=SECRET)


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
        after = int(request.url.params["after_entry_id"])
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
        assert "linkflux" in client.get("/").text


def test_webhook_disabled_without_secret(settings):
    with TestClient(create_app(Settings(database_url=DATABASE_URL))) as client:
        assert client.post("/webhook", content=b"{}").status_code == 404
