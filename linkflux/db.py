"""Storage in a dedicated `linkflux` schema.

Everything lives outside Miniflux's `public` schema so Miniflux migrations never
collide with it, and so links survive Miniflux's cleanup of old entries.
"""

from __future__ import annotations

from datetime import datetime, timezone

from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool

from .extract import Link

SCHEMA_SQL = """
CREATE SCHEMA IF NOT EXISTS linkflux;

CREATE TABLE IF NOT EXISTS linkflux.links (
    id          bigserial PRIMARY KEY,
    url         text NOT NULL UNIQUE,
    domain      text NOT NULL,
    first_seen  timestamptz NOT NULL
);
CREATE INDEX IF NOT EXISTS links_domain_idx ON linkflux.links (domain);

CREATE TABLE IF NOT EXISTS linkflux.mentions (
    link_id       bigint NOT NULL REFERENCES linkflux.links (id) ON DELETE CASCADE,
    entry_id      bigint NOT NULL,
    feed_id       bigint NOT NULL,
    feed_title    text NOT NULL DEFAULT '',
    entry_title   text NOT NULL DEFAULT '',
    entry_url     text NOT NULL DEFAULT '',
    anchor_text   text NOT NULL DEFAULT '',
    context       text NOT NULL DEFAULT '',
    published_at  timestamptz NOT NULL,
    indexed_at    timestamptz NOT NULL DEFAULT now(),
    search        tsvector GENERATED ALWAYS AS (
        to_tsvector('english', anchor_text || ' ' || context || ' ' || entry_title)
    ) STORED,
    PRIMARY KEY (link_id, entry_id)
);
CREATE INDEX IF NOT EXISTS mentions_entry_idx ON linkflux.mentions (entry_id);
CREATE INDEX IF NOT EXISTS mentions_published_idx ON linkflux.mentions (published_at);
CREATE INDEX IF NOT EXISTS mentions_search_idx ON linkflux.mentions USING gin (search);

-- Link previews (OpenGraph), filled in by the preview fetcher.
ALTER TABLE linkflux.links ADD COLUMN IF NOT EXISTS preview_title text;
ALTER TABLE linkflux.links ADD COLUMN IF NOT EXISTS preview_description text;
ALTER TABLE linkflux.links ADD COLUMN IF NOT EXISTS preview_image text;
ALTER TABLE linkflux.links ADD COLUMN IF NOT EXISTS preview_site text;
ALTER TABLE linkflux.links ADD COLUMN IF NOT EXISTS preview_status text;
ALTER TABLE linkflux.links ADD COLUMN IF NOT EXISTS preview_fetched_at timestamptz;
CREATE INDEX IF NOT EXISTS links_preview_pending_idx ON linkflux.links (id) WHERE preview_fetched_at IS NULL;

-- Current feed -> folder (Miniflux "category") mapping, refreshed every sweep.
CREATE TABLE IF NOT EXISTS linkflux.feeds (
    id              bigint PRIMARY KEY,
    title           text NOT NULL DEFAULT '',
    site_url        text NOT NULL DEFAULT '',
    category_id     bigint,
    category_title  text NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS feeds_category_idx ON linkflux.feeds (category_id);

CREATE TABLE IF NOT EXISTS linkflux.state (
    key    text PRIMARY KEY,
    value  text NOT NULL
);
"""

# Anchor texts that say nothing about the target; skipped when picking a display title.
GENERIC_ANCHORS = (
    "here", "link", "this", "source", "via", "read more", "more", "click here",
    "this post", "this article", "continue reading", "article", "post", "website",
)


async def open_pool(database_url: str) -> AsyncConnectionPool:
    pool = AsyncConnectionPool(database_url, min_size=1, max_size=5, open=False, kwargs={"autocommit": True})
    await pool.open(wait=True, timeout=30)
    return pool


async def migrate(pool: AsyncConnectionPool) -> None:
    async with pool.connection() as conn:
        await conn.execute(SCHEMA_SQL)


async def get_state(pool: AsyncConnectionPool, key: str, default: str | None = None) -> str | None:
    async with pool.connection() as conn:
        cur = await conn.execute("SELECT value FROM linkflux.state WHERE key = %s", (key,))
        row = await cur.fetchone()
    return row[0] if row else default


async def set_state(pool: AsyncConnectionPool, key: str, value: str) -> None:
    async with pool.connection() as conn:
        await conn.execute(
            "INSERT INTO linkflux.state (key, value) VALUES (%s, %s) "
            "ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
            (key, value),
        )


async def replace_entry_links(
    pool: AsyncConnectionPool,
    *,
    entry_id: int,
    feed_id: int,
    feed_title: str,
    entry_title: str,
    entry_url: str,
    published_at: datetime,
    links: list[Link],
) -> None:
    """Make the stored mentions for one entry match ``links`` exactly (idempotent)."""
    async with pool.connection() as conn:
        async with conn.transaction():
            await conn.execute("DELETE FROM linkflux.mentions WHERE entry_id = %s", (entry_id,))
            for link in links:
                cur = await conn.execute(
                    "INSERT INTO linkflux.links (url, domain, first_seen) VALUES (%s, %s, %s) "
                    "ON CONFLICT (url) DO UPDATE SET first_seen = LEAST(links.first_seen, EXCLUDED.first_seen) "
                    "RETURNING id",
                    (link.url, link.domain, published_at),
                )
                (link_id,) = await cur.fetchone()
                await conn.execute(
                    "INSERT INTO linkflux.mentions (link_id, entry_id, feed_id, feed_title, entry_title, "
                    "entry_url, anchor_text, context, published_at) "
                    "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)",
                    (link_id, entry_id, feed_id, feed_title, entry_title, entry_url,
                     link.anchor_text, link.context, published_at),
                )


async def upsert_feeds(pool: AsyncConnectionPool, feeds: list[dict]) -> None:
    """Record each feed's current folder. Accepts Miniflux feed objects (API or webhook)."""
    rows = []
    for feed in feeds:
        if not feed or not feed.get("id"):
            continue
        category = feed.get("category") or {}
        rows.append((int(feed["id"]), feed.get("title") or "", feed.get("site_url") or "",
                     category.get("id"), category.get("title") or ""))
    if not rows:
        return
    async with pool.connection() as conn:
        async with conn.cursor() as cur:
            await cur.executemany(
                "INSERT INTO linkflux.feeds (id, title, site_url, category_id, category_title) "
                "VALUES (%s, %s, %s, %s, %s) ON CONFLICT (id) DO UPDATE SET "
                "title = EXCLUDED.title, site_url = EXCLUDED.site_url, "
                "category_id = COALESCE(EXCLUDED.category_id, feeds.category_id), "
                "category_title = CASE WHEN EXCLUDED.category_id IS NULL THEN feeds.category_title "
                "ELSE EXCLUDED.category_title END",
                rows,
            )


async def categories(pool: AsyncConnectionPool) -> list[dict]:
    async with pool.connection() as conn:
        cur = conn.cursor(row_factory=dict_row)
        await cur.execute(
            "SELECT category_id AS id, max(category_title) AS title, count(*) AS feeds "
            "FROM linkflux.feeds WHERE category_id IS NOT NULL "
            "GROUP BY category_id ORDER BY lower(max(category_title))"
        )
        return await cur.fetchall()


async def links_needing_preview(pool: AsyncConnectionPool, limit: int) -> list[dict]:
    """Links without a preview yet, most-cited (by distinct feeds, last 30 days) first."""
    async with pool.connection() as conn:
        cur = conn.cursor(row_factory=dict_row)
        await cur.execute(
            """
            SELECT l.id, l.url
            FROM linkflux.links l
            JOIN linkflux.mentions m ON m.link_id = l.id
            WHERE l.preview_fetched_at IS NULL
            GROUP BY l.id
            ORDER BY count(DISTINCT m.feed_id) FILTER (WHERE m.published_at >= now() - interval '30 days') DESC,
                     max(m.published_at) DESC
            LIMIT %s
            """,
            (limit,),
        )
        return await cur.fetchall()


async def save_preview(pool: AsyncConnectionPool, link_id: int, preview, status: str) -> None:
    async with pool.connection() as conn:
        await conn.execute(
            "UPDATE linkflux.links SET preview_title = %s, preview_description = %s, preview_image = %s, "
            "preview_site = %s, preview_status = %s, preview_fetched_at = now() WHERE id = %s",
            (
                (preview.title or None) if preview else None,
                (preview.description or None) if preview else None,
                (preview.image or None) if preview else None,
                (preview.site_name or None) if preview else None,
                status[:200],
                link_id,
            ),
        )


async def prune_expired(pool: AsyncConnectionPool, retention_days: int) -> dict:
    """Drop mentions older than the retention window, then links nothing cites any more."""
    if retention_days <= 0:
        return {"mentions": 0, "links": 0}
    async with pool.connection() as conn:
        cur = await conn.execute(
            "DELETE FROM linkflux.mentions WHERE published_at < now() - make_interval(days => %s)",
            (retention_days,),
        )
        mentions = cur.rowcount
    return {"mentions": mentions, "links": await prune_orphans(pool)}


async def preview_image(pool: AsyncConnectionPool, link_id: int) -> str | None:
    async with pool.connection() as conn:
        cur = await conn.execute("SELECT preview_image FROM linkflux.links WHERE id = %s", (link_id,))
        row = await cur.fetchone()
    return row[0] if row else None


async def has_links(pool: AsyncConnectionPool) -> bool:
    async with pool.connection() as conn:
        cur = await conn.execute("SELECT EXISTS (SELECT 1 FROM linkflux.links)")
        return (await cur.fetchone())[0]


async def delete_links_where(pool: AsyncConnectionPool, predicate) -> int:
    """Delete links (and their mentions) whose URL matches ``predicate``."""
    async with pool.connection() as conn:
        cur = await conn.execute("SELECT id, url FROM linkflux.links")
        doomed = [link_id for link_id, url in await cur.fetchall() if predicate(url)]
        if doomed:
            await conn.execute("DELETE FROM linkflux.links WHERE id = ANY(%s)", (doomed,))
    return len(doomed)


async def prune_orphans(pool: AsyncConnectionPool) -> int:
    async with pool.connection() as conn:
        cur = await conn.execute(
            "DELETE FROM linkflux.links l WHERE NOT EXISTS "
            "(SELECT 1 FROM linkflux.mentions m WHERE m.link_id = l.id)"
        )
        return cur.rowcount


# Whitelisted ORDER BY clauses for top_links; each ends with a unique tiebreak.
SORTS = {
    "feeds": "feeds DESC, mentions DESC, last_seen DESC, l.id DESC",
    "mentions": "mentions DESC, feeds DESC, last_seen DESC, l.id DESC",
    "recent": "last_seen DESC, feeds DESC, l.id DESC",
}


async def top_links(
    pool: AsyncConnectionPool,
    *,
    days: int = 7,
    min_feeds: int = 1,
    q: str | None = None,
    domain: str | None = None,
    feed_id: int | None = None,
    category_id: int | None = None,
    sort: str = "feeds",
    limit: int = 50,
    offset: int = 0,
) -> list[dict]:
    """Links ranked by how many distinct feeds cited them in the window (days=0 means all time)."""
    sql = """
        SELECT l.id, l.url, l.domain, l.first_seen,
               l.preview_title, l.preview_description, l.preview_image, l.preview_site,
               count(DISTINCT m.feed_id)  AS feeds,
               count(*)                   AS mentions,
               max(m.published_at)        AS last_seen,
               mode() WITHIN GROUP (ORDER BY m.anchor_text)
                   FILTER (WHERE length(m.anchor_text) > 3
                           AND lower(m.anchor_text) <> ALL (%(generic)s)
                           AND m.anchor_text NOT LIKE 'http%%') AS anchor_title,
               array_agg(m.feed_title ORDER BY m.published_at, m.entry_id) AS feed_titles
        FROM linkflux.mentions m
        JOIN linkflux.links l ON l.id = m.link_id
        WHERE (%(days)s = 0 OR m.published_at >= now() - make_interval(days => %(days)s))
          AND (%(domain)s::text IS NULL OR l.domain = %(domain)s OR l.domain LIKE '%%.' || %(domain)s)
          AND (%(feed_id)s::bigint IS NULL OR m.feed_id = %(feed_id)s)
          AND (%(category_id)s::bigint IS NULL
               OR m.feed_id IN (SELECT id FROM linkflux.feeds WHERE category_id = %(category_id)s))
          AND (%(q)s::text IS NULL
               OR m.search @@ websearch_to_tsquery('english', %(q)s)
               OR l.url ILIKE '%%' || %(q)s || '%%'
               OR l.preview_title ILIKE '%%' || %(q)s || '%%')
        GROUP BY l.id
        HAVING count(DISTINCT m.feed_id) >= %(min_feeds)s
        ORDER BY {order}
        LIMIT %(limit)s OFFSET %(offset)s
    """.replace("{order}", SORTS[sort])
    params = {
        "days": days, "min_feeds": min_feeds, "q": q or None, "domain": (domain or "").lower() or None,
        "feed_id": feed_id, "category_id": category_id, "limit": limit, "offset": offset, "generic": list(GENERIC_ANCHORS),
    }
    async with pool.connection() as conn:
        cur = conn.cursor(row_factory=dict_row)
        await cur.execute(sql, params)
        rows = await cur.fetchall()
    for row in rows:  # the page's own title beats anchor text like "download it"
        row["title"] = row["preview_title"] or row["anchor_title"]
        row["feed_titles"] = list(dict.fromkeys(row["feed_titles"]))  # distinct, earliest citer first
    return rows


async def link_detail(pool: AsyncConnectionPool, link_id: int) -> dict | None:
    async with pool.connection() as conn:
        cur = conn.cursor(row_factory=dict_row)
        await cur.execute("SELECT id, url, domain, first_seen, preview_title, preview_description, preview_image, "
                          "preview_site, preview_status FROM linkflux.links WHERE id = %s", (link_id,))
        link = await cur.fetchone()
        if link is None:
            return None
        await cur.execute(
            "SELECT entry_id, feed_id, feed_title, entry_title, entry_url, anchor_text, context, published_at "
            "FROM linkflux.mentions WHERE link_id = %s ORDER BY published_at DESC",
            (link_id,),
        )
        link["mentions"] = await cur.fetchall()
    return link


async def top_domains(pool: AsyncConnectionPool, *, days: int = 7, limit: int = 50) -> list[dict]:
    sql = """
        SELECT l.domain,
               count(DISTINCT m.feed_id) AS feeds,
               count(DISTINCT l.id)      AS links,
               count(*)                  AS mentions,
               max(m.published_at)       AS last_seen
        FROM linkflux.mentions m
        JOIN linkflux.links l ON l.id = m.link_id
        WHERE (%(days)s = 0 OR m.published_at >= now() - make_interval(days => %(days)s))
        GROUP BY l.domain
        ORDER BY feeds DESC, links DESC, mentions DESC
        LIMIT %(limit)s
    """
    async with pool.connection() as conn:
        cur = conn.cursor(row_factory=dict_row)
        await cur.execute(sql, {"days": days, "limit": limit})
        return await cur.fetchall()


async def stats(pool: AsyncConnectionPool) -> dict:
    async with pool.connection() as conn:
        cur = conn.cursor(row_factory=dict_row)
        await cur.execute(
            "SELECT (SELECT count(*) FROM linkflux.links) AS links, "
            "(SELECT count(*) FROM linkflux.mentions) AS mentions, "
            "(SELECT count(DISTINCT entry_id) FROM linkflux.mentions) AS entries, "
            "(SELECT count(DISTINCT feed_id) FROM linkflux.mentions) AS feeds"
        )
        result = await cur.fetchone()
        await cur.execute("SELECT key, value FROM linkflux.state")
        result["state"] = {row["key"]: row["value"] for row in await cur.fetchall()}
    return result


def utcnow_iso() -> str:
    return datetime.now(timezone.utc).isoformat()
