# linkflux

A sidecar for [Miniflux](https://github.com/miniflux/v2) that collects every link cited across your
feeds and ranks them by how many *independent* feeds point at them. The result shows what your
sources are collectively talking about.

It runs next to stock `miniflux/miniflux:latest` and needs no fork or patch. It has a small JSON API
for frontends such as [ReactFlux](https://github.com/electh/ReactFlux), plus a built-in page.

## How it works

```
                  GET /v1/entries?after_entry_id=N  (sweep, every 10 min)
  Miniflux  ◀───────────────────────────────────────────────  linkflux  ──▶  Postgres, schema "linkflux"
            ───────────────────────────────────────────────▶            ──▶  JSON API + web page
                  new_entries webhook  (optional, instant)
```

- **Backfill and sweep.** On startup and every `SWEEP_INTERVAL_MINUTES` (default 10), linkflux asks
  the Miniflux API for every entry newer than the last one it processed. The first sweep is the
  backfill. The sweep alone keeps linkflux complete.
- **Webhook (optional).** Miniflux can push new entries the moment it fetches them. Miniflux itself
  only polls feeds periodically, so this saves at most one sweep interval. Miniflux doesn't retry
  failed deliveries, which is fine because the sweep catches anything missed. linkflux verifies
  `X-Miniflux-Signature` and handles `new_entries` and `save_entry`.
- **Extraction.** Entry HTML is parsed with a real HTML parser (selectolax). It keeps the anchor text
  and the surrounding paragraph as context.
- **Normalization.** It resolves relative URLs, lowercases the host, drops `www.`, default ports,
  credentials, fragments, trailing slashes and tracking parameters (`utm_*`, `fbclid`, `gclid`,
  `mc_*`, `ref`, …), and sorts the query.
- **Noise filtering.**
  - Self-links: the feed's own site and its sub- or parent domains.
  - Share buttons (`twitter.com/intent`, `facebook.com/sharer`, …).
  - Image and media files.
  - Feed plumbing such as feedburner and tracking pixels.
  - Email click-trackers (Mailchimp `list-manage.com`, `click.…`/`email.…` tracking subdomains,
    `substack.com/redirect/…`). Each carries a per-reader token, so they can never match across feeds.
  - Online stores (Amazon, Walmart, Best Buy, …) and affiliate redirectors (Skimlinks, CJ, Impact, …),
    on by default (`BLOCK_RETAILERS`). Store domains match exactly, so `aws.amazon.com` or
    `corporate.walmart.com` still count.
  - Anything in `BLOCKED_DOMAINS`.
  - **Per-feed boilerplate**, learned from your data: a link a feed repeats with the same surrounding
    text in 3+ entries (newsletter footers, podcast promos, sponsor lists) stops counting for that
    feed. Genuine repeat citations have different context each time and still count.
  - **A feed's real home**: when at least 80% of a feed's entries (5 or more) live on one host that
    isn't its `site_url` (a feed proxy, an old domain), links to that host count as self-links.
    Link-aggregator feeds have entries on many hosts, so they're unaffected.

  The last two are recomputed after every sweep. Hidden mentions stay stored, so they reappear if a
  feed changes.

  When the filters change (a linkflux upgrade or a change to these settings), linkflux purges
  newly blocked links on startup and re-extracts every entry still in Miniflux.
- **Link-aggregator feeds.** Hacker News, Lobsters, Reddit and link blogs such as Daring Fireball
  put the cited article in the entry's *own* URL, and the body often holds only a "Comments" link.
  When an entry's URL is off-site, linkflux counts it as a citation (`INCLUDE_ENTRY_URL`).
- **Retention.** linkflux keeps `RETENTION_DAYS` (default 30) of history. Posts older than that
  aren't stored, and an hourly cleanup deletes older citations, then any link (and its preview) that
  nothing cites any more. This is independent of Miniflux's own cleanup.
- **Folders.** Each sweep refreshes the feed-to-folder (Miniflux "category") mapping from
  `/v1/feeds`, so you can filter by folder. Moving a feed between folders takes effect at the next
  sweep, with no reprocessing. Feed counts are counted within the selected folder.
- **Link previews.** A background task (a plain loop in the service, not an AI) fetches each linked page and reads its OpenGraph tags:
  thumbnail image, page title and description. Most-cited links go first. The page title replaces
  weak anchor text such as "download it" as the display title. Because links come from arbitrary
  feeds, every fetch, including each redirect hop, must resolve to a public IP address. Pages are
  HTML only, capped at 1 MB, with a 15-second deadline, and each link is attempted once.
  Thumbnails are served through linkflux, so your browser never contacts image hosts. See
  [Privacy](#privacy) for hiding your server's address too.
- **Storage.** Results go in a dedicated `linkflux` schema, so Miniflux's migrations never collide
  with them. Re-processing an entry replaces
  its mentions, so ingestion is idempotent.

linkflux reads entries only through the Miniflux API, so its database role needs no access to
Miniflux's tables.

## Which feeds need "Fetch original content"?

Many feeds send only a summary, so their links never reach linkflux. The **Feeds** page (`/feeds`)
lists every feed with how many entries it published, their typical length and links per entry.
Feeds whose entries are usually under 1,000 characters of text are flagged: turn on Miniflux's
"Fetch original content" for them (feed settings → *Fetch original content*). Paywalled feeds stay
short even then, unless Miniflux has your subscriber cookies.

## Setup

1. **Create an API key** in Miniflux under Settings → API Keys.
2. **Add the service** to your compose file. See [`deploy/docker-compose.yml`](deploy/docker-compose.yml):

   ```yaml
   linkflux:
     image: ghcr.io/ty-fi/linkflux:latest
     ports: ["8081:8000"]
     environment:
       DATABASE_URL: postgresql://miniflux:secret@db/miniflux
       MINIFLUX_URL: http://miniflux:8080
       MINIFLUX_API_KEY: ...
     restart: unless-stopped
   ```

   For a least-privilege database role, run [`deploy/init-linkflux.sql`](deploy/init-linkflux.sql) once.
   You can also point `DATABASE_URL` at a separate Postgres.
3. Open `http://localhost:8081`. The first sweep backfills the last 30 days within a minute or two.

**`MINIFLUX_URL` and Docker networks.** `http://miniflux:8080` only works when linkflux is in the same
compose project (or Docker network) as Miniflux. If you deploy linkflux separately (for example as
its own Synology Container Manager project), use the host's address and Miniflux's published port
instead, such as `http://192.168.1.10:8080`. If it can't connect, the log says so and linkflux
retries within a minute.

**Optional: instant updates via webhook.** If you want new posts in linkflux the moment Miniflux
fetches them, rather than within `SWEEP_INTERVAL_MINUTES`:

1. In Miniflux, go to Settings → Integrations → Webhook and set the URL to
   `http://linkflux:8000/webhook`.
2. Copy the generated secret into linkflux's `WEBHOOK_SECRET`.
3. Set `INTEGRATION_ALLOW_PRIVATE_NETWORKS=1` on the Miniflux container. Miniflux 2.3 blocks
   integrations that resolve to private IPs, and a compose service name always does. Without it
   you'll see `connection to private network is blocked` in the Miniflux logs.

**Coverage tip.** Feeds that publish only summaries contain few links. Enable "Fetch original
content" on those feeds so Miniflux stores the full article.

## Privacy

When fetching previews, linkflux requests linked pages and their images, so those sites see the
address linkflux connects from. Viewers' browsers load thumbnails from linkflux, never from the image
hosts (`PROXY_IMAGES`). To hide your server's address as well, set `PREVIEW_PROXY` to route those
fetches through a VPN or Tor. Miniflux API calls never go through the proxy.

**VPN**, using [gluetun](https://github.com/qdm12/gluetun) with its built-in HTTP proxy (works with
most VPN providers):

```yaml
gluetun:
  image: qmcgaw/gluetun
  cap_add: [NET_ADMIN]
  devices: [/dev/net/tun]
  environment:
    VPN_SERVICE_PROVIDER: mullvad   # your provider; see gluetun's wiki for its settings
    VPN_TYPE: wireguard
    WIREGUARD_PRIVATE_KEY: ...
    HTTPPROXY: "on"

linkflux:
  environment:
    PREVIEW_PROXY: http://gluetun:8888
```

**Tor**: run any Tor SOCKS proxy container and set `PREVIEW_PROXY: socks5://tor:9050`. Expect more
sites to block or challenge Tor exits, so fewer links will get previews.

Without a proxy, set `FETCH_PREVIEWS=false` to stop all fetching of linked sites. Rows then use
anchor text for titles and a domain initial instead of thumbnails. The private-address checks run
on linkflux's own DNS lookups, so your DNS resolver still sees linked hostnames even when a proxy
is set.

## Configuration

| Variable | Default | |
|---|---|---|
| `DATABASE_URL` | *(required)* | Postgres URL. linkflux creates and uses the `linkflux` schema. |
| `MINIFLUX_URL` | | For example `http://miniflux:8080`. Enables backfill and sweep. |
| `MINIFLUX_API_KEY` | | Miniflux API key. Links are read from this user's entries. |
| `SWEEP_INTERVAL_MINUTES` | `10` | How often to check Miniflux for new entries. |
| `WEBHOOK_SECRET` | | Optional. Secret from Miniflux's webhook settings; `/webhook` is disabled when unset. |
| `SWEEP_BATCH_SIZE` | `100` | Entries per API page. |
| `EXCLUDE_SELF_LINKS` | `true` | Drop links to the feed's own site. |
| `INCLUDE_ENTRY_URL` | `true` | Count an off-site entry URL as a citation. |
| `RETENTION_DAYS` | `30` | Days of history to keep. `0` keeps everything. |
| `FETCH_PREVIEWS` | `true` | Fetch linked pages for thumbnails, titles and descriptions. |
| `PREVIEW_BATCH_SIZE` | `50` | Links fetched per preview batch. |
| `PREVIEW_CONCURRENCY` | `4` | Simultaneous preview fetches. |
| `BLOCK_RETAILERS` | `true` | Drop links to online stores and affiliate redirectors. |
| `PREVIEW_PROXY` | | `http://`, `https://` or `socks5://` proxy for fetching linked pages and images. |
| `PROXY_IMAGES` | `true` | Serve thumbnails through linkflux instead of from the image host. |
| `BLOCKED_DOMAINS` | | Comma-separated extra domains to ignore. Subdomains are included. |
| `CORS_ORIGINS` | | Comma-separated origins allowed to call the API, such as your ReactFlux URL. |

## API

| Endpoint | |
|---|---|
| `GET /api/links` | Links ranked by distinct feeds, then mentions. Params: `days` (default 7, `0` = everything retained), `min_feeds`, `q` (full-text search over anchor text, context, entry title, URL, page title), `domain`, `feed_id`, `category_id` (folder), `sort` (`feeds` default, `mentions`, `recent`), `limit`, `offset`. Each row includes `title` (page title, else the most common anchor text) and `preview_image` / `preview_description` / `preview_site` when fetched. |
| `GET /api/links/{id}` | One link with every entry that cited it, including context snippets. |
| `GET /api/categories` | Folders, for the folder filter. |
| `GET /api/feeds` | Per-feed coverage: entries, median content length, links per entry, Miniflux's `crawler` flag, and a `status` (`needs_original_content`, `quiet`, `ok`, `fetching_original`, `disabled`). Param: `days` (default 30). Also shown at `/feeds`. |
| `GET /api/domains` | Domains ranked by distinct citing feeds. Param: `days`. |
| `GET /api/stats` | Totals and sweep cursor. |
| `POST /webhook` | Optional Miniflux webhook receiver. |
| `GET /healthz` | Liveness and database check. |

Interactive docs are at `/docs`. The API has no authentication, so keep it on your private network
or behind your reverse proxy's auth.

## CLI

```sh
docker compose exec linkflux python -m linkflux sweep      # catch up now
docker compose exec linkflux python -m linkflux reprocess  # re-extract all entries still in Miniflux
```

Filter changes are applied automatically on startup, so `reprocess` is rarely needed. Use it to
force a full re-extraction, for example after enabling "Fetch original content" on many feeds.

## Development

```sh
docker run -d --name pg -p 5432:5432 -e POSTGRES_PASSWORD=pg postgres:17-alpine
pip install -r requirements-dev.txt        # Python 3.11+
TEST_DATABASE_URL=postgresql://postgres:pg@localhost/postgres pytest
```

CI runs the tests on every push. Pushes to `main` and `v*` tags publish a multi-arch image
(amd64 and arm64) to `ghcr.io/ty-fi/linkflux`.

## Roadmap

- "Links" view inside ReactFlux: a small fork with a route and component that call `/api/links`.
- Per-feed boilerplate detection: links a single feed repeats in nearly every post.
