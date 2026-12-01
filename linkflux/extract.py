"""Pull outbound links out of entry HTML, normalize them, and drop the noise."""

from __future__ import annotations

import re
from dataclasses import dataclass
from urllib.parse import parse_qsl, urlencode, urljoin, urlsplit, urlunsplit

from selectolax.lexbor import LexborHTMLParser

# Query parameters that only exist for tracking and never change the target page.
TRACKING_PARAMS = frozenset(
    {
        "fbclid", "gclid", "dclid", "gbraid", "wbraid", "msclkid", "yclid", "twclid",
        "igshid", "igsh", "mkt_tok", "ref", "ref_src", "ref_url", "referrer",
        "_ga", "_gl", "oly_anon_id", "oly_enc_id", "vero_id", "wickedid", "rb_clickid",
        "s_cid", "cmpid", "ncid", "sr_share", "spm", "si", "trk",
    }
)
TRACKING_PREFIXES = ("utm_", "mc_", "_hs", "hsa_", "pk_", "mtm_", "matomo_", "ga_")

# Hosts that never point at content worth aggregating (feed plumbing, trackers, avatars).
DEFAULT_BLOCKED_DOMAINS = frozenset(
    {
        "feeds.feedburner.com", "feedproxy.google.com", "feedburner.com", "feedblitz.com",
        "feeds.feedblitz.com", "pixel.wp.com", "stats.wordpress.com", "i0.wp.com",
        "i1.wp.com", "i2.wp.com", "gravatar.com", "doubleclick.net", "addtoany.com",
        "share.flipboard.com", "feedly.com", "add.my.yahoo.com", "fusion.google.com",
        # Email click-trackers and newsletter plumbing: every URL carries a per-recipient token, so
        # they never match across feeds and only hide the real target.
        "list-manage.com", "mailchi.mp", "campaign-archive.com", "sendgrid.net", "mandrillapp.com",
        "hubspotlinks.com", "mail.beehiiv.com",
    }
)

# First host labels used by email click-tracking subdomains (click.nl.npr.org, email.news-alerts.ft.com).
# Only applied to hosts with at least three labels, so e.g. email.com itself is untouched.
TRACKER_HOST_PREFIXES = ("click.", "clicks.", "email.", "trk.", "track.", "tracking.")

# (host, path prefix) pairs for redirectors that wrap the real link.
TRACKER_PATTERNS = (("substack.com", "/redirect/"),)

# Bump when the built-in filters change, so existing installs purge and re-extract automatically.
FILTER_VERSION = 4

# Online stores, matched on the exact host so e.g. aws.amazon.com or corporate.walmart.com still count.
RETAILER_HOSTS = frozenset(
    {
        "amazon.com", "smile.amazon.com", "amazon.co.uk", "amazon.ca", "amazon.de", "amazon.fr",
        "amazon.it", "amazon.es", "amazon.co.jp", "amazon.in", "amazon.com.au", "amazon.com.mx",
        "amazon.com.br", "amazon.nl", "amazon.se", "amzn.to", "amzn.eu", "a.co", "link.amazon",
        "walmart.com", "bestbuy.com", "target.com", "ebay.com", "ebay.co.uk", "newegg.com",
        "bhphotovideo.com", "costco.com", "homedepot.com", "lowes.com", "kohls.com", "macys.com",
        "nordstrom.com", "wayfair.com", "overstock.com", "samsclub.com", "staples.com",
        "officedepot.com", "rei.com", "dickssportinggoods.com", "chewy.com", "zappos.com",
        "aliexpress.com", "temu.com", "shein.com", "adorama.com", "microcenter.com",
        "gamestop.com", "qvc.com", "woot.com", "meh.com", "crutchfield.com", "sweetwater.com",
        "etsy.com",
    }
)

# Affiliate-link redirectors; matched with subdomains.
AFFILIATE_DOMAINS = frozenset(
    {
        "skimresources.com", "redirectingat.com", "skimlinks.com", "viglink.com", "linksynergy.com",
        "shareasale.com", "anrdoezrs.net", "jdoqocy.com", "tkqlhce.com", "dpbolvw.net", "kqzyfj.com",
        "awin1.com", "pjtra.com", "pntra.com", "pjatr.com", "gopjn.com", "sjv.io", "pxf.io",
        "ojrq.net", "evyy.net", "avantlink.com", "howl.me", "geni.us", "fave.co", "shop-links.co",
        "go2cloud.org", "rstyle.me", "shopstyle.it", "ltk.app", "liketk.it", "linkby.com",
        "sovrn.co", "narrativ.com", "bam-x.com", "zlnk.co", "shopmy.us", "ltk.com",
    }
)

# (host, path prefix) pairs for share buttons and "post this" intents.
SHARE_PATTERNS = (
    ("twitter.com", "/intent"), ("twitter.com", "/share"), ("x.com", "/intent"),
    ("x.com", "/share"), ("facebook.com", "/sharer"), ("facebook.com", "/share"),
    ("facebook.com", "/dialog/share"), ("linkedin.com", "/sharearticle"),
    ("linkedin.com", "/shareArticle"), ("linkedin.com", "/share"),
    ("reddit.com", "/submit"), ("pinterest.com", "/pin/create"),
    ("news.ycombinator.com", "/submitlink"), ("t.me", "/share"), ("telegram.me", "/share"),
    ("bsky.app", "/intent"), ("getpocket.com", "/save"), ("getpocket.com", "/edit"),
    ("buffer.com", "/add"), ("tumblr.com", "/share"), ("tumblr.com", "/widgets/share"),
    ("wa.me", "/"), ("api.whatsapp.com", "/send"), ("threads.net", "/intent"),
    ("mastodonshare.com", "/"), ("toot.kytta.dev", "/"), ("instapaper.com", "/hello"),
)

MEDIA_EXTENSIONS = (
    ".jpg", ".jpeg", ".png", ".gif", ".webp", ".svg", ".avif", ".bmp", ".ico", ".tif",
    ".tiff", ".heic", ".mp3", ".m4a", ".ogg", ".wav", ".mp4", ".m4v", ".mov", ".webm",
    ".css", ".js",
)

# Elements whose text makes a sensible "context" snippet around a link.
CONTEXT_TAGS = frozenset(
    {"p", "li", "blockquote", "dd", "dt", "td", "th", "figcaption", "h1", "h2", "h3",
     "h4", "h5", "h6", "pre", "section", "article"}
)
CONTEXT_MAX_CHARS = 400
ANCHOR_MAX_CHARS = 300

_WHITESPACE = re.compile(r"\s+")


@dataclass(frozen=True)
class Link:
    url: str
    domain: str
    anchor_text: str
    context: str


def squash(text: str | None) -> str:
    return _WHITESPACE.sub(" ", text or "").strip()


def host_of(url: str | None) -> str:
    """Lowercased hostname without a leading www., or '' if unparseable."""
    if not url:
        return ""
    try:
        host = (urlsplit(url.strip()).hostname or "").lower().rstrip(".")
    except ValueError:
        return ""
    return host[4:] if host.startswith("www.") else host


def _is_tracking_param(key: str) -> bool:
    key = key.lower()
    return key in TRACKING_PARAMS or key.startswith(TRACKING_PREFIXES)


def normalize_url(href: str | None, base: str | None = None) -> str | None:
    """Canonicalize an href so the same target dedupes across feeds.

    Resolves relative URLs against ``base``, keeps only http(s), lowercases the
    host and drops ``www.``, default ports, credentials, fragments, tracking
    parameters and trailing slashes, and sorts the remaining query parameters.
    """
    href = (href or "").strip()
    if not href or href.startswith("#"):
        return None
    if base:
        try:
            href = urljoin(base, href)
        except ValueError:
            return None
    try:
        parts = urlsplit(href)
        port = parts.port
    except ValueError:
        return None

    scheme = parts.scheme.lower()
    if scheme not in ("http", "https"):
        return None
    host = (parts.hostname or "").lower().rstrip(".")
    if not host or ("." not in host and ":" not in host):
        return None
    if host.startswith("www."):
        host = host[4:]
    if ":" in host:  # IPv6 literal
        host = f"[{host}]"
    netloc = host
    if port is not None and (scheme, port) not in (("http", 80), ("https", 443)):
        netloc = f"{host}:{port}"

    query = sorted(
        (k, v) for k, v in parse_qsl(parts.query, keep_blank_values=True) if not _is_tracking_param(k)
    )
    path = parts.path or "/"
    if len(path) > 1:
        path = path.rstrip("/") or "/"
    return urlunsplit((scheme, netloc, path, urlencode(query), ""))


def _matches_domain(host: str, domains) -> bool:
    return any(host == d or host.endswith("." + d) for d in domains)


def is_self_link(host: str, self_hosts) -> bool:
    """True when ``host`` is the feed's own site, a subdomain of it, or its parent."""
    for own in self_hosts:
        if own and (host == own or host.endswith("." + own) or own.endswith("." + host)):
            return True
    return False


def is_noise(url: str, blocked_domains=(), block_retailers: bool = True) -> bool:
    parts = urlsplit(url)
    host = parts.hostname or ""
    if host.startswith("www."):
        host = host[4:]
    if _matches_domain(host, DEFAULT_BLOCKED_DOMAINS) or _matches_domain(host, blocked_domains):
        return True
    if host.count(".") >= 2 and host.startswith(TRACKER_HOST_PREFIXES):
        return True
    if block_retailers and (host in RETAILER_HOSTS or _matches_domain(host, AFFILIATE_DOMAINS)):
        return True
    path = parts.path
    path_lower = path.lower()
    for share_host, prefix in SHARE_PATTERNS + TRACKER_PATTERNS:
        if (host == share_host or host.endswith("." + share_host)) and path_lower.startswith(prefix.lower()):
            return True
    return path_lower.endswith(MEDIA_EXTENSIONS)


def _context_for(node) -> str:
    current = node.parent
    while current is not None and current.tag not in ("body", "html", "-undef"):
        if current.tag in CONTEXT_TAGS:
            text = squash(current.text(separator=" "))
            if len(text) > CONTEXT_MAX_CHARS:
                text = text[: CONTEXT_MAX_CHARS - 1].rstrip() + "…"
            return text
        current = current.parent
    return ""


def entry_url_link(
    url: str | None, title: str | None, self_hosts=(), blocked_domains=(), block_retailers: bool = True
) -> Link | None:
    """The entry's own URL as a citation, when it points off-site.

    Link-aggregator feeds (Hacker News, Lobsters, Reddit) and link blogs put the
    cited article in the entry URL rather than in the body.
    """
    normalized = normalize_url(url)
    if normalized is None or is_noise(normalized, blocked_domains, block_retailers):
        return None
    domain = host_of(normalized)
    self_hosts = {h for h in (s.lower().removeprefix("www.") for s in self_hosts) if h}
    if not self_hosts or is_self_link(domain, self_hosts):
        return None
    return Link(url=normalized, domain=domain, anchor_text=squash(title)[:ANCHOR_MAX_CHARS], context="")


def extract_links(
    html: str | None,
    base_url: str | None = None,
    self_hosts=(),
    blocked_domains=(),
    exclude_self: bool = True,
    block_retailers: bool = True,
) -> list[Link]:
    """Return the distinct, normalized, non-noise links in an entry's HTML."""
    if not html or not html.strip():
        return []
    tree = LexborHTMLParser(html)
    self_hosts = {h for h in (s.lower().removeprefix("www.") for s in self_hosts) if h}
    found: dict[str, Link] = {}
    for node in tree.css("a[href]"):
        url = normalize_url(node.attributes.get("href"), base_url)
        if url is None or is_noise(url, blocked_domains, block_retailers):
            continue
        domain = host_of(url)
        if exclude_self and is_self_link(domain, self_hosts):
            continue
        anchor = squash(node.text(separator=" "))[:ANCHOR_MAX_CHARS]
        existing = found.get(url)
        if existing is not None and (existing.anchor_text or not anchor):
            continue
        found[url] = Link(url=url, domain=domain, anchor_text=anchor, context=_context_for(node))
    return list(found.values())


def text_length(html: str | None) -> int:
    """Characters of visible text in an entry, for spotting feeds that only ship summaries."""
    if not html or not html.strip():
        return 0
    body = LexborHTMLParser(html).body
    return len(squash(body.text(separator=" "))) if body is not None else 0
