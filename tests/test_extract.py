import pytest

from linkflux.extract import extract_links, host_of, is_noise, is_self_link, normalize_url


@pytest.mark.parametrize(
    "href, base, expected",
    [
        ("https://Example.com/a/?utm_source=rss&b=2&a=1#frag", None, "https://example.com/a?a=1&b=2"),
        ("http://www.example.com:80/", None, "http://example.com/"),
        ("https://example.com:8443/x", None, "https://example.com:8443/x"),
        ("/post/1", "https://blog.example.org/feed/item", "https://blog.example.org/post/1"),
        ("https://user:pw@example.com/p?fbclid=abc&ref=hn", None, "https://example.com/p"),
        ("https://example.com/p?mc_cid=1&_hsenc=2&q=search", None, "https://example.com/p?q=search"),
        ("mailto:a@example.com", None, None),
        ("javascript:alert(1)", None, None),
        ("#footnote-1", "https://example.com", None),
        ("", None, None),
        ("https://localhost/x", None, None),
        ("https://[::1]:99999/", None, None),
    ],
)
def test_normalize_url(href, base, expected):
    assert normalize_url(href, base) == expected


def test_host_of():
    assert host_of("https://WWW.Example.com/x") == "example.com"
    assert host_of(None) == ""


@pytest.mark.parametrize(
    "url",
    [
        "https://twitter.com/intent/tweet?text=hi",
        "https://facebook.com/sharer/sharer.php?u=x",
        "https://linkedin.com/shareArticle?url=x",
        "https://example.com/image.JPG",
        "https://feeds.feedburner.com/foo",
        "https://i0.wp.com/example.com/pic",
    ],
)
def test_noise(url):
    assert is_noise(url)


def test_blocked_domains_include_subdomains():
    assert is_noise("https://cdn.tracker.io/x", blocked_domains=("tracker.io",))
    assert not is_noise("https://nottracker.io/x", blocked_domains=("tracker.io",))


def test_self_link():
    assert is_self_link("example.com", {"example.com"})
    assert is_self_link("blog.example.com", {"example.com"})
    assert is_self_link("example.com", {"blog.example.com"})
    assert not is_self_link("other.com", {"example.com"})
    assert not is_self_link("badexample.com", {"example.com"})


HTML = """
<article>
  <p>I liked <a href="https://Other.org/essay?utm_medium=feed">this essay on tools</a> a lot,
     and also <a href="/about">my about page</a>.</p>
  <ul><li>See <a href="https://github.com/miniflux/v2">Miniflux</a> too.</li></ul>
  <p><a href="https://other.org/essay"></a></p>
  <p><a href="https://twitter.com/intent/tweet?url=x">Share</a>
     <a href="https://example.com/2024/01/other-post">older post</a>
     <img src="https://cdn.example.net/x.png"></p>
</article>
"""


def test_extract_links_filters_and_dedupes():
    links = extract_links(HTML, base_url="https://example.com/post", self_hosts={"example.com"})
    by_url = {l.url: l for l in links}
    assert set(by_url) == {"https://other.org/essay", "https://github.com/miniflux/v2"}
    essay = by_url["https://other.org/essay"]
    assert essay.anchor_text == "this essay on tools"
    assert essay.domain == "other.org"
    assert essay.context.startswith("I liked this essay on tools")
    assert by_url["https://github.com/miniflux/v2"].context == "See Miniflux too."


def test_extract_links_can_keep_self_links():
    links = extract_links(HTML, base_url="https://example.com/post", self_hosts={"example.com"}, exclude_self=False)
    assert "https://example.com/about" in {l.url for l in links}


def test_extract_links_empty():
    assert extract_links(None) == []
    assert extract_links("   ") == []
    assert extract_links("<p>no links here</p>") == []


def test_entry_url_link_for_aggregator_feeds():
    from linkflux.extract import entry_url_link

    link = entry_url_link("https://github.com/foo/bar?utm_source=hn", " Show HN:  Bar ", {"news.ycombinator.com"})
    assert (link.url, link.domain, link.anchor_text) == ("https://github.com/foo/bar", "github.com", "Show HN: Bar")
    # A normal blog post's URL is on the feed's own site, so it isn't a citation.
    assert entry_url_link("https://blog.example.com/p/1", "Post", {"example.com"}) is None
    assert entry_url_link("https://github.com/x", "t", set()) is None


@pytest.mark.parametrize("url, blocked", [
    ("https://amazon.com/dp/B0123", True),
    ("https://www.amazon.co.uk/dp/B0123", True),
    ("https://amzn.to/3abc", True),
    ("https://link.amazon/xyz", True),
    ("https://bestbuy.com/site/x.p", True),
    ("https://go.skimresources.com/?id=1&url=x", True),
    ("https://linksynergy.com/deeplink?id=1", True),
    ("https://aws.amazon.com/blogs/aws/new-thing", False),
    ("https://corporate.walmart.com/news/2026/x", False),
    ("https://aboutamazon.com/news", False),
])
def test_retailer_blocklist(url, blocked):
    assert is_noise(url) is blocked
    assert is_noise(url, block_retailers=False) is False


def test_extract_links_drops_retailers():
    html = '<a href="https://www.amazon.com/dp/B1?tag=aff-20">Buy</a> <a href="https://aws.amazon.com/x">AWS</a>'
    assert [l.url for l in extract_links(html)] == ["https://aws.amazon.com/x"]
    assert len(extract_links(html, block_retailers=False)) == 2


@pytest.mark.parametrize(
    "url",
    [
        "https://click.nl.npr.org/?qs=abc",
        "https://email.news-alerts.ft.com/c/123",
        "https://us.list-manage.com/track/click?u=1&id=2",
        "https://poetryfoundation.us12.list-manage.com/track/click?u=1",
        "https://mailchi.mp/org/campaign",
        "https://substack.com/redirect/249b0132?j=token",
        "https://go.shopmy.us/p-123",
        "https://on.ltk.com/x",
        "https://etsy.com/listing/1",
    ],
)
def test_trackers_and_affiliates_are_noise(url):
    assert is_noise(url)


@pytest.mark.parametrize(
    "url",
    ["https://email.com/", "https://link.springer.com/article/1", "https://substack.com/@writer",
     "https://open.substack.com/pub/x/p/y", "https://clicks.example/"],
)
def test_tracker_rules_spare_real_pages(url):
    assert not is_noise(url)


def test_text_length():
    from linkflux.extract import text_length

    assert text_length("<p>Hello <b>world</b></p>") == 11
    assert text_length("") == 0 and text_length(None) == 0
