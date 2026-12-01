import httpx
import pytest

from linkflux.previews import BlockedAddress, fetch_preview, is_public_ip, make_client, parse_preview

PAGE = """<html><head>
<title>Fallback title</title>
<meta property="og:title" content="  The Real   Title ">
<meta property="og:description" content="What it is about.">
<meta property="og:image" content="/img/card.png">
<meta property="og:site_name" content="Example">
</head><body>hi</body></html>"""


def test_parse_preview_prefers_opengraph_and_resolves_image():
    p = parse_preview(PAGE, "https://example.com/post/1")
    assert p.title == "The Real Title"
    assert p.description == "What it is about."
    assert p.image == "https://example.com/img/card.png"
    assert p.site_name == "Example"


def test_parse_preview_falls_back():
    p = parse_preview('<title>Just a title</title><meta name="twitter:image" content="data:image/png;base64,xx">', "https://e.com")
    assert p.title == "Just a title"
    assert p.image == ""  # non-http images are dropped


@pytest.mark.parametrize("addr, public", [
    ("8.8.8.8", True), ("2606:4700:4700::1111", True),
    ("127.0.0.1", False), ("10.1.2.3", False), ("192.168.1.10", False), ("172.20.0.5", False),
    ("169.254.169.254", False), ("100.64.0.1", False), ("::1", False), ("fd00::1", False),
    ("::ffff:10.0.0.1", False), ("0.0.0.0", False), ("224.0.0.1", False),
])
def test_is_public_ip(addr, public):
    assert is_public_ip(addr) is public


async def allow_all(host):
    return None


async def test_fetch_follows_redirects_and_checks_every_hop():
    checked = []

    async def check(host):
        checked.append(host)
        if host == "internal.example":
            raise BlockedAddress("private")

    def handler(request):
        if request.url.host == "short.example":
            return httpx.Response(301, headers={"location": "https://example.com/post/1"})
        if request.url.host == "evil.example":
            return httpx.Response(302, headers={"location": "http://internal.example/admin"})
        return httpx.Response(200, headers={"content-type": "text/html; charset=utf-8"}, text=PAGE)

    async with make_client(httpx.MockTransport(handler)) as client:
        p = await fetch_preview(client, "https://short.example/x", check)
        assert p.title == "The Real Title" and p.image == "https://example.com/img/card.png"
        assert checked == ["short.example", "example.com"]
        with pytest.raises(BlockedAddress):
            await fetch_preview(client, "https://evil.example/", check)


async def test_fetch_skips_non_html_and_redirect_loops():
    def handler(request):
        if request.url.path == "/loop":
            return httpx.Response(302, headers={"location": "/loop"})
        return httpx.Response(200, headers={"content-type": "application/pdf"}, content=b"%PDF")

    async with make_client(httpx.MockTransport(handler)) as client:
        assert await fetch_preview(client, "https://example.com/doc.pdf", allow_all) is None
        with pytest.raises(httpx.TooManyRedirects):
            await fetch_preview(client, "https://example.com/loop", allow_all)


async def test_fetch_image_accepts_raster_and_rejects_svg_or_oversize():
    from linkflux.previews import MAX_IMAGE_BYTES, fetch_image

    def handler(request):
        if request.url.path.endswith(".svg"):
            return httpx.Response(200, headers={"content-type": "image/svg+xml"}, content=b"<svg/>")
        if request.url.path.endswith("big.png"):
            return httpx.Response(200, headers={"content-type": "image/png"}, content=b"x" * (MAX_IMAGE_BYTES + 10))
        return httpx.Response(200, headers={"content-type": "image/png; charset=binary"}, content=b"\x89PNG")

    async with make_client(httpx.MockTransport(handler)) as client:
        img = await fetch_image(client, "https://cdn.example/a.png", allow_all)
        assert (img.content_type, img.body) == ("image/png", b"\x89PNG")
        assert await fetch_image(client, "https://cdn.example/a.svg", allow_all) is None
        assert await fetch_image(client, "https://cdn.example/big.png", allow_all) is None


async def test_proxy_setting_builds_clients():
    for proxy in ("http://gluetun:8888", "socks5://tor:9050"):
        async with make_client(proxy=proxy):
            pass


def test_sweep_error_messages_are_actionable():
    from linkflux.config import Settings
    from linkflux.ingest import describe_sweep_error

    s = Settings(database_url="x", miniflux_url="http://miniflux:8080", miniflux_api_key="k")
    req = httpx.Request("GET", "http://miniflux:8080/v1/feeds")
    assert "MINIFLUX_URL" in describe_sweep_error(httpx.ConnectError("Name or service not known", request=req), s)
    unauthorized = httpx.HTTPStatusError("401", request=req, response=httpx.Response(401, request=req))
    assert "MINIFLUX_API_KEY" in describe_sweep_error(unauthorized, s)
    missing = httpx.HTTPStatusError("404", request=req, response=httpx.Response(404, request=req))
    assert "BASE_URL" in describe_sweep_error(missing, s)
    assert describe_sweep_error(ValueError("boom"), s) is None
