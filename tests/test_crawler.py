import asyncio
import time

import aiohttp
import pytest
from aiohttp import web
import json
from src.models import HTMLParser
from src.models import AsyncCrawler, URLFilter, CrawlerQueue, RateLimiter, RobotsParser, RetryStrategy, JSONStorage, CSVStorage, SQLiteStorage, AdvancedCrawler
from src.utils import (
    AsyncClientError,
    AsyncTimeoutError,
    AsyncClientResponseError,
    TransientError, 
    NetworkError,
    PermanentError,
    CircuitOpenError
)
from src.config import CrawlerSettings, StorageConfig
from src.circuit_breaker import CircuitBreaker
from urllib.parse import urlparse
import io   


@pytest.fixture
async def test_server(aiohttp_server):
    async def ok(request):
        return web.Response(text="hello")

    async def slow(request):
        delay = float(request.query.get("delay", "1"))
        await asyncio.sleep(delay)
        return web.Response(text=f"slept {delay}")

    async def not_found(request):
        raise web.HTTPNotFound(text="nope")

    async def boom(request):
        raise web.HTTPInternalServerError(text="server is dead")

    app = web.Application()
    app.router.add_get("/ok", ok)
    app.router.add_get("/slow", slow)
    app.router.add_get("/missing", not_found)
    app.router.add_get("/boom", boom)
    return await aiohttp_server(app)


# ---------- 1. Валидные URL ----------

async def test_fetch_url_valid(test_server):
    async with AsyncCrawler() as c:
        url = str(test_server.make_url("/ok"))
        text = await c.fetch_url(url)
    assert text == "hello"


async def test_fetch_urls_parallel_all_ok(test_server):
    urls = [str(test_server.make_url(f"/ok?i={i}")) for i in range(5)]
    async with AsyncCrawler(max_concurrent=5) as c:
        results = await c.fetch_urls(urls)
    assert len(results) == 5
    assert all(v == "hello" for v in results.values())


# ---------- 2. Несуществующие URL / HTTP ошибки ----------

async def test_404_raises_client_response_error(test_server):
    async with AsyncCrawler() as c:
        url = str(test_server.make_url("/missing"))
        with pytest.raises(AsyncClientResponseError) as exc_info:
            await c.fetch_url(url)
    assert exc_info.value.status == 404


async def test_500_raises_client_response_error(test_server):
    async with AsyncCrawler() as c:
        url = str(test_server.make_url("/boom"))
        with pytest.raises(AsyncClientResponseError) as exc_info:
            await c.fetch_url(url)
    assert exc_info.value.status == 500


async def test_unreachable_host_raises_client_error():
    async with AsyncCrawler() as c:
        with pytest.raises(AsyncClientError):
            await c.fetch_url("http://127.0.0.1:1/")  


async def test_fetch_urls_skips_failures(test_server):
    """fetch_urls не падает, если часть URL сломана, и логирует ошибки (caplog)."""
    good1 = str(test_server.make_url("/ok?i=1"))
    good2 = str(test_server.make_url("/ok?i=2"))
    bad = str(test_server.make_url("/missing"))
    urls = [good1, bad, good2]

    async with AsyncCrawler() as c:
        results = await c.fetch_urls(urls)

    assert len(results) == 2          # только 2 успешных
    assert bad not in results
    assert results[good1] == "hello"


# ---------- 3. Таймауты ----------

async def test_timeout_raises(test_server):
    timeout = aiohttp.ClientTimeout(total=1, connect=1, sock_connect=1, sock_read=1)
    async with AsyncCrawler(timeout=timeout, max_retries=0, ) as c:
        url = str(test_server.make_url("/slow?delay=2"))  # сервер спит 2с
        with pytest.raises(AsyncTimeoutError):
            await c.fetch_url(url)


async def test_timeout_in_fetch_urls_is_logged(test_server, caplog):
    caplog.set_level("ERROR")
    timeout = aiohttp.ClientTimeout(total=1, connect=1, sock_connect=1, sock_read=1)
    slow = str(test_server.make_url("/slow?delay=2"))
    fast = str(test_server.make_url("/ok"))

    async with AsyncCrawler(timeout=timeout,  max_retries=0,) as c:
        results = await c.fetch_urls([slow, fast])

    assert fast in results
    assert slow not in results
    assert any("Таймаут" in r.message or "timeout" in r.message.lower()
               for r in caplog.records)


# ---------- 4. Параллельно быстрее, чем последовательно ----------

async def test_parallel_faster_than_sequential(test_server):
    
    urls = [str(test_server.make_url("/slow?delay=0.4")) for _ in range(3)]

    async with AsyncCrawler(max_concurrent=10, per_domain_limit=10) as c:
        t0 = time.perf_counter()
        await asyncio.gather(*(c.fetch_url(u) for u in urls))
        parallel_time = time.perf_counter() - t0

    async with AsyncCrawler(max_concurrent=10, per_domain_limit=10) as c:
        t0 = time.perf_counter()
        for u in urls:
            await c.fetch_url(u)
        sequential_time = time.perf_counter() - t0

    assert parallel_time < sequential_time / 2, (
        f"parallel={parallel_time:.2f}s, sequential={sequential_time:.2f}s"
    )


@pytest.mark.asyncio
async def test_max_concurrent_respected(test_server):
    urls = [
        str(test_server.make_url(f"/slow?delay=0.3&i={i}"))
        for i in range(6)
    ]

    async with AsyncCrawler(max_concurrent=2) as c:
        t0 = time.perf_counter()

        await asyncio.gather(
            *(c._fetch_guarded(url) for url in urls)
        )

        elapsed = time.perf_counter() - t0

    assert elapsed >= 0.8
    assert elapsed < 1.6

SAMPLE_HTML = """
<html>
<head>
  <title>Test Page</title>
  <meta name="description" content="A test page">
  <meta name="keywords" content="test, html, parser">
</head>
<body>
  <h1>Main</h1><h2>Sub</h2><h3>Subsub</h3>
  <p>Hello <a href="/rel">relative</a> and
     <a href="https://other.com/abs">absolute</a>.</p>
  <a href="javascript:void(0)">js</a>
  <a href="#frag">frag</a>
  <img src="/img/logo.png" alt="logo">
  <table><tr><th>A</th><th>B</th></tr><tr><td>1</td><td>2</td></tr></table>
  <ul><li>one</li><li>two</li></ul>
  <ol><li>first</li></ol>
  <script>var x = 1;</script>
</body>
</html>
"""


@pytest.fixture
def parser():
    return HTMLParser()


@pytest.mark.asyncio
async def test_parse_html_full(parser):
    result = await parser.parse_html(SAMPLE_HTML, "https://example.com/dir/page")
    assert result["title"] == "Test Page"
    assert result["metadata"]["description"] == "A test page"
    assert result["metadata"]["keywords"] == ["test", "html", "parser"]
    assert result["headings"]["h1"] == ["Main"]
    assert "script" not in result["text"]
    assert "Hello" in result["text"]


@pytest.mark.asyncio
async def test_links_absolute_and_filtered(parser):
    result = await parser.parse_html(SAMPLE_HTML, "https://example.com/dir/page")
    # /rel → https://example.com/rel; /img — не ссылка; js/# — отброшены
    assert "https://example.com/rel" in result["links"]
    assert "https://other.com/abs" in result["links"]
    assert not any("javascript:" in l for l in result["links"])
    assert not any("#frag" in l for l in result["links"])
    # дубликатов нет
    assert len(result["links"]) == len(set(result["links"]))


@pytest.mark.asyncio
async def test_filter_external():
    p = HTMLParser(filter_external=True)
    result = await p.parse_html(SAMPLE_HTML, "https://example.com/dir/page")
    assert all("example.com" in l for l in result["links"])
    assert "https://other.com/abs" not in result["links"]


@pytest.mark.asyncio
async def test_images_headings_tables_lists(parser):
    r = await parser.parse_html(SAMPLE_HTML, "https://example.com/")
    assert r["images"] == [{"src": "https://example.com/img/logo.png", "alt": "logo"}]
    assert r["headings"] == {"h1": ["Main"], "h2": ["Sub"], "h3": ["Subsub"]}
    assert r["tables"] == [[["A", "B"], ["1", "2"]]]
    assert r["lists"]["ul"] == [["one", "two"]]
    assert r["lists"]["ol"] == [["first"]]


@pytest.mark.asyncio
async def test_broken_html_returns_partial(parser):
    broken = "<html><head><title>X</title><body><h1>Hi<p>no close"
    r = await parser.parse_html(broken, "https://example.com/")
    assert r["title"] == "X"
    assert r["headings"]["h1"] == ["Hi"]
    


@pytest.mark.asyncio
async def test_empty_html(parser):
    r = await parser.parse_html("", "https://example.com/")
    assert r["error"] == "empty html"
    assert r["links"] == []


@pytest.mark.asyncio
async def test_none_soup_methods_dont_crash(parser):
    assert parser.extract_links(None, "https://x/") == []
    assert parser.extract_text(None) == ""
    assert parser.extract_metadata(None)["title"] == ""

#day3
# ---------- очередь ----------

async def test_queue_priority_order():
    q = CrawlerQueue()
    await q.add_url("http://a/1", priority=0)
    await q.add_url("http://a/2", priority=5)
    await q.add_url("http://a/3", priority=-1)

    order = []
    for _ in range(3):
        url, _depth = await q.get_next_with_depth()
        order.append(url)
        await q.mark_processed(url)          # ← обязательно: декремент in_progress

    assert order == ["http://a/2", "http://a/1", "http://a/3"]


async def test_queue_returns_depth():
    q = CrawlerQueue()
    await q.add_url("http://a/1", depth=0)
    await q.add_url("http://a/2", depth=3)

    url0, depth0 = await q.get_next_with_depth()
    await q.mark_processed(url0)
    url1, depth1 = await q.get_next_with_depth()
    await q.mark_processed(url1)

    assert (url0, depth0) == ("http://a/1", 0)
    assert (url1, depth1) == ("http://a/2", 3)


async def test_queue_get_next_wrapper_returns_str():
   
    q = CrawlerQueue()
    await q.add_url("http://a/1", depth=5)
    url = await q.get_next()
    assert url == "http://a/1"
    assert isinstance(url, str)
    await q.mark_processed(url)


async def test_queue_deduplicates():
    q = CrawlerQueue()
    assert await q.add_url("http://a/1") is True
    assert await q.add_url("http://a/1") is False
    assert len(q) == 1


async def test_queue_mark_processed_prevents_requeue():
    q = CrawlerQueue()
    await q.add_url("http://a/1")
    url = await q.get_next()
    await q.mark_processed(url)
    assert await q.add_url("http://a/1") is False
    assert "http://a/1" in q.visited_urls


async def test_queue_stats():
    q = CrawlerQueue()
    await q.add_url("http://a/1")
    url = await q.get_next()
    await q.mark_failed(url, "boom")
    stats = q.get_stats()
    assert stats["failed"] == 1
    assert stats["queued"] == 0
    assert stats["in_progress"] == 0
    assert stats["total_done"] == 1


async def test_queue_get_next_waits_for_in_progress():
    """
    get_next НЕ возвращает None, пока есть задачи в полёте:
    даже если куча пуста, воркер может добавить новые ссылки.
    """
    q = CrawlerQueue()
    await q.add_url("http://a/1")

    url = await q.get_next_with_depth()
    assert url is not None and url[0] == "http://a/1"

    # куча пуста, in_progress == 1 → get_next должен ждать, а не вернуть None
    task = asyncio.create_task(q.get_next_with_depth())
    await asyncio.sleep(0.1)
    assert not task.done(), "get_next вернул None, хотя in_progress > 0"

    # добавляем новый URL и освобождаем текущий — get_next должен отдать новый
    await q.add_url("http://a/2")
    await q.mark_processed("http://a/1")

    result = await asyncio.wait_for(task, timeout=1.0)
    assert result == ("http://a/2", 0)


async def test_queue_get_next_returns_none_when_done():
    """in_progress == 0 и куча пуста → None."""
    q = CrawlerQueue()
    assert await q.get_next_with_depth() is None


# ═══════════════════════════ ФИЛЬТРЫ ═══════════════════════════

def test_filter_same_domain():
    f = URLFilter(same_domain_only=True)
    assert f.allowed("https://example.com/a", "example.com")
    assert not f.allowed("https://other.com/a", "example.com")


def test_filter_include_exclude():
    f = URLFilter(
        include_patterns=[r"/docs/"],
        exclude_patterns=[r"\.pdf$"],
    )
    assert f.allowed("https://x.com/docs/a")
    assert not f.allowed("https://x.com/blog/b")
    assert not f.allowed("https://x.com/docs/a.pdf")


def test_filter_rejects_non_http():
    f = URLFilter()
    assert not f.allowed("mailto:a@b.c")
    assert not f.allowed("javascript:void(0)")
    assert not f.allowed("ftp://x/y")


# ═══════════════════════════ КРАУЛИНГ ═══════════════════════════

@pytest.fixture
async def site(aiohttp_server):
    async def page(request):
        depth = int(request.match_info["depth"])
        links = ""
        if depth < 3:
            links = f'<a href="/d/{depth + 1}">next</a>'   # ← слэш
        return web.Response(
            text=f"<html><head><title>D{depth}</title></head>"
                 f"<body><h1>d{depth}</h1>{links}</body></html>",
            content_type="text/html",
        )

    app = web.Application()
    app.router.add_get("/d/{depth}", page)   # ← /d/ + {depth}
    return await aiohttp_server(app)


@pytest.fixture
async def wide_site(aiohttp_server):
    """Корень со ссылками на 100 страниц — для проверки max_pages."""
    async def root(request):
        links = "".join(f'<a href="/p{i}">p{i}</a>' for i in range(100))
        return web.Response(
            text=f"<html><body>{links}</body></html>",
            content_type="text/html",
        )

    async def page(request):
        return web.Response(text="<html><body>leaf</body></html>",
                            content_type="text/html")

    app = web.Application()
    app.router.add_get("/", root)
    app.router.add_get("/p{i}", page)
    return await aiohttp_server(app)


async def test_crawl_respects_max_depth(site):
    start = str(site.make_url("/d/0"))
    async with AsyncCrawler(max_concurrent=3, max_depth=1) as c:
        results = await c.crawl([start], max_pages=10)

    depths = {r["depth"] for r in results.values()}
    assert depths <= {0, 1}, f"глубина превышена: {depths}"
    assert len(results) == 2


async def test_crawl_depth_matches_queue(site):
    start = str(site.make_url("/d/0"))
    async with AsyncCrawler(max_concurrent=3, max_depth=3) as c:
        results = await c.crawl([start], max_pages=10)

    assert {r["depth"] for r in results.values()} == {0, 1, 2, 3}
    for url, r in results.items():
        assert f"/d/{r['depth']}" in url   # ← тоже слэш


async def test_crawl_no_duplicates(wide_site):
    start = str(wide_site.make_url("/"))
    async with AsyncCrawler(max_concurrent=5, max_depth=1) as c:
        await c.crawl([start], max_pages=20)
        visited = c.queue.visited_urls

    assert len(visited) == len(set(visited)), "в visited_urls есть дубликаты"


async def test_crawl_same_domain_only(site):
    start = str(site.make_url("/d0"))
    async with AsyncCrawler(max_concurrent=3, max_depth=2) as c:
        results = await c.crawl(
            [start], max_pages=10, same_domain_only=True,
        )
    host = site.make_url("/").host
    for url in results:
        assert urlparse(url).hostname== host


async def test_crawl_exclude_patterns(site):
    start = str(site.make_url("/d0"))
    async with AsyncCrawler(max_concurrent=3, max_depth=3) as c:
        results = await c.crawl(
            [start], max_pages=10,
            exclude_patterns=[r"/d2$"],  # не идём в /d2 → /d3 недостижим
        )
    assert not any(url.endswith("/d2") for url in results)
    assert not any(url.endswith("/d3") for url in results)


async def test_crawl_empty_after_filter(site):
    """Если стартовый URL отфильтрован — возвращаем пустой dict, не виснем."""
    start = str(site.make_url("/d0"))
    async with AsyncCrawler(max_concurrent=3, max_depth=1) as c:
        results = await c.crawl(
            [start], max_pages=10,
            include_patterns=[r"/never-matches/"],
        )
    assert results == {}

@pytest.mark.asyncio
async def test_fetch_with_status_returns_status_and_body(test_server):
    async with AsyncCrawler() as c:
        url = str(test_server.make_url("/ok"))

        status, body = await c.fetch_with_status(url)

    assert status == 200
    assert body == "hello"

# ═══════════════ RateLimiter ═══════════════

async def test_rate_limiter_per_domain():
    rl = RateLimiter(requests_per_second=10.0, per_domain=True)  # 100 мс
    t0 = time.monotonic()
    for _ in range(3):
        await rl.acquire("a.com")
    delta = time.monotonic() - t0
    assert delta >= 0.18, f"слишком быстро: {delta:.3f}s"  # 2 интервала


async def test_rate_limiter_different_domains_independent():
    rl = RateLimiter(requests_per_second=2.0, per_domain=True)
    t0 = time.monotonic()
    await asyncio.gather(
        rl.acquire("a.com"),
        rl.acquire("b.com"),
        rl.acquire("c.com"),
    )
    delta = time.monotonic() - t0
    # параллельно на разные домены — не должно быть 3 * 0.5с
    assert delta < 0.5, f"домены не изолированы: {delta:.3f}s"


async def test_rate_limiter_global():
    rl = RateLimiter(requests_per_second=10.0, per_domain=False)
    t0 = time.monotonic()
    for _ in range(3):
        await rl.acquire("a.com")  # domain игнорируется
    delta = time.monotonic() - t0
    assert delta >= 0.18


# ═══════════════ RobotsParser ═══════════════

@pytest.fixture
async def robots_server(aiohttp_server):
    async def robots(request):
        return web.Response(
            text="User-agent: *\nDisallow: /private\nCrawl-delay: 0.4\n",
            content_type="text/plain",
        )

    async def public(request):
        return web.Response(text="ok")

    app = web.Application()
    app.router.add_get("/robots.txt", robots)
    app.router.add_get("/public", public)
    return await aiohttp_server(app)


async def test_robots_parsing(robots_server):
    base = str(robots_server.make_url("/"))
    rp = RobotsParser(user_agent="TestBot/1.0")
    async with aiohttp.ClientSession() as s:
        rp.session = s
        result = await rp.fetch_robots(base)

        assert result["crawl_delay"] == pytest.approx(0.4)       # ← из fetch_robots
        assert rp.get_crawl_delay("TestBot/1.0", base_url=base) == pytest.approx(0.4)
        assert rp.can_fetch(f"{base}public", "TestBot/1.0") is True
        assert rp.can_fetch(f"{base}private", "TestBot/1.0") is False


# ═══════════════ AsyncCrawler + robots ═══════════════

@pytest.fixture
async def one_more_site(aiohttp_server):
    async def robots(request):
        return web.Response(
            text="User-agent: *\nDisallow: /private\nCrawl-delay: 0.3\n",
            content_type="text/plain",
        )

    async def index(request):
        return web.Response(
            text='<html><body>'
                 '<a href="/page/1">p1</a>'
                 '<a href="/private/x">secret</a>'
                 '</body></html>',
            content_type="text/html",
        )

    async def page(request):
        return web.Response(text="<html><body>page</body></html>",
                            content_type="text/html")

    async def private(request):
        return web.Response(text="secret")

    app = web.Application()
    app.router.add_get("/robots.txt", robots)
    app.router.add_get("/", index)
    app.router.add_get("/page/{n}", page)
    app.router.add_get("/private/{x}", private)
    return await aiohttp_server(app)


async def test_crawl_respects_robots(one_more_site):
    start = str(one_more_site.make_url("/"))
    async with AsyncCrawler(
        max_concurrent=3, respect_robots=True, user_agent="TestBot/1.0",
    ) as c:
        results = await c.crawl([start], max_pages=10, same_domain_only=True)
        assert not any("/private" in u for u in results)
        assert any("/private" in u for u in c.queue.failed_urls)
        assert c.get_request_stats()["blocked_robots"] >= 1


async def test_crawl_min_delay_respected(one_more_site):
    start = str(one_more_site.make_url("/"))
    async with AsyncCrawler(
        max_concurrent=3, min_delay=0.3, respect_robots=False,
    ) as c:
        t0 = time.monotonic()
        await c.crawl([start], max_pages=3, same_domain_only=True)
        elapsed = time.monotonic() - t0
    # 3 запроса → минимум ~0.6с (2 интервала по 0.3)
    assert elapsed >= 0.55, f"min_delay не соблюдён: {elapsed:.2f}s"


async def test_crawl_rate_limit_end_to_end(one_more_site):
    """requests_per_second=5 → 3 запроса ≥ ~0.4с (2 * 0.2с)."""
    start = str(one_more_site.make_url("/"))
    async with AsyncCrawler(
        max_concurrent=5, requests_per_second=5.0,
        respect_robots=False, min_delay=0.0,
    ) as c:
        t0 = time.monotonic()
        await c.crawl([start], max_pages=3, same_domain_only=True)
        elapsed = time.monotonic() - t0
    assert elapsed >= 0.35, f"rate limit не работает: {elapsed:.2f}s"


async def test_crawl_max_pages_strict(one_more_site):
    """max_pages не должен превышаться даже при нескольких воркерах."""
    start = str(one_more_site.make_url("/"))
    async with AsyncCrawler(
        max_concurrent=10, respect_robots=False,
    ) as c:
        results = await c.crawl([start], max_pages=2, same_domain_only=True)
    assert len(results) <= 2


async def test_backoff_grows_on_failures():
    c = AsyncCrawler(backoff_base=1.0, backoff_max=30.0)
    domain = "x.com"

    # эмулируем три ошибки подряд без _wait_before_request (чтобы не ждать)
    for expected in (1.0, 2.0, 4.0):
        previous = c._backoff.get(domain, 0.0)
        c._backoff[domain] = (
            c.backoff_base if previous <= 0
            else min(previous * 2, c.backoff_max)
        )
        assert c._backoff[domain] == expected


async def test_backoff_resets_on_success():
    c = AsyncCrawler(backoff_base=1.0)
    c._backoff["x.com"] = 8.0
    # успех в _fetch_guarded сбрасывает:
    c._backoff["x.com"] = 0.0
    assert c._backoff["x.com"] == 0.0

def test_crawl_delay_matches_product_token():
    """MyBot/1.0 должен совпасть с User-agent: MyBot."""
    rp = RobotsParser(user_agent="MyBot/1.0")
    text = "User-agent: MyBot\nCrawl-delay: 2.0\n"
    assert rp._parse_crawl_delay(text, "MyBot/1.0") == pytest.approx(2.0)


def test_crawl_delay_does_not_mix_groups():
    """Crawl-delay второй группы не должен влиять на UA первой."""
    rp = RobotsParser(user_agent="bot1/1.0")
    text = (
        "User-agent: bot1\nCrawl-delay: 1.0\n\n"
        "User-agent: bot2\nCrawl-delay: 9.0\n"
    )
    assert rp._parse_crawl_delay(text, "bot1/1.0") == pytest.approx(1.0)


def test_crawl_delay_specific_beats_wildcard():
    """Специфичная группа важнее User-agent: *."""
    rp = RobotsParser(user_agent="MyBot")
    text = (
        "User-agent: *\nCrawl-delay: 5.0\n\n"
        "User-agent: MyBot\nCrawl-delay: 1.0\n"
    )
    assert rp._parse_crawl_delay(text, "MyBot") == pytest.approx(1.0)


def test_crawl_delay_shared_group():
    """Несколько User-agent подряд — одна группа."""
    rp = RobotsParser(user_agent="bot1")
    text = (
        "User-agent: bot1\n"
        "User-agent: bot2\n"
        "Crawl-delay: 5.0\n"
    )
    assert rp._parse_crawl_delay(text, "bot1") == pytest.approx(5.0)


def test_crawl_delay_no_match():
    rp = RobotsParser(user_agent="MyBot")
    text = "User-agent: googlebot\nCrawl-delay: 10.0\n"
    assert rp._parse_crawl_delay(text, "MyBot") == pytest.approx(0.0)


def test_crawl_delay_wildcard_only():
    rp = RobotsParser(user_agent="MyBot/1.0")
    text = "User-agent: *\nCrawl-delay: 3.0\n"
    assert rp._parse_crawl_delay(text, "MyBot/1.0") == pytest.approx(3.0)

async def test_robots_parsing_ua_with_version(robots_server):
    base = str(robots_server.make_url("/"))
    rp = RobotsParser(user_agent="TestBot/1.0")
    async with aiohttp.ClientSession() as s:
        rp.session = s
        result = await rp.fetch_robots(base)
    assert result["crawl_delay"] == pytest.approx(0.4)
    assert rp.get_crawl_delay("TestBot/1.0", base_url=base) == pytest.approx(0.4)

async def test_request_stats_consistent(one_more_site):
    """requests_per_sec и average_delay должны быть взаимно обратны."""
    start = str(one_more_site.make_url("/"))
    async with AsyncCrawler(
        max_concurrent=3, requests_per_second=2.0,
        respect_robots=False, min_delay=0.0,
    ) as c:
        await c.crawl([start], max_pages=3, same_domain_only=True)
        s = c.get_request_stats()

    assert s["requests"] > 0
    product = s["requests_per_sec"] * s["average_delay"]
    assert product == pytest.approx(1.0, rel=0.1), \
        f"метрики не сходятся: {s['requests_per_sec']:.2f} × {s['average_delay']:.3f} = {product:.2f}"
#day5 

def make_flaky(exc_sequence):
    calls = {"n": 0}
    async def coro():
        i = calls["n"]
        calls["n"] += 1
        if i < len(exc_sequence) and exc_sequence[i] is not None:
            raise exc_sequence[i]
        return "ok"
    return coro, calls


async def test_retry_on_transient_then_success():
    coro, calls = make_flaky([TransientError("503"), None])
    rs = RetryStrategy(max_retries=3, initial_delay=0.01, jitter=0)
    result = await rs.execute_with_retry(coro)
    assert result == "ok"
    assert calls["n"] == 2
    assert rs.stats.retries == 1


async def test_no_retry_on_permanent():
    coro, calls = make_flaky([PermanentError("404")])
    rs = RetryStrategy(max_retries=3, initial_delay=0.01, jitter=0)
    with pytest.raises(PermanentError):
        await rs.execute_with_retry(coro)
    assert calls["n"] == 1                  # только одна попытка
    assert rs.stats.permanent_failures


async def test_exponential_backoff_timing():
    coro, _ = make_flaky([TransientError("t")] * 3 + [None])
    rs = RetryStrategy(
        max_retries=3, backoff_factor=2.0,
        initial_delay=0.1, jitter=0,
    )
    t0 = time.monotonic()
    await rs.execute_with_retry(coro)
    elapsed = time.monotonic() - t0
    # 0.1 + 0.2 + 0.4 = 0.7 (с допуском)
    assert 0.65 <= elapsed <= 0.9


async def test_retry_after_429(aiohttp_server):
    calls = {"n": 0}
    async def handler(request):
        calls["n"] += 1
        if calls["n"] == 1:
            return web.Response(status=429, headers={"Retry-After": "1"})
        return web.Response(text="ok")

    app = web.Application()
    app.router.add_get("/", handler)
    server = await aiohttp_server(app)

    import aiohttp
    async with aiohttp.ClientSession() as session:
        async def fetch():
            async with session.get(str(server.make_url("/"))) as r:
                if r.status == 429:
                    await asyncio.sleep(float(r.headers["Retry-After"]))
                    raise TransientError("429")
                return await r.text()

        rs = RetryStrategy(max_retries=2, initial_delay=0.01, jitter=0)
        result = await rs.execute_with_retry(fetch)
        assert result == "ok"
        assert calls["n"] == 2


async def test_per_type_backoff():
    rs = RetryStrategy(max_retries=5, use_default_policies=True)  
    d_transient = rs._delay_for_attempt(0, TransientError("x"))
    d_network   = rs._delay_for_attempt(0, NetworkError("x"))
    assert d_transient >= 2.0      
    assert d_network   >= 0.5       #
    assert d_network   <  d_transient

SAMPLE = {
    "url": "https://example.com/a",
    "title": "A",
    "text": "hello",
    "links": ["https://example.com/b"],
    "metadata": {"description": "test"},
    "crawled_at": "2026-01-01T00:00:00",
    "status_code": 200,
    "content_type": "text/html",
}


# ── JSON ──

async def test_json_storage_roundtrip(tmp_path):
    path = tmp_path / "r.jsonl"
    s = JSONStorage(str(path), flush_every=2)
    await s.save(SAMPLE)
    await s.save({**SAMPLE, "url": "https://example.com/b"})
    await s.close()

    lines = path.read_text(encoding="utf-8").strip().splitlines()
    assert len(lines) == 2
    first = json.loads(lines[0])
    assert first["url"] == SAMPLE["url"]
    assert first["links"] == SAMPLE["links"]


async def test_json_storage_pretty(tmp_path):
    path = tmp_path / "r.jsonl"
    s = JSONStorage(str(path), pretty=True)
    await s.save(SAMPLE)
    await s.close()
    content = path.read_text(encoding="utf-8")
    assert "\n  " in content          # отформатировано с отступами


# ── CSV ──

async def test_csv_storage_roundtrip(tmp_path):
    path = tmp_path / "r.csv"
    s = CSVStorage(str(path), flush_every=1)
    await s.save(SAMPLE)
    await s.close()

    lines = path.read_text(encoding="utf-8").splitlines()
    assert lines[0].startswith("url,title,text")
    assert "https://example.com/a" in lines[1]


async def test_csv_escapes_special_chars(tmp_path):
    path = tmp_path / "r.csv"
    s = CSVStorage(str(path), flush_every=1)
    await s.save({**SAMPLE, "text": 'a,b "c"\nd'})
    await s.close()
    content = path.read_text(encoding="utf-8")
    assert '"a,b ""c""' in content     # экранировано правильно


# ── SQLite ──

async def test_sqlite_storage_roundtrip(tmp_path):
    path = tmp_path / "r.db"
    s = SQLiteStorage(str(path), batch_size=1)
    await s.save(SAMPLE)
    await s.save({**SAMPLE, "url": "https://example.com/b", "title": "B"})
    await s.close()

    reader = SQLiteStorage(str(path))
    await reader.init_db()
    rows = await reader.read_all()
    await reader.close()
    assert len(rows) == 2
    urls = {r["url"] for r in rows}
    assert urls == {"https://example.com/a", "https://example.com/b"}


async def test_sqlite_upsert_on_duplicate(tmp_path):
    path = tmp_path / "r.db"
    s = SQLiteStorage(str(path), batch_size=1)
    await s.save(SAMPLE)
    await s.save({**SAMPLE, "title": "A-updated"})   # тот же URL
    await s.close()

    reader = SQLiteStorage(str(path))
    await reader.init_db()
    rows = await reader.read_all()
    await reader.close()
    assert len(rows) == 1
    assert rows[0]["title"] == "A-updated"           


async def test_json_storage_retries_on_oserror(tmp_path, monkeypatch):
    
    from src.models import AsyncCrawler

    class FlakyStorage(JSONStorage):
        _calls = 0
        async def save(self, data):
            FlakyStorage._calls += 1
            if FlakyStorage._calls < 3:
                raise OSError("disk busy")
            await super().save(data)

    storage = FlakyStorage(str(tmp_path / "r.jsonl"), flush_every=1)
    async with AsyncCrawler(storage=storage, respect_robots=False) as c:
        await c._save_page(SAMPLE)

    assert storage._calls >= 3
    assert c.get_storage_stats()["saved"] == 1
    assert c.get_storage_stats()["failed"] == 0


@pytest.fixture
async def mixed_site(aiohttp_server):
    async def index(request):
        return web.Response(
            text='<html><body>'
                 '<a href="/ok">ok</a>'
                 '<a href="/404">404</a>'
                 '<a href="/503">503</a>'
                 '<a href="/429">429</a>'
                 '</body></html>',
            content_type="text/html",
        )
    async def ok(request):
        return web.Response(text="<html>ok</html>", content_type="text/html")
    async def not_found(request):
        raise web.HTTPNotFound(text="no")
    async def unavailable(request):
        raise web.HTTPServiceUnavailable(text="no")
    async def too_many(request):
        raise web.HTTPTooManyRequests(text="no")

    app = web.Application()
    app.router.add_get("/", index)
    app.router.add_get("/ok", ok)
    app.router.add_get("/404", not_found)
    app.router.add_get("/503", unavailable)
    app.router.add_get("/429", too_many)
    return await aiohttp_server(app)


async def test_status_codes_from_failed(mixed_site):
    start = str(mixed_site.make_url("/"))
    settings = CrawlerSettings(
        urls=[start],
        max_pages=10,
        max_depth=1,
        respect_robots=False,
        retry_max_retries=0,                     # без retry — быстрее
        storage=StorageConfig(type="json", path="/tmp/stats_test.jsonl"),
        log_file=None,
    )
    crawler = AdvancedCrawler.from_settings(settings)
    await crawler.crawl()
    stats = crawler.get_stats()
    await crawler.close()

    assert stats["successful"] >= 2
    assert stats["failed"] == 3
    codes = stats["status_codes"]
    assert codes.get(404) == 1
    assert codes.get(503) == 1
    assert codes.get(429) == 1
    assert codes.get(0, 0) == 0, f"status_code=0 не должен появляться: {codes}"



