import asyncio
import cProfile
import pstats
import time
import tracemalloc
from src.config import CrawlerSettings, StorageConfig
from src.models import AdvancedCrawler
import pytest
from aiohttp import web

@pytest.fixture
async def perf_site(aiohttp_server):
    async def index(request):
        return web.Response(
            text="<html><body>" + "".join(
                f'<a href="/p{i}">p{i}</a>' for i in range(1, 1500)
            ) + "</body></html>",
            content_type="text/html",
        )

    async def page(request):
        n = request.match_info["n"]
        return web.Response(
            text=f"<html><head><title>P{n}</title></head>"
                 f"<body><h1>P{n}</h1></body></html>",
            content_type="text/html",
        )

    app = web.Application()
    app.router.add_get("/", index)
    app.router.add_get("/p{n}", page)
    return await aiohttp_server(app)


@pytest.fixture
def advanced_crawler_small(perf_site):
   
    start = str(perf_site.make_url("/"))
    settings = CrawlerSettings(
        urls=[start],
        max_pages=100,
        max_depth=1,
        max_concurrent=5,
        respect_robots=False,
        storage=StorageConfig(type="json", path="/tmp/perf_small.jsonl"),
        log_file=None,               # не мусорим в logs/
    )
    return AdvancedCrawler.from_settings(settings)


@pytest.fixture
def advanced_crawler_factory(perf_site):
    
    start = str(perf_site.make_url("/"))

    def make(n: int) -> AdvancedCrawler:
        settings = CrawlerSettings(
            urls=[start],
            max_pages=n,
            max_depth=1,
            max_concurrent=10,
            respect_robots=False,
            storage=StorageConfig(type="json", path=f"/tmp/perf_{n}.jsonl"),
            log_file=None,
        )
        return AdvancedCrawler.from_settings(settings)

    return make

async def _run_crawl(crawler):
    await crawler.crawl()


async def test_memory_growth(advanced_crawler_small):
    tracemalloc.start()
    before = tracemalloc.take_snapshot()

    await _run_crawl(advanced_crawler_small)

    after = tracemalloc.take_snapshot()
    tracemalloc.stop()

    diff = after.compare_to(before, "lineno")
    top = sorted(diff, key=lambda s: s.size_diff, reverse=True)[:5]
    print("\nTop memory diff:")
    for s in top:
        print(f"  {s}")


async def test_cpu_profile(advanced_crawler_small):
    profiler = cProfile.Profile()
    profiler.enable()
    await _run_crawl(advanced_crawler_small)
    profiler.disable()

    stream = pstats.Stats(profiler).sort_stats("cumulative")
    stream.print_stats(10)


@pytest.mark.parametrize("n", [100, 500, 1000])
async def test_scalability(advanced_crawler_factory, n):
    crawler = advanced_crawler_factory(n)
    t0 = time.perf_counter()
    await crawler.crawl()
    elapsed = time.perf_counter() - t0
    rate = n / elapsed
    print(f"N={n}: {elapsed:.2f}s, {rate:.1f} pages/s")
    assert rate > 10, f"too slow: {rate:.1f} pages/s"