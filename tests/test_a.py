import asyncio
import cProfile
import pstats
import time
import tracemalloc

import pytest


async def _run_crawl(crawler, urls):
    await crawler.crawl()


async def test_memory_growth(advanced_crawler_small):
    tracemalloc.start()
    before = tracemalloc.take_snapshot()

    await _run_crawl(advanced_crawler_small, N=100)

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
    await _run_crawl(advanced_crawler_small, N=50)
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