import asyncio
import json
import logging
import time

from aiohttp import web

from .models import AsyncCrawler
from .models import JSONStorage
from .models import CSVStorage
from .models import SQLiteStorage
import io   

async def start_site(port: int = 8769) -> web.AppRunner:
    async def index(request):
        links = "".join(f'<a href="/p{i}">p{i}</a>' for i in range(1, 11))
        return web.Response(
            text=f"<html><head><title>Index</title></head>"
                 f"<body><h1>Home</h1>{links}</body></html>",
            content_type="text/html",
        )

    async def page(request):
        n = request.match_info["n"]
        return web.Response(
            text=f"<html><head><title>Page {n}</title></head>"
                 f"<body><h1>P{n}</h1><p>text {n}</p></body></html>",
            content_type="text/html",
        )

    app = web.Application()
    app.router.add_get("/", index)
    app.router.add_get("/p{n}", page)
    runner = web.AppRunner(app)
    await runner.setup()
    await web.TCPSite(runner, "127.0.0.1", port).start()
    return runner


async def run_with(storage, label: str) -> dict:
    start = "http://127.0.0.1:8769/"
    t0 = time.perf_counter()
    async with AsyncCrawler(
        max_concurrent=5,
        max_depth=1,
        storage=storage,
        respect_robots=False,
    ) as crawler:
        results = await crawler.crawl([start], max_pages=15, same_domain_only=True)
        elapsed = time.perf_counter() - t0
        storage_stats = crawler.get_storage_stats()
    return {
        "label": label,
        "pages": len(results),
        "elapsed": elapsed,
        "saved": storage_stats["saved"],
        "failed": storage_stats["failed"],
    }


async def main() -> None:
    logging.basicConfig(level=logging.WARNING,
                        format="%(asctime)s %(levelname)s %(name)s: %(message)s")

    runner = await start_site()
    try:
        json_s = JSONStorage("out/results.jsonl", flush_every=10)
        csv_s = CSVStorage("out/results.csv", flush_every=10)
        sqlite_s = SQLiteStorage("out/results.db", batch_size=10)

        stats = []
        stats.append(await run_with(json_s, "JSON"))
        stats.append(await run_with(csv_s, "CSV"))
        stats.append(await run_with(sqlite_s, "SQLite"))

        print("\n" + "=" * 60)
        print(f"{'Storage':10} {'Pages':>6} {'Saved':>6} {'Failed':>7} {'Time':>7}")
        print("-" * 60)
        for s in stats:
            print(f"{s['label']:10} {s['pages']:>6} {s['saved']:>6} "
                  f"{s['failed']:>7} {s['elapsed']:>7.2f}s")
        print("=" * 60)

        # Чтение SQLite
        print("\n--- Первые 3 записи из SQLite ---")
        async with SQLiteStorage("out/results.db") as reader:
            await reader.init_db()
            for row in (await reader.read_all(limit=3)):
                print(f"  {row['url']}")
                print(f"    title={row['title']!r} "
                      f"links={len(row['links'])} "
                      f"text_len={len(row['text'])}")

        # Чтение JSON Lines
        print("\n--- Первая запись из JSON Lines ---")
        with open("out/results.jsonl", encoding="utf-8") as f:
            first = json.loads(f.readline())
            print(f"  {first['url']}")
            print(f"    title={first['title']!r} "
                  f"metadata={list(first['metadata'].keys())}")

        print("\nФайлы: out/results.jsonl, out/results.csv, out/results.db")
    finally:
        await runner.cleanup()


if __name__ == "__main__":
    asyncio.run(main())