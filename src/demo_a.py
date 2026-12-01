# demo_advanced.py
import asyncio
import logging

from aiohttp import web

from .models import AdvancedCrawler
from .config import CrawlerSettings, StorageConfig


async def start_site(port: int = 8770) -> web.AppRunner:
    async def sitemap(request):
        urls = "".join(
            f"<url><loc>http://127.0.0.1:{port}/p{i}</loc></url>"
            for i in range(1, 6)
        )
        return web.Response(
            text=f'<?xml version="1.0"?>'
                 f'<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">'
                 f'{urls}</urlset>',
            content_type="application/xml",
        )

    async def index(request):
        return web.Response(
            text="<html><body><h1>Index</h1></body></html>",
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
    app.router.add_get("/sitemap.xml", sitemap)
    app.router.add_get("/", index)
    app.router.add_get("/p{n}", page)
    runner = web.AppRunner(app)
    await runner.setup()
    await web.TCPSite(runner, "127.0.0.1", port).start()
    return runner


async def main():
    logging.basicConfig(level=logging.INFO)
    runner = await start_site()
    try:
        settings = CrawlerSettings(
            urls=[f"http://127.0.0.1:8770/sitemap.xml"],
            max_pages=10,
            storage=StorageConfig(type="sqlite", path="out/advanced.db"),
            respect_robots=False,
        )
        crawler = AdvancedCrawler.from_settings(settings)
        await crawler.crawl()
        stats = crawler.get_stats()
        print(f"Обработано: {stats['total_pages']} страниц")
        print(f"Успешно: {stats['successful']}")
        print(f"Ошибок: {stats['failed']}")
        crawler.export_to_html_report("out/report.html")
        await crawler.close()
        print("Отчёт: out/report.html")
    finally:
        await runner.cleanup()


if __name__ == "__main__":
    asyncio.run(main())