# Async Crawler

Асинхронный краулер на `aiohttp`: параллельные запросы, очередь с приоритетами,
robots.txt, rate limiting, retry, circuit breaker, парсинг HTML, storage
(JSON/CSV/SQLite), sitemap, статистика, HTML-отчёт, YAML-конфиг, CLI.

## Установка

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
pip install -r requirements-dev.txt   # для тестов

Старт:
import asyncio
from models import AsyncCrawler

async def main():
    async with AsyncCrawler(max_concurrent=5, respect_robots=True) as c:
        results = await c.crawl(["https://example.com"], max_pages=20)
        print(f"Обработано {len(results)} страниц")

asyncio.run(main())
CLI:
python -m src.cli --urls https://example.com --max-pages 50 --output out/results.json
python -m src.cli --config config.yaml

Фасад:
from src.advanced_crawler import AdvancedCrawler

crawler = AdvancedCrawler.from_config("config.yaml")
await crawler.crawl()
print(crawler.get_stats())
crawler.export_to_html_report("report.html")
await crawler.close()

Возможности
Загрузка: параллельно, connection pooling, таймауты, max_depth/max_pages,
фильтры (same_domain_only, include/exclude_patterns)

Вежливость: robots.txt (Disallow, Crawl-delay), rate limiting
(global/per-domain), min_delay, jitter, SemaphoreManager

Ошибки: TransientError/PermanentError/NetworkError/AsyncTimeoutError,
RetryStrategy (per-type backoff, Retry-After для 429),
CircuitBreaker (open/half-open/close)

Данные: HTMLParser (текст, ссылки, метаданные, изображения, таблицы),
SitemapParser (index + .gz), storage (batch, upsert, индексы)

Отчётность: CrawlerStats, export_to_json, export_to_html_report
(Jinja2), логи в консоль + JSON-файл с ротацией, tqdm-прогресс

Управление: YAML-конфиг (CLI > YAML > defaults), argparse CLI

Запуск тестов:
pytest -v       
Покрытие: fetch_*, robots, rate limiter, retry, circuit breaker, очередь,
storage, sitemap, конфиг. Все тесты — на локальном aiohttp-сервере, без сети.

Конфигурация
Приоритет: CLI > YAML > defaults. Пример — config.yaml в корне.
Env: CRAWLER_MAX_PAGES, CRAWLER_STORAGE__TYPE и т.д.