import argparse
import asyncio
import logging
import sys
from .models import setup_logging
from .config import load_config
from .models import AdvancedCrawler
import logging.handlers  

def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="crawler", description="Advanced async crawler")
    p.add_argument("--urls", nargs="+", help="Стартовые URL")
    p.add_argument("--max-pages", type=int)
    p.add_argument("--max-depth", type=int)
    p.add_argument("--output", help="Файл результатов (JSON)")
    p.add_argument("--config", help="YAML конфиг")
    p.add_argument("--respect-robots", action="store_true", default=None)
    p.add_argument("--rate-limit", type=float)
    p.add_argument("--log-level", choices=["DEBUG", "INFO", "WARNING", "ERROR"])
    return p


async def _run(args: argparse.Namespace) -> int:
    cfg = load_config(args.config)

    # CLI побеждает YAML только для явно переданных аргументов
    overrides = {}
    if args.urls: overrides["urls"] = args.urls
    if args.max_pages is not None: overrides["max_pages"] = args.max_pages
    if args.max_depth is not None: overrides["max_depth"] = args.max_depth
    if args.respect_robots is not None: overrides["respect_robots"] = args.respect_robots
    if args.rate_limit is not None: overrides["rate_limit"] = args.rate_limit
    if args.log_level: overrides["log_level"] = args.log_level

    cfg = cfg.model_copy(update=overrides)
    setup_logging(level=cfg.log_level, log_file=cfg.log_file)
    crawler = AdvancedCrawler.from_settings(cfg)
    try:
        await crawler.crawl()
        stats = crawler.get_stats()
        if args.output:
            crawler.export_to_json(args.output)
        crawler.export_to_html_report("report.html")
        print(f"Готово: {stats['total_pages']} страниц")
        return 0
    finally:
        await crawler.close()


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        return asyncio.run(_run(args))
    except KeyboardInterrupt:
        return 130
    except Exception as e:
        logging.exception("Fatal: %s", e)
        return 1


if __name__ == "__main__":
    sys.exit(main())