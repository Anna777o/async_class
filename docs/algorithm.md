# ALGORITHM.md

Устройство проекта: как компоненты связаны, что делает каждый, в каком порядке
всё происходит. Для запуска и API — `README.md`.

## 1. Структура
src/
├── models.py # AsyncCrawler, CrawlerQueue, SemaphoreManager, CrawlerStats, SitemapParser
│ # URLFilter, RateLimiter, RetryStrategy, HTMLParser,
│ # RobotsParser, JSONStorage, CSVStorage, SQLiteStorage
├── circuit_breaker.py # CircuitBreaker, CircuitOpenError
├── config.py # CrawlerSettings (pydantic-settings)
├── cli.py # argparse CLI, main(argv)
├── # фасад: AsyncCrawler + config + stats + storage
├── utils.py # классификация исключений
└── templates/
└── report.html.j2 # Jinja2-шаблон отчёта


## 2. Поток управления (сверху вниз)

cli.main(argv)
└─ load_config(--config) # pydantic-settings: YAML → CrawlerSettings
└─ CLI-overrides (--urls, --max-pages, ...)
└─ AdvancedCrawler.from_settings(cfg)
└─ AsyncCrawler(...) # + storage
└─ crawl(start_urls, max_pages)
├─ SitemapParser.fetch_sitemap(url) # если URL похож на sitemap
├─ CrawlerQueue.add_url(seed, depth=0)
├─ N воркеров:
│ get_next_with_depth() → _process_one(url, depth)
└─ progress-репортер (tqdm + queue.get_stats())
├─ stats.record_page(...) для каждого результата
├─ export_to_json / export_to_html_report
└─ close(): storage.close() → session.close()


## 3. `_process_one` — ядро одной страницы

_process_one(queue, url, depth, filter, start_host):
try:
status, html = _fetch_guarded(url) # см. §4
parsed = HTMLParser.parse_html(html, url) # никогда не бросает
storage.save({...}) # через RetryStrategy(OSError)
if depth < max_depth:
for link in parsed.links:
if filter.allowed(link, start_host):
queue.add_url(link, priority=-depth, depth=depth+1)
queue.mark_processed(url, result)
except PermanentError → mark_failed (без повторов)
except TransientError → mark_failed
except NetworkError → mark_failed
except CircuitOpenError→ mark_failed
except Exception → mark_failed + logger.exception
return result


Правила:
- **Дедупликация** только в `CrawlerQueue.add_url` (`_seen` + `_processed` + `_failed`).
- **Фильтрация** до `add_url`, не после.
- **Парсинг не роняет страницу** — ошибки парсинга идут в `result["parse_warning"]`,
  `result["error"]` только для сетевых/HTTP.

## 4. `_fetch_guarded` — цепочка вежливости и ошибок

Порядок слоёв (важен):

_get_session() # ленивая сессия + robots.session

_check_robots(url) # fetch_robots (кэш по домену)
→ если Disallow → PermanentError

circuit_breaker.allow_request(domain)
→ если OPEN → CircuitOpenError (без сетевого запроса)

sem.limit(url) # global + per-domain

_fetch_with_retry(url):
attempt_fn(attempt):
_wait_before_request(url) # ← В КАЖДОЙ ПОПЫТКЕ
rate_limiter.acquire(domain)
min_delay + Crawl-delay + backoff + jitter
timeout = _timeout_for_attempt(attempt) # ×1.5^attempt
fetch_with_status(url, timeout)
RetryStrategy.execute_with_retry(attempt_aware=True)

circuit_breaker.record_success/failure


Почему `_wait_before_request` **внутри** retry: повтор после 429/503/таймаута
тоже должен проходить через RateLimiter/Crawl-delay — иначе повторные запросы
обходят правила вежливости.

## 5. Классификация ошибок (`utils.py`)

AsyncClassException
├── AsyncClientError
│ ├── AsyncTimeoutError (retry)
│ └── NetworkError (retry)
└── AsyncClientResponseError (.status)
├── TransientError (retry): 429, 500, 502, 503, 504, 529
└── PermanentError (no retry): 400, 401, 403, 404, 405, 410
└── CircuitOpenError

RETRYABLE_STATUS = {429, 500, 502, 503, 504, 529}
PERMANENT_STATUS = {400, 401, 403, 404, 405, 410}


`fetch_with_status` **не** использует `raise_for_status()` — статусы
классифицируются явно, чтобы 500 шёл в `TransientError`, 404 — в `PermanentError`.

## 6. `RetryStrategy`
execute_with_retry(coro, attempt_aware=False):
attempts_by_type = defaultdict(int)
while True:
try:
result = await coro(attempt=total_attempt) if attempt_aware else coro()
return result
except PermanentError:
raise # без повторов
except BaseException as e:
attempts_by_type[type(e)] += 1
if not retryable(e): raise
if attempts_by_type[type(e)] > max_for_type(e): raise
delay = _delay_for_attempt(per_type_attempt, e)
await asyncio.sleep(delay)

- `retry_on = (TransientError, NetworkError, AsyncTimeoutError)`.
- `max_retries` **per-type**: `DEFAULT_POLICIES.get(type(e)).max_retries`,
  fallback на `self.max_retries`.
- `_delay_for_attempt(attempt, exc)`:
  - `use_default_policies=True` → политика по типу (`TransientError`: initial 2.0,
    `NetworkError`: initial 0.5, ...);
  - иначе — `self.initial_delay * (self.backoff_factor ** attempt)` + jitter.
- `attempt_aware=True` → в корутину передаётся `attempt=N`, чтобы `fetch_with_status`
  мог **эскалировать таймаут** (`timeout_escalation ** attempt`).
- `Retry-After` для 429: `fetch_with_status` спит `float(header)` **до** `raise TransientError`,
  чтобы следующий retry не наложился на сервер.

## 7. `CrawlerQueue`
_heap: [(-priority, seq, url, depth)] # min-heap; -priority → max-priority
_queued: set # в очереди
_processed: dict[url → {time, size}]
_failed: dict[url → error]
_seen: set # всё, что когда-либо приняли
in_progress: int # pop'нуто, но не mark*

add_url(url, priority=0, depth=0) -> bool:
если url in _seen: return False # дедупликация
push; _seen.add; _queued.add
_not_empty.set()

get_next_with_depth() -> (url, depth) | None:
loop:
если heap: pop; _in_progress += 1; return (url, depth)
если _in_progress == 0: return None # heap пуст И никто не работает
_not_empty.clear(); wait(0.5s) # могут добавить ссылки по завершении

mark_processed / mark_failed:
_in_progress -= 1; _not_empty.set()

get_next() — обёртка над get_next_with_depth (по ТЗ возвращает str)


Условие «heap пуст **И** `_in_progress == 0`» — единственно корректное
«всё закончено». Флаг `_closed` только ускоряет выход при отмене.

## 8. `SemaphoreManager` и `RateLimiter`

**SemaphoreManager** — двухуровневый:
limit(url):
domain = urlparse(url).netloc
лениво создать domain_sem[domain] = Semaphore(per_domain_limit) # под _lock
async with global_sem: # порядок захвата global → domain (нет deadlock)
async with domain_sem:
_active[domain] += 1; _active_total += 1
try: yield
finally: счётчики -= 1

**RateLimiter** — fixed-window per key:
acquire(domain):
key = domain if per_domain else "global"
под _lock:
wait_for = max(0, _next_allowed[key] - now)
_next_allowed[key] = max(now, _next_allowed[key]) + interval
if wait_for > 0: await sleep(wait_for)

`interval = 1 / requests_per_second`. Сон **вне** лока — параллельные корутины
ждут каждый свой слот, не сериализуясь.

## 9. `RobotsParser`

- Кэш `dict[domain → RobotFileParser]` + `_crawl_delays[domain → float]`.
- Per-domain `asyncio.Lock` → параллельные `fetch_robots` для одного домена
  не дублируют загрузку.
- `fetch_robots(url, rate_limiter=...)`: robots.txt тоже проходит через лимитер.
- 404/5xx/сеть → `parser.parse([])` (allow all) + `_crawl_delays[domain]=0.0`.
- **`Crawl-delay` парсится вручную** (`_parse_crawl_delay`), потому что
  `RobotFileParser` использует `int()` и теряет `0.4`.
- Нормализация UA до product-token: `MyBot/1.0` → `mybot`, сравнение с
  `User-agent: MyBot` через `token in current_agents`.
- Приоритет групп: специфичная группа > wildcard `*`.
- `current_agents` **сбрасывается** при переходе к следующей группе.

## 10. `HTMLParser`
parse_html(html, url) -> dict:
если not html → {error: "empty html"}
soup = lxml (fallback html.parser)
для каждого extract_* — try/except:
ошибка → result["error"] = "<key>: <e>", продолжаем
result["title"] = metadata["title"]

`extract_links`:
- `urljoin(base_url, href)`;
- отбрасывает `javascript:`, `mailto:`, `tel:`, `#frag`;
- оставляет только `http/https` с `netloc`;
- `urldefrag` для нормализации (`#top` → тот же URL);
- дедупликация в `set`.

## 11. `SitemapParser`
fetch_sitemap(url) -> list[str]:
_collect(url, depth=0, seen_sitemaps=set, out=[])
если depth > max_depth или len(seen) >= max_sitemaps: return
content = _download(url) # gzip-детект по магии 1f 8b
root = lxml.fromstring(recover=True)
если //sitemap/loc → рекурсия для каждого
если //url/loc → out.append
return out

Всегда плоский список; рекурсия и safeguard — внутренние.

## 12. Storage

Общий интерфейс: `save(dict)` + `close()`, оба `async`.

- **JSONStorage** — JSON Lines (`json.dumps(line)` + `\n`), буфер
  `flush_every`, `aiofiles`. Устойчив к падению на середине.
- **CSVStorage** — `csv.writer` в `StringIO`, один `write` на пачку,
  `QUOTE_MINIMAL`, заголовок один раз. Списки/словари → количество/`str`.
- **SQLiteStorage** — `executemany` batch (`batch_size`), `INSERT OR REPLACE`
  (upsert по `UNIQUE(url)`), индексы на `url`/`crawled_at`/`status_code`,
  `aiosqlite`. `links`/`metadata` — JSON-строки.

Интеграция в `AsyncCrawler`:
- `_save_page(page)` — одиночное сохранение через `RetryStrategy(OSError)`;
- `_save_page_batched` — буфер + flush по `storage_batch_limit`;
- ошибки storage **не пробрасываются** (`_storage_stats["failed"] += 1`);
- `close()` — `try: flush + storage.close() finally: session.close()`, чтобы
  сессия `aiohttp` закрылась даже при падении storage.

## 13. `CircuitBreaker`

Состояния на домен:
CLOSED → allow; failures окно < threshold
OPEN → deny (CircuitOpenError); до opened_until
HALF_OPEN → allow ровно один запрос:
success → CLOSED
failure → OPEN (новый recovery_timeout)

- `deque(maxlen=200)` — скользящее окно `window_seconds`.
- `PermanentError` **не** считается поломкой домена (404 ≠ «сайт лежит»).
- `half_open_in_flight: bool` — чтобы N воркеров не ушли «проверять» сразу.

## 14. `CrawlerStats`

Mutable-счётчик с `asyncio.Lock`:
record_page(url, status_code, success):
total_pages += 1; successful/failed += 1
status_codes[code] += 1
domains[netloc] += 1

get_stats():
elapsed = (end_time or now) - start_time
{total, success, failed, elapsed_sec, pages_per_sec,
status_codes: most_common, top_domains: most_common(10)}
## 15. Конфигурация и CLI

`CrawlerSettings` (pydantic-settings):
- читает `config.yaml` (`yaml_file=`) + env `CRAWLER_*` + nested (`CRAWLER_STORAGE__TYPE`);
- валидация типов **до** запуска;
- `load_config(path)` → `CrawlerSettings(_yaml_file=path)` или дефолт.

`cli.main(argv)`:
parse_args → Namespace
cfg = load_config(--config)
overrides = {k: v for CLI-аргументов, если v is not None} # respect_robots default=None!
cfg = cfg.model_copy(update=overrides) # CLI > YAML > defaults
AdvancedCrawler.from_settings(cfg)
await crawl(); export_to_json(--output); export_to_html_report("report.html")
return 0 | 1 (ошибка)

`--respect-robots` — `default=None`, иначе `store_true` всегда `False` и
перебивает YAML `respect_robots: true`.

## 16. Логирование

- **Консоль** — `%(asctime)s %(levelname)s %(name)s: %(message)s` в `stderr`.
- **Файл** — JSON (ts, level, logger, msg, module, line) через
  `RotatingFileHandler(maxBytes=10MB, backupCount=5)`.
- Библиотечные модули только `getLogger(__name__)`, `basicConfig`/handlers —
  в `setup_logging()` из точки входа.

## 17. Прогресс

`tqdm.asyncio`:
- `total=max_pages` (верхняя граница);
- ручной `bar.update(delta)` из `progress`-репортера по `queue.get_stats()["total_done"]`;
- `set_postfix(queued=..., failed=...)`;
- закрывается в `finally` (или по `stop_event`).

## 18. Ошибки: принцип «не падать»

- `_save_page` ловит **всё** — краулинг продолжается.
- `parse_html` ловит **всё** — страница попадает в результаты с `parse_warning`.
- `_process_one` ловит **всё**, кроме `CancelledError` — воркер не умирает.
- `close()` — `try/finally` вокруг storage, сессия закрывается всегда.
- `crawl()` — `try/finally` вокруг `gather(workers)`, `queue.close()` +
  `progress_task.cancel()`.

## 19. Метрики — что с чем сходится

| Метрика | Формула | Инвариант |
|---|---|---|
| `requests_per_sec` | `requests / elapsed` | — |
| `average_delay` | `elapsed / requests` | `requests_per_sec × average_delay ≈ 1` |
| `total_wait_sum` | Σ `wait_for` в `_wait_before_request` | может **> elapsed** (параллельные sleep) |
| `avg_wait_per_attempt` | `total_wait_sum / requests` | не равно `average_delay` при параллельности |
| `rate_per_sec` (queue) | `total_done / elapsed` | — |
| `pages_per_sec` (stats) | `total_pages / elapsed` | — |

`average_delay` = `total_delay/requests` — **баг**; правильный инвариант —
`elapsed/requests` (проверяется в `test_request_stats_consistent`).


