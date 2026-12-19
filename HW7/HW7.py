import argparse
import asyncio
import html
import json
import logging
import sys
import time
import tracemalloc
import urllib.request
import xml.etree.ElementTree as ET
from collections import Counter
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from logging.handlers import RotatingFileHandler
from pathlib import Path
from typing import Optional
from urllib.parse import urljoin, urlparse

import aiohttp
from aiohttp import web

# Позволяет запускать файл как `python HW7/HW7.py` из корня проекта.
PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from HW3.HW3 import SemaphoreManager
from HW5.HW5 import PermanentError, TransientError
from HW6.HW6 import (
    AsyncCrawler as Day6Crawler,
    CSVStorage,
    JSONStorage,
    MultiStorage,
    SQLiteStorage,
)


# ============================================================
# 1. CONFIGURATION
# ============================================================

DEFAULT_CONFIG = {
    "crawler": {
        "max_concurrent": 5,
        "max_depth": 2,
        "max_per_domain": 2,
        "requests_per_second": 1.0,
        "per_domain": True,
        "respect_robots": True,
        "min_delay": 0.5,
        "jitter": 0.2,
        "user_agent": "MyBot/1.0",
        "connect_timeout": 5,
        "read_timeout": 10,
        "total_timeout": 15,
        "circuit_breaker_enabled": True,
    },
    "crawl": {
        "start_urls": [],
        "max_pages": 100,
        "same_domain_only": True,
        "include_patterns": [],
        "exclude_patterns": [],
    },
    "sitemap": {
        "enabled": True,
        "urls": [],
        "max_sitemaps": 100,
    },
    "storage": {
        "enabled": True,
        "directory": "crawler_data",
        "formats": ["json", "csv", "sqlite"],
        "batch_size": 10,
    },
    "logging": {
        "level": "INFO",
        "file": "logs/crawler.log",
        "max_bytes": 5_000_000,
        "backup_count": 3,
    },
    "output": {
        "json": "results.json",
        "html": "report.html",
    },
}


def deep_merge(base: dict, override: dict) -> dict:
    """Рекурсивно объединяет два словаря; override имеет приоритет."""
    result = dict(base)
    for key, value in override.items():
        if isinstance(value, dict) and isinstance(result.get(key), dict):
            result[key] = deep_merge(result[key], value)
        else:
            result[key] = value
    return result


def load_config_file(filename: str) -> dict:
    """Загружает JSON или YAML конфигурацию."""
    path = Path(filename)
    if not path.exists():
        raise FileNotFoundError(f"Конфигурационный файл не найден: {path}")

    text = path.read_text(encoding="utf-8")
    suffix = path.suffix.lower()

    if suffix == ".json":
        data = json.loads(text)
    elif suffix in (".yaml", ".yml"):
        try:
            import yaml
        except ImportError as error:
            raise RuntimeError(
                "Для YAML-конфигурации установи PyYAML: pip install pyyaml"
            ) from error
        data = yaml.safe_load(text) or {}
    else:
        try:
            data = json.loads(text)
        except json.JSONDecodeError:
            try:
                import yaml
            except ImportError as error:
                raise RuntimeError(
                    "Формат файла не распознан. Используй .json или установи pyyaml для YAML."
                ) from error
            data = yaml.safe_load(text) or {}

    if not isinstance(data, dict):
        raise ValueError("Корень конфигурационного файла должен быть объектом/словарём")

    return data


def setup_logging(config: dict) -> None:
    """Настраивает логирование в консоль и ротируемый файл."""
    log_config = config.get("logging", {})
    level_name = str(log_config.get("level", "INFO")).upper()
    level = getattr(logging, level_name, logging.INFO)

    log_path = Path(log_config.get("file", "logs/crawler.log"))
    log_path.parent.mkdir(parents=True, exist_ok=True)

    root_logger = logging.getLogger()
    root_logger.setLevel(level)

    # Убираем обработчики, которые могли быть созданы basicConfig
    # в импортируемых домашних заданиях, чтобы не дублировать сообщения.
    for handler in list(root_logger.handlers):
        root_logger.removeHandler(handler)
        try:
            handler.close()
        except Exception:
            pass

    formatter = logging.Formatter(
        "%(asctime)s | %(levelname)s | %(name)s | %(message)s"
    )

    console_handler = logging.StreamHandler()
    console_handler.setLevel(level)
    console_handler.setFormatter(formatter)

    file_handler = RotatingFileHandler(
        log_path,
        maxBytes=int(log_config.get("max_bytes", 5_000_000)),
        backupCount=int(log_config.get("backup_count", 3)),
        encoding="utf-8",
    )
    file_handler.setLevel(level)
    file_handler.setFormatter(formatter)

    root_logger.addHandler(console_handler)
    root_logger.addHandler(file_handler)


# ============================================================
# 2. SITEMAP PARSER
# ============================================================

class SitemapParser:
    """Загружает обычные sitemap и рекурсивно обходит sitemap index."""

    def __init__(
        self,
        user_agent: str = "MyBot/1.0",
        timeout: float = 15,
        max_sitemaps: int = 100,
    ):
        if max_sitemaps < 1:
            raise ValueError("max_sitemaps должен быть не меньше 1")

        self.user_agent = user_agent
        self.timeout = timeout
        self.max_sitemaps = max_sitemaps
        self.session = None
        self._visited_sitemaps = set()
        self._found_urls = []
        self._found_urls_set = set()

    async def _get_session(self):
        if self.session is None or self.session.closed:
            self.session = aiohttp.ClientSession(
                headers={"User-Agent": self.user_agent},
                timeout=aiohttp.ClientTimeout(total=self.timeout),
            )
        return self.session

    async def _download_xml(self, sitemap_url: str) -> Optional[str]:
        """Загружает XML. Метод отдельно выделен для удобного тестирования."""
        session = await self._get_session()
        async with session.get(sitemap_url) as response:
            response.raise_for_status()
            return await response.text()

    @staticmethod
    def _local_name(tag: str) -> str:
        """Убирает XML namespace из имени тега."""
        return tag.rsplit("}", 1)[-1].lower()

    @staticmethod
    def _is_http_url(url: str) -> bool:
        try:
            parsed = urlparse(url)
            return parsed.scheme in ("http", "https") and bool(parsed.netloc)
        except ValueError:
            return False

    async def _fetch_recursive(self, sitemap_url: str) -> None:
        if sitemap_url in self._visited_sitemaps:
            return

        if len(self._visited_sitemaps) >= self.max_sitemaps:
            logging.warning(
                "Достигнут лимит sitemap-файлов (%s)",
                self.max_sitemaps,
            )
            return

        self._visited_sitemaps.add(sitemap_url)

        try:
            xml_text = await self._download_xml(sitemap_url)
            root = ET.fromstring(xml_text or "")
        except (aiohttp.ClientError, asyncio.TimeoutError, ET.ParseError, OSError) as error:
            logging.warning("Не удалось обработать sitemap %s: %s", sitemap_url, error)
            return
        except Exception:
            logging.exception("Неожиданная ошибка при обработке sitemap: %s", sitemap_url)
            return

        root_type = self._local_name(root.tag)
        locs = []

        for element in root.iter():
            if self._local_name(element.tag) == "loc" and element.text:
                location = urljoin(sitemap_url, element.text.strip())
                if self._is_http_url(location):
                    locs.append(location)

        if root_type == "sitemapindex":
            logging.info("Обнаружен sitemap index: %s", sitemap_url)
            for nested_sitemap in locs:
                await self._fetch_recursive(nested_sitemap)
        elif root_type == "urlset":
            for page_url in locs:
                if page_url not in self._found_urls_set:
                    self._found_urls_set.add(page_url)
                    self._found_urls.append(page_url)
            logging.info(
                "Из sitemap загружено URL: %s | %s",
                len(locs),
                sitemap_url,
            )
        else:
            logging.warning(
                "Неизвестный тип XML в sitemap %s: %s",
                sitemap_url,
                root_type,
            )

    async def fetch_sitemap(self, sitemap_url: str) -> list:
        """Загружает sitemap и возвращает URL из urlset и вложенных sitemap."""
        if not self._is_http_url(sitemap_url):
            logging.warning("Некорректный адрес sitemap: %s", sitemap_url)
            return []

        # Каждый самостоятельный вызов начинает обход с чистого состояния.
        self._visited_sitemaps = set()
        self._found_urls = []
        self._found_urls_set = set()

        await self._fetch_recursive(sitemap_url)
        return list(self._found_urls)

    async def close(self):
        if self.session is not None and not self.session.closed:
            await self.session.close()


# ============================================================
# 3. CRAWLER STATISTICS
# ============================================================

class CrawlerStats:
    """Собирает статистику завершённых страниц и HTTP-статусов."""

    def __init__(self):
        self.reset()

    def reset(self):
        self.total_pages = 0
        self.successful = 0
        self.failed = 0
        self.status_codes = Counter()
        self.domain_counts = Counter()
        self.started_at = None
        self.finished_at = None

    def start(self):
        self.started_at = time.perf_counter()
        self.finished_at = None

    def finish(self):
        if self.started_at is not None and self.finished_at is None:
            self.finished_at = time.perf_counter()

    def record_page(self, url: str, success: bool, status_code=None):
        self.total_pages += 1
        if success:
            self.successful += 1
        else:
            self.failed += 1

        domain = urlparse(url).hostname or "unknown"
        self.domain_counts[domain.lower()] += 1

        status_key = str(status_code) if status_code is not None else "unknown"
        self.status_codes[status_key] += 1

    def get_stats(self) -> dict:
        now = self.finished_at or time.perf_counter()
        elapsed = (
            max(0.0, now - self.started_at)
            if self.started_at is not None
            else 0.0
        )
        speed = self.total_pages / elapsed if elapsed > 0 else 0.0

        return {
            "total_pages": self.total_pages,
            "successful": self.successful,
            "failed": self.failed,
            "average_speed_pages_per_second": round(speed, 3),
            "status_codes": dict(self.status_codes),
            "top_domains": [
                {"domain": domain, "pages": count}
                for domain, count in self.domain_counts.most_common(10)
            ],
            "runtime_seconds": round(elapsed, 3),
        }


# ============================================================
# 4. ADVANCED CRAWLER — INTEGRATION HW1-HW6 + HW7
# ============================================================

class ReentrantSemaphoreManager(SemaphoreManager):
    """Семафор, который безопасно допускает повторный вход из одной task."""

    def __init__(self, max_concurrent: int, max_per_domain: int):
        super().__init__(max_concurrent, max_per_domain)
        self._owners = set()

    @asynccontextmanager
    async def limit(self, url: str):
        task = asyncio.current_task()

        # В HW3 worker уже захватывает семафор до вызова fetch_url.
        # Повторный вход из того же worker не должен захватывать его второй раз.
        if task in self._owners:
            yield
            return

        async with super().limit(url):
            self._owners.add(task)
            try:
                yield
            finally:
                self._owners.discard(task)


class AdvancedCrawler(Day6Crawler):
    """Финальный краулер, расширяющий накопленный функционал HW1-HW6."""

    def __init__(self, config: Optional[dict] = None, **overrides):
        merged_config = deep_merge(DEFAULT_CONFIG, config or {})

        # Прямые аргументы конструктора имеют приоритет над config.
        crawler_config = dict(merged_config.get("crawler", {}))
        crawler_config.update(overrides)

        setup_logging(merged_config)
        self.config = merged_config

        storage = self._build_storage(merged_config.get("storage", {}))

        super().__init__(storage=storage, **crawler_config)

        # Заменяем менеджер на re-entrant вариант. Это позволяет ограничивать
        # и прямые вызовы fetch_url(), и вызовы из worker HW3 без deadlock.
        self.semaphore_manager = ReentrantSemaphoreManager(
            max_concurrent=self.max_concurrent,
            max_per_domain=int(crawler_config.get("max_per_domain", 3)),
        )

        self.stats = CrawlerStats()
        self.sitemap_parser = SitemapParser(
            user_agent=crawler_config.get("user_agent", "MyBot/1.0"),
            timeout=crawler_config.get("total_timeout", 15),
            max_sitemaps=merged_config.get("sitemap", {}).get("max_sitemaps", 100),
        )

        self._status_by_url = {}
        self._current_max_pages = int(merged_config.get("crawl", {}).get("max_pages", 100))
        self._crawl_finished = False

    @staticmethod
    def _build_storage(storage_config: dict):
        """Создаёт хранилища HW6 по настройкам конфигурации."""
        if not storage_config.get("enabled", True):
            return None

        formats = storage_config.get("formats", ["json"])
        if isinstance(formats, str):
            formats = [formats]

        directory = Path(storage_config.get("directory", "crawler_data"))
        directory.mkdir(parents=True, exist_ok=True)
        batch_size = int(storage_config.get("batch_size", 10))

        storages = []
        for storage_format in formats:
            name = str(storage_format).lower()
            if name == "json":
                storages.append(JSONStorage(directory / "pages.json"))
            elif name == "csv":
                storages.append(CSVStorage(directory / "pages.csv"))
            elif name in ("sqlite", "db"):
                storages.append(
                    SQLiteStorage(directory / "pages.db", batch_size=batch_size)
                )
            else:
                logging.warning("Неизвестный формат хранилища пропущен: %s", name)

        if not storages:
            return None
        if len(storages) == 1:
            return storages[0]
        return MultiStorage(storages)

    @classmethod
    def from_config(cls, filename: str):
        """Создаёт AdvancedCrawler из JSON- или YAML-файла."""
        config = deep_merge(DEFAULT_CONFIG, load_config_file(filename))
        return cls(config=config)

    def _print_progress(self):
        """Показывает процент, скорость, ETA, очередь и активные запросы."""
        if self.start_time is None:
            return

        elapsed = max(0.0, time.perf_counter() - self.start_time)
        processed = len(self.processed_urls)
        failed = len(self.failed_urls)
        completed = processed + failed
        target = max(1, self._current_max_pages)
        percentage = min(100.0, completed / target * 100)
        speed = completed / elapsed if elapsed > 0 else 0.0
        remaining = max(0, target - completed)
        eta = remaining / speed if speed > 0 else None

        queue_stats = self.queue.get_stats()
        active = self.semaphore_manager.get_stats().get("active_tasks", 0)
        bar_width = 20
        filled = int(bar_width * percentage / 100)
        bar = "#" * filled + "-" * (bar_width - filled)
        eta_text = f"{eta:.0f}с" if eta is not None else "—"

        print(
            f"\r[{bar}] {percentage:5.1f}% | "
            f"Готово: {completed}/{self._current_max_pages} | "
            f"Ошибок: {failed} | "
            f"Скорость: {speed:.2f} стр./с | "
            f"ETA: {eta_text} | "
            f"Очередь: {queue_stats['queued']} | "
            f"Активно: {active}",
            end="",
            flush=True,
        )

    @staticmethod
    def _default_sitemap_urls(start_urls: list) -> list:
        """Формирует стандартный адрес /sitemap.xml для каждого домена."""
        sitemap_urls = []
        seen = set()
        for url in start_urls:
            parsed = urlparse(url)
            if parsed.scheme not in ("http", "https") or not parsed.netloc:
                continue
            sitemap_url = f"{parsed.scheme}://{parsed.netloc}/sitemap.xml"
            if sitemap_url not in seen:
                seen.add(sitemap_url)
                sitemap_urls.append(sitemap_url)
        return sitemap_urls

    async def fetch_url(self, url: str):
        """Загружает URL с семафором, в том числе при прямом вызове API."""
        async with self.semaphore_manager.limit(url):
            return await super().fetch_url(url)

    async def _fetch_once(self, url: str, attempt: int = 1):
        """Одна HTTP-попытка; повторами и Circuit Breaker управляет HW5."""
        parsed_url = urlparse(url)
        domain = parsed_url.hostname or "unknown"

        timeout_multiplier = 2 ** (attempt - 1)
        timeout = aiohttp.ClientTimeout(
            total=self.total_timeout * timeout_multiplier,
            connect=self.connect_timeout * timeout_multiplier,
            sock_read=self.read_timeout * timeout_multiplier,
        )

        crawl_delay = 0.0
        if self.respect_robots:
            crawl_delay = self.robots_parser.get_crawl_delay(
                user_agent=self.user_agent,
                domain=parsed_url.netloc.lower(),
            )

        required_delay = max(self.min_delay, crawl_delay) + self.jitter
        await self.rate_limiter.acquire(
            domain=domain,
            min_interval=required_delay,
        )

        session = await self._get_session()

        # Не берём здесь SemaphoreManager повторно:
        # worker из HW3 уже держит его на протяжении fetch_url().
        # Повторное получение того же семафора могло бы вызвать deadlock.
        async with session.get(url, timeout=timeout) as response:
            self._status_by_url[url] = response.status

            if response.status == 200:
                page_html = await response.text()
                self.successful_requests += 1
                logging.info("Страница загружена: %s", url)
                return page_html

            if response.status in (429, 503, 500) or response.status >= 500:
                raise TransientError(
                    f"HTTP {response.status}: временная ошибка сервера",
                    status=response.status,
                    retry_after=response.headers.get("Retry-After"),
                    url=url,
                )

            if response.status in (401, 403, 404) or response.status >= 400:
                raise PermanentError(
                    f"HTTP {response.status}: постоянная ошибка",
                    status=response.status,
                    url=url,
                )

            raise TransientError(
                f"Неожиданный HTTP статус: {response.status}",
                status=response.status,
                url=url,
            )

    async def crawl(
        self,
        start_urls: Optional[list] = None,
        max_pages: Optional[int] = None,
        same_domain_only: Optional[bool] = None,
        include_patterns: Optional[list] = None,
        exclude_patterns: Optional[list] = None,
        use_sitemap: Optional[bool] = None,
        sitemap_urls: Optional[list] = None,
    ) -> dict:
        """Запускает обход, при необходимости предварительно загружая sitemap."""
        crawl_config = self.config.get("crawl", {})
        sitemap_config = self.config.get("sitemap", {})

        urls = list(
            start_urls if start_urls is not None else crawl_config.get("start_urls", [])
        )
        if not urls:
            raise ValueError(
                "Не заданы стартовые URL. Укажи их в config.json или через --urls."
            )

        page_limit = int(
            max_pages if max_pages is not None else crawl_config.get("max_pages", 100)
        )
        if page_limit < 1:
            raise ValueError("max_pages должен быть не меньше 1")

        same_domain = (
            same_domain_only
            if same_domain_only is not None
            else bool(crawl_config.get("same_domain_only", True))
        )
        includes = (
            include_patterns
            if include_patterns is not None
            else crawl_config.get("include_patterns", [])
        )
        excludes = (
            exclude_patterns
            if exclude_patterns is not None
            else crawl_config.get("exclude_patterns", [])
        )
        sitemap_enabled = (
            bool(use_sitemap)
            if use_sitemap is not None
            else bool(sitemap_config.get("enabled", True))
        )

        self.stats.reset()
        self.stats.start()
        self._status_by_url = {}
        self._current_max_pages = page_limit

        combined_urls = list(dict.fromkeys(urls))

        if sitemap_enabled:
            sitemap_sources = (
                list(sitemap_urls)
                if sitemap_urls is not None
                else list(sitemap_config.get("urls", []))
            )
            if not sitemap_sources:
                sitemap_sources = self._default_sitemap_urls(urls)

            sitemap_page_urls = []
            for sitemap_url in sitemap_sources:
                sitemap_page_urls.extend(
                    await self.sitemap_parser.fetch_sitemap(sitemap_url)
                )

            # Sitemap иногда содержит внешние URL. При same_domain_only=True
            # не превращаем их домены в новые стартовые домены краулера.
            allowed_base_domains = {
                urlparse(seed).hostname.lower()
                for seed in urls
                if urlparse(seed).hostname
            }

            for page_url in sitemap_page_urls:
                page_domain = urlparse(page_url).hostname
                if same_domain and (
                    not page_domain
                    or page_domain.lower() not in allowed_base_domains
                ):
                    continue
                if page_url not in combined_urls:
                    combined_urls.append(page_url)

            logging.info(
                "Стартовых URL: %s | URL из sitemap: %s",
                len(urls),
                len(sitemap_page_urls),
            )

        try:
            results = await super().crawl(
                start_urls=combined_urls,
                max_pages=page_limit,
                same_domain_only=same_domain,
                include_patterns=includes,
                exclude_patterns=excludes,
            )
            return results
        finally:
            # Статистика учитывает каждую конечную страницу один раз.
            all_completed_urls = set(self.processed_urls) | set(self.failed_urls)
            for page_url in all_completed_urls:
                self.stats.record_page(
                    url=page_url,
                    success=page_url in self.processed_urls,
                    status_code=self._status_by_url.get(page_url),
                )
                if page_url in self.processed_urls:
                    self.processed_urls[page_url]["status_code"] = (
                        self._status_by_url.get(page_url, 200)
                    )

            self.stats.finish()

    def get_stats(self) -> dict:
        """Возвращает сводную статистику HW7 и доступные метрики HW5/HW6."""
        result = self.stats.get_stats()
        result["successful_requests"] = getattr(self, "successful_requests", 0)
        result["failed_requests"] = getattr(self, "failed_requests", 0)
        result["blocked_urls"] = len(getattr(self, "blocked_urls", []))
        result["retry_statistics"] = self.get_error_stats()
        result["storage_statistics"] = self.get_storage_stats()
        result["queue_statistics"] = self.queue.get_stats()
        result["semaphore_statistics"] = self.semaphore_manager.get_stats()
        return result

    @staticmethod
    def _json_default(value):
        if isinstance(value, (datetime,)):
            return value.isoformat()
        if isinstance(value, set):
            return list(value)
        return str(value)

    def export_to_json(self, filename: str):
        """Экспортирует статистику, результаты страниц и ошибки в JSON."""
        path = Path(filename)
        path.parent.mkdir(parents=True, exist_ok=True)

        report = {
            "created_at": datetime.now(timezone.utc).isoformat(),
            "statistics": self.get_stats(),
            "pages": list(self.processed_urls.values()),
            "failed_urls": self.failed_urls,
            "visited_urls": sorted(self.visited_urls),
            "blocked_urls": list(getattr(self, "blocked_urls", [])),
        }

        path.write_text(
            json.dumps(
                report,
                ensure_ascii=False,
                indent=2,
                default=self._json_default,
            ),
            encoding="utf-8",
        )
        logging.info("JSON-отчёт сохранён: %s", path)

    def export_to_html_report(self, filename: str):
        """Создаёт HTML-отчёт с KPI, таблицами и CSS-графиками."""
        path = Path(filename)
        path.parent.mkdir(parents=True, exist_ok=True)
        stats = self.get_stats()

        status_counts = stats.get("status_codes", {})
        domain_rows = stats.get("top_domains", [])
        max_status = max(status_counts.values(), default=1)
        max_domain = max((item["pages"] for item in domain_rows), default=1)

        status_html = "".join(
            "<tr><td>{}</td><td>{}</td><td><div class='bar'><span style='width:{}%'></span></div></td></tr>".format(
                html.escape(str(code)),
                count,
                round(count / max_status * 100),
            )
            for code, count in sorted(status_counts.items())
        ) or "<tr><td colspan='3'>Нет данных</td></tr>"

        domain_html = "".join(
            "<tr><td>{}</td><td>{}</td><td><div class='bar'><span style='width:{}%'></span></div></td></tr>".format(
                html.escape(str(item["domain"])),
                item["pages"],
                round(item["pages"] / max_domain * 100),
            )
            for item in domain_rows
        ) or "<tr><td colspan='3'>Нет данных</td></tr>"

        page_rows = []
        for page in list(self.processed_urls.values())[:200]:
            page_rows.append(
                "<tr><td>{}</td><td>{}</td><td>{}</td></tr>".format(
                    html.escape(str(page.get("status_code", ""))),
                    html.escape(str(page.get("title", ""))[:160]),
                    html.escape(str(page.get("url", ""))),
                )
            )
        pages_html = "".join(page_rows) or "<tr><td colspan='3'>Нет успешно обработанных страниц</td></tr>"

        html_document = f"""<!DOCTYPE html>
<html lang="ru">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>Отчёт AdvancedCrawler</title>
<style>
body {{ font-family: Arial, sans-serif; margin: 32px; color: #20242a; background: #f5f7fa; }}
h1, h2 {{ color: #172033; }}
.grid {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(170px, 1fr)); gap: 14px; margin: 20px 0 30px; }}
.card {{ background: white; border: 1px solid #e1e6ed; border-radius: 10px; padding: 18px; }}
.value {{ font-size: 28px; font-weight: bold; margin-top: 8px; }}
section {{ background: white; border: 1px solid #e1e6ed; border-radius: 10px; padding: 18px; margin: 18px 0; overflow-x: auto; }}
table {{ width: 100%; border-collapse: collapse; }}
th, td {{ text-align: left; padding: 10px; border-bottom: 1px solid #e8ebf0; overflow-wrap: anywhere; }}
th {{ background: #f7f8fa; }}
.bar {{ width: 100%; height: 12px; background: #edf0f4; border-radius: 8px; overflow: hidden; }}
.bar span {{ display: block; height: 100%; background: #4779c7; border-radius: 8px; }}
.small {{ color: #687386; font-size: 13px; }}
</style>
</head>
<body>
<h1>Отчёт AdvancedCrawler</h1>
<p class="small">Создано: {html.escape(datetime.now().strftime('%Y-%m-%d %H:%M:%S'))}</p>
<div class="grid">
  <div class="card">Обработано страниц<div class="value">{stats['total_pages']}</div></div>
  <div class="card">Успешно<div class="value">{stats['successful']}</div></div>
  <div class="card">Ошибок<div class="value">{stats['failed']}</div></div>
  <div class="card">Скорость, стр./сек.<div class="value">{stats['average_speed_pages_per_second']}</div></div>
  <div class="card">Время, сек.<div class="value">{stats['runtime_seconds']}</div></div>
</div>
<section>
<h2>Распределение HTTP-статусов</h2>
<table><thead><tr><th>Статус</th><th>Страниц</th><th>График</th></tr></thead><tbody>{status_html}</tbody></table>
</section>
<section>
<h2>Топ доменов</h2>
<table><thead><tr><th>Домен</th><th>Страниц</th><th>График</th></tr></thead><tbody>{domain_html}</tbody></table>
</section>
<section>
<h2>Успешно обработанные страницы (первые 200)</h2>
<table><thead><tr><th>HTTP</th><th>Заголовок</th><th>URL</th></tr></thead><tbody>{pages_html}</tbody></table>
</section>
</body>
</html>"""

        path.write_text(html_document, encoding="utf-8")
        logging.info("HTML-отчёт сохранён: %s", path)

    async def close(self):
        """Закрывает sitemap-сессию и все ресурсы HW1-HW6."""
        try:
            await self.sitemap_parser.close()
        finally:
            await super().close()


# ============================================================
# 5. TESTS FOR SITEMAP AND STATISTICS
# ============================================================

async def test_sitemap_parser():
    """Проверяет обычный sitemap и рекурсивный sitemap index без сети."""
    print("\n=== Тест SitemapParser ===")

    class FakeSitemapParser(SitemapParser):
        def __init__(self, documents):
            super().__init__(max_sitemaps=10)
            self.documents = documents

        async def _download_xml(self, sitemap_url):
            return self.documents.get(sitemap_url, "")

    documents = {
        "https://example.com/sitemap.xml": """
        <sitemapindex xmlns='http://www.sitemaps.org/schemas/sitemap/0.9'>
          <sitemap><loc>https://example.com/pages-a.xml</loc></sitemap>
          <sitemap><loc>https://example.com/pages-b.xml</loc></sitemap>
        </sitemapindex>
        """,
        "https://example.com/pages-a.xml": """
        <urlset xmlns='http://www.sitemaps.org/schemas/sitemap/0.9'>
          <url><loc>https://example.com/a</loc></url>
          <url><loc>https://example.com/b</loc></url>
        </urlset>
        """,
        "https://example.com/pages-b.xml": """
        <urlset xmlns='http://www.sitemaps.org/schemas/sitemap/0.9'>
          <url><loc>https://example.com/c</loc></url>
          <url><loc>https://example.com/a</loc></url>
        </urlset>
        """,
    }

    parser = FakeSitemapParser(documents)
    urls = await parser.fetch_sitemap("https://example.com/sitemap.xml")

    assert urls == [
        "https://example.com/a",
        "https://example.com/b",
        "https://example.com/c",
    ]
    print("URL из sitemap index:", urls)
    print("Тест SitemapParser пройден!")


async def test_crawler_stats():
    print("\n=== Тест CrawlerStats ===")
    stats = CrawlerStats()
    stats.start()
    stats.record_page("https://example.com/1", True, 200)
    stats.record_page("https://example.com/2", False, 404)
    stats.record_page("https://python.org/", True, 200)
    stats.finish()

    result = stats.get_stats()
    assert result["total_pages"] == 3
    assert result["successful"] == 2
    assert result["failed"] == 1
    assert result["status_codes"] == {"200": 2, "404": 1}
    print(result)
    print("Тест CrawlerStats пройден!")


# ============================================================
# 6. PERFORMANCE BENCHMARK: 100 / 500 / 1000 LOCAL PAGES
# ============================================================

async def run_performance_benchmarks(sizes=(100, 500, 1000)):
    """Сравнивает async crawler и последовательный urllib на локальном сервере."""
    print("\n========== PERFORMANCE BENCHMARK ==========")

    state = {"size": 100}

    async def page_handler(request):
        page_id = int(request.match_info["page_id"])
        links = ""
        if page_id == 0:
            links = "".join(
                f'<a href="/{index}">page {index}</a>'
                for index in range(1, state["size"])
            )
        body = f"<html><head><title>Page {page_id}</title></head><body>{links}</body></html>"
        return web.Response(text=body, content_type="text/html")

    app = web.Application()
    app.router.add_get("/{page_id}", page_handler)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    base_url = f"http://127.0.0.1:{port}"

    try:
        for size in sizes:
            state["size"] = size
            print(f"\n--- Масштаб: {size} страниц ---")

            crawler = AdvancedCrawler(
                config={
                    "crawler": {
                        "max_concurrent": 40,
                        "max_depth": 1,
                        "max_per_domain": 40,
                        "requests_per_second": 1_000_000,
                        "per_domain": True,
                        "respect_robots": False,
                        "min_delay": 0,
                        "jitter": 0,
                        "user_agent": "HW7-Benchmark/1.0",
                        "connect_timeout": 3,
                        "read_timeout": 3,
                        "total_timeout": 5,
                        "circuit_breaker_enabled": False,
                    },
                    "crawl": {"max_pages": size},
                    "sitemap": {"enabled": False},
                    "storage": {"enabled": False},
                    "logging": {
                        "level": "WARNING",
                        "file": "benchmark_logs/crawler.log",
                    },
                }
            )

            tracemalloc.start()
            async_start = time.perf_counter()
            try:
                result = await crawler.crawl(
                    start_urls=[f"{base_url}/0"],
                    max_pages=size,
                    same_domain_only=True,
                    use_sitemap=False,
                )
                async_elapsed = time.perf_counter() - async_start
                _, peak_memory = tracemalloc.get_traced_memory()
            finally:
                tracemalloc.stop()
                await crawler.close()

            urls = [f"{base_url}/{index}" for index in range(size)]

            def run_sync_requests():
                for url in urls:
                    request = urllib.request.Request(
                        url,
                        headers={"User-Agent": "HW7-Benchmark/1.0"},
                    )
                    with urllib.request.urlopen(request, timeout=5) as response:
                        response.read()

            sync_start = time.perf_counter()
            await asyncio.to_thread(run_sync_requests)
            sync_elapsed = time.perf_counter() - sync_start

            async_count = len(result)
            speedup = sync_elapsed / async_elapsed if async_elapsed > 0 else 0

            print(f"Асинхронно: {async_count} страниц за {async_elapsed:.2f} сек.")
            print(f"Синхронно:   {size} страниц за {sync_elapsed:.2f} сек.")
            print(f"Ускорение:   {speedup:.2f}x")
            print(f"Пиковая память async (tracemalloc): {peak_memory / (1024 * 1024):.2f} MB")
            if async_count != size:
                print(f"ВНИМАНИЕ: ожидалось {size}, обработано {async_count}")

    finally:
        await runner.cleanup()


# ============================================================
# 7. CLI
# ============================================================

def build_arg_parser():
    parser = argparse.ArgumentParser(
        description="Advanced asynchronous web crawler (HW7)"
    )
    parser.add_argument(
        "--urls",
        nargs="+",
        help="Один или несколько стартовых URL",
    )
    parser.add_argument("--max-pages", type=int, help="Максимальное количество страниц")
    parser.add_argument("--max-depth", type=int, help="Максимальная глубина обхода")
    parser.add_argument("--output", help="JSON-файл с результатами и статистикой")
    parser.add_argument("--config", help="Путь к JSON/YAML конфигурации")
    parser.add_argument("--rate-limit", type=float, help="Запросов в секунду")
    parser.add_argument(
        "--respect-robots",
        dest="respect_robots",
        action="store_true",
        help="Соблюдать robots.txt",
    )
    parser.add_argument(
        "--no-respect-robots",
        dest="respect_robots",
        action="store_false",
        help="Не проверять robots.txt",
    )
    parser.set_defaults(respect_robots=None)
    parser.add_argument(
        "--no-sitemap",
        action="store_true",
        help="Не использовать sitemap.xml",
    )
    parser.add_argument(
        "--benchmark",
        action="store_true",
        help="Запустить тест скорости и памяти на локальном сервере (100/500/1000 страниц)",
    )
    parser.add_argument(
        "--test",
        action="store_true",
        help="Запустить тесты SitemapParser и CrawlerStats",
    )
    return parser


async def run_cli(args):
    if args.test:
        await test_sitemap_parser()
        await test_crawler_stats()
        return

    config = load_config_file(args.config) if args.config else {}
    config = deep_merge(DEFAULT_CONFIG, config)

    if args.urls is not None:
        config.setdefault("crawl", {})["start_urls"] = args.urls
    if args.max_pages is not None:
        config.setdefault("crawl", {})["max_pages"] = args.max_pages
    if args.max_depth is not None:
        config.setdefault("crawler", {})["max_depth"] = args.max_depth
    if args.rate_limit is not None:
        config.setdefault("crawler", {})["requests_per_second"] = args.rate_limit
    if args.respect_robots is not None:
        config.setdefault("crawler", {})["respect_robots"] = args.respect_robots
    if args.no_sitemap:
        config.setdefault("sitemap", {})["enabled"] = False
    if args.output:
        config.setdefault("output", {})["json"] = args.output

    crawler = AdvancedCrawler(config=config)
    try:
        await crawler.crawl()
        stats = crawler.get_stats()

        print("\n\n========== ИТОГОВАЯ СТАТИСТИКА ==========")
        print(f"Обработано: {stats['total_pages']} страниц")
        print(f"Успешно: {stats['successful']}")
        print(f"Ошибок: {stats['failed']}")
        print(f"Средняя скорость: {stats['average_speed_pages_per_second']} стр./сек.")
        print(f"Время работы: {stats['runtime_seconds']} сек.")
        print("HTTP-статусы:", stats["status_codes"])
        print("Топ доменов:", stats["top_domains"])

        output_config = config.get("output", {})
        json_filename = output_config.get("json")
        html_filename = output_config.get("html")
        if json_filename:
            crawler.export_to_json(json_filename)
        if html_filename:
            crawler.export_to_html_report(html_filename)
    finally:
        await crawler.close()


def main():
    args = build_arg_parser().parse_args()
    if args.benchmark:
        asyncio.run(run_performance_benchmarks())
    else:
        asyncio.run(run_cli(args))


if __name__ == "__main__":
    main()
