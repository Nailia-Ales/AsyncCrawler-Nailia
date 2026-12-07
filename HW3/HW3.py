
import asyncio
import heapq
import json
import logging
import re
import time

from contextlib import asynccontextmanager
from typing import Optional
from urllib.parse import urlparse, urldefrag

from HW2.HW2 import ParsingCrawler as HW2ParsingCrawler


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)


# ============================================================
# 1. CrawlerQueue — очередь URL с приоритетами
# ============================================================

class CrawlerQueue:
    """Управляет очередью URL с учётом приоритетов."""

    def __init__(self):
        self._queue = []
        self._counter = 0
        self._event = asyncio.Event()

        self._known_urls = set()
        self._active_urls = set()

        self.processed_urls = set()
        self.failed_urls = {}

    def add_url(self, url: str, priority: int = 0) -> bool:
        """Добавляет URL в очередь."""

        if not isinstance(url, str) or not url.strip():
            return False

        url = url.strip()

        if url in self._known_urls:
            return False

        self._known_urls.add(url)

        # Чем выше priority, тем раньше URL попадёт на обработку.
        heapq.heappush(
            self._queue,
            (-priority, self._counter, url)
        )

        self._counter += 1
        self._event.set()

        logging.info(
            "URL добавлен в очередь: %s. Приоритет: %s",
            url,
            priority
        )

        return True

    async def get_next(self) -> Optional[str]:
        """Возвращает следующий URL из очереди."""

        while True:
            if self._queue:
                _, _, url = heapq.heappop(self._queue)
                self._active_urls.add(url)
                return url

            # Если очередь пуста и активных задач нет,
            # значит, обход полностью завершён.
            if not self._active_urls:
                return None

            # Если другие workers ещё работают,
            # ожидаем появления новых URL или завершения задач.
            self._event.clear()
            await self._event.wait()

    def mark_processed(self, url: str) -> None:
        """Отмечает URL как успешно обработанный."""

        self._active_urls.discard(url)
        self.processed_urls.add(url)
        self._event.set()

    def mark_failed(self, url: str, error: str) -> None:
        """Отмечает URL как неудачно обработанный."""

        self._active_urls.discard(url)
        self.failed_urls[url] = error
        self._event.set()

    def get_stats(self) -> dict:
        """Возвращает статистику очереди."""

        return {
            "queued": len(self._queue),
            "in_progress": len(self._active_urls),
            "processed": len(self.processed_urls),
            "failed": len(self.failed_urls),
            "total": (
                len(self._queue)
                + len(self._active_urls)
                + len(self.processed_urls)
                + len(self.failed_urls)
            )
        }


# ============================================================
# 2. SemaphoreManager — управление конкурентностью
# ============================================================

class SemaphoreManager:
    """Управляет глобальной и доменной конкурентностью."""

    def __init__(
        self,
        max_concurrent: int = 10,
        max_per_domain: int = 3
    ):
        if max_concurrent < 1:
            raise ValueError(
                "max_concurrent должен быть не меньше 1"
            )

        if max_per_domain < 1:
            raise ValueError(
                "max_per_domain должен быть не меньше 1"
            )

        self.global_semaphore = asyncio.Semaphore(
            max_concurrent
        )

        self.max_per_domain = max_per_domain
        self.domain_semaphores = {}

        self.active_tasks = 0
        self.active_by_domain = {}

    def _get_domain_semaphore(self, domain: str):
        """Возвращает семафор для указанного домена."""

        if domain not in self.domain_semaphores:
            self.domain_semaphores[domain] = asyncio.Semaphore(
                self.max_per_domain
            )

        return self.domain_semaphores[domain]

    @asynccontextmanager
    async def limit(self, url: str):
        """Ограничивает количество одновременных запросов."""

        domain = urlparse(url).hostname or "unknown"
        domain_semaphore = self._get_domain_semaphore(domain)

        async with self.global_semaphore:
            async with domain_semaphore:

                self.active_tasks += 1

                self.active_by_domain[domain] = (
                    self.active_by_domain.get(domain, 0) + 1
                )

                logging.info(
                    "Активных задач: %s. Домен: %s. "
                    "Запросов к домену: %s",
                    self.active_tasks,
                    domain,
                    self.active_by_domain[domain]
                )

                try:
                    yield

                finally:
                    self.active_tasks -= 1
                    self.active_by_domain[domain] -= 1

                    logging.info(
                        "Задача завершена: %s. "
                        "Активных задач: %s",
                        domain,
                        self.active_tasks
                    )

    def get_stats(self) -> dict:
        """Возвращает статистику конкурентности."""

        return {
            "active_tasks": self.active_tasks,
            "active_by_domain": dict(self.active_by_domain)
        }


# ============================================================
# 3. AsyncCrawler — единый накопительный класс ДЗ1–ДЗ3
# ============================================================

class AsyncCrawler(HW2ParsingCrawler):
    """
    Полноценный краулер, объединяющий функциональность
    первого, второго и третьего домашних заданий.

    ДЗ1:
        fetch_url()
        fetch_urls()
        close()

    ДЗ2:
        fetch_and_parse()
        HTMLParser

    ДЗ3:
        crawl()
        очередь URL
        контроль конкурентности
        глубина обхода
        фильтрация URL
        статистика
    """

    def __init__(
        self,
        max_concurrent: int = 10,
        max_depth: int = 2,
        max_per_domain: int = 3
    ):
        # Получаем функциональность ДЗ1 и ДЗ2.
        super().__init__(max_concurrent)

        if max_depth < 0:
            raise ValueError(
                "max_depth не может быть отрицательным"
            )

        self.max_depth = max_depth

        self.queue = CrawlerQueue()

        self.semaphore_manager = SemaphoreManager(
            max_concurrent=max_concurrent,
            max_per_domain=max_per_domain
        )

        self.visited_urls = set()
        self.failed_urls = {}
        self.processed_urls = {}

        self.url_depths = {}
        self.scheduled_count = 0

        self.start_time = None

    def _normalize_url(self, url: str) -> str:
        """Удаляет fragment из URL для исключения дубликатов."""

        url = url.strip()

        normalized_url, _ = urldefrag(url)

        return normalized_url

    def _matches_patterns(
        self,
        url: str,
        include_patterns: Optional[list[str]],
        exclude_patterns: Optional[list[str]]
    ) -> bool:
        """Проверяет URL по включающим и исключающим паттернам."""

        # Сначала проверяем исключающие паттерны.
        if exclude_patterns:
            for pattern in exclude_patterns:
                try:
                    if re.search(pattern, url):
                        return False
                except re.error:
                    logging.warning(
                        "Некорректный exclude_pattern: %s",
                        pattern
                    )

        # Если заданы включающие паттерны,
        # URL должен соответствовать хотя бы одному.
        if include_patterns:
            matched = False

            for pattern in include_patterns:
                try:
                    if re.search(pattern, url):
                        matched = True
                        break
                except re.error:
                    logging.warning(
                        "Некорректный include_pattern: %s",
                        pattern
                    )

            if not matched:
                return False

        return True

    def _is_same_domain(
        self,
        url: str,
        base_domain: str
    ) -> bool:
        """Проверяет принадлежность URL к домену."""

        url_domain = urlparse(url).hostname

        if not url_domain or not base_domain:
            return False

        return url_domain.lower() == base_domain.lower()

    def _add_url(
        self,
        url: str,
        depth: int,
        priority: int = 0,
        max_pages: int = 100,
        base_domain: Optional[str] = None,
        same_domain_only: bool = False,
        include_patterns: Optional[list[str]] = None,
        exclude_patterns: Optional[list[str]] = None
    ) -> bool:
        """Проверяет URL и добавляет его в очередь."""

        if not isinstance(url, str) or not url.strip():
            return False

        # Нормализуем URL перед проверками.
        url = self._normalize_url(url)

        # Проверяем максимальную глубину.
        if depth > self.max_depth:
            return False

        # Не добавляем уже посещённые URL.
        if url in self.visited_urls:
            return False

        # Проверяем корректность URL.
        if not self.parser.is_valid_url(url):
            return False

        # Проверяем домен, если задано ограничение.
        if same_domain_only and base_domain:
            if not self._is_same_domain(url, base_domain):
                return False

        # Проверяем паттерны.
        if not self._matches_patterns(
            url,
            include_patterns,
            exclude_patterns
        ):
            return False

        # Ограничиваем количество страниц.
        if self.scheduled_count >= max_pages:
            return False

        added = self.queue.add_url(url, priority)

        if added:
            self.url_depths[url] = depth
            self.scheduled_count += 1

        return added

    def _print_progress(self) -> None:
        """Выводит текущий прогресс обхода."""

        elapsed = time.perf_counter() - self.start_time

        processed_count = len(self.processed_urls)
        failed_count = len(self.failed_urls)
        queued_count = self.queue.get_stats()["queued"]

        speed = (
            processed_count / elapsed
            if elapsed > 0
            else 0
        )

        print(
            f"\rОбработано: {processed_count} | "
            f"В очереди: {queued_count} | "
            f"Ошибок: {failed_count} | "
            f"Скорость: {speed:.2f} стр./сек.",
            end="",
            flush=True
        )

    async def crawl(
        self,
        start_urls: list[str],
        max_pages: int = 100,
        same_domain_only: bool = True,
        include_patterns: Optional[list[str]] = None,
        exclude_patterns: Optional[list[str]] = None
    ) -> dict:
        """Выполняет обход сайта с ограничением глубины."""

        if max_pages < 1:
            raise ValueError(
                "max_pages должен быть не меньше 1"
            )

        # Сбрасываем состояние перед новым обходом.
        self.queue = CrawlerQueue()
        self.visited_urls = set()
        self.failed_urls = {}
        self.processed_urls = {}
        self.url_depths = {}
        self.scheduled_count = 0

        self.start_time = time.perf_counter()

        # Собираем домены стартовых URL.
        base_domains = {
            urlparse(self._normalize_url(url)).hostname.lower()
            for url in start_urls
            if isinstance(url, str)
            and self.parser.is_valid_url(url)
            and urlparse(url).hostname
        }

        # Добавляем стартовые URL в очередь.
        for url in start_urls:
            self._add_url(
                url=url,
                depth=0,
                priority=0,
                max_pages=max_pages,
                include_patterns=include_patterns,
                exclude_patterns=exclude_patterns
            )

        if not self.queue.get_stats()["queued"]:
            logging.warning(
                "Нет допустимых стартовых URL для обхода."
            )
            return self.processed_urls

        async def worker():
            """Получает URL из очереди и обрабатывает страницы."""

            while True:
                url = await self.queue.get_next()

                # Очередь полностью завершена.
                if url is None:
                    return

                self.visited_urls.add(url)

                depth = self.url_depths.get(url, 0)

                try:
                    async with self.semaphore_manager.limit(url):

                        logging.info(
                            "Обрабатываем URL: %s. Глубина: %s",
                            url,
                            depth
                        )

                        # Загружаем HTML с помощью метода ДЗ1.
                        html = await self.fetch_url(url)

                        if html is None:
                            error = "Не удалось загрузить страницу"

                            self.failed_urls[url] = error
                            self.queue.mark_failed(url, error)

                            self._print_progress()
                            continue

                        # Разбираем HTML с помощью парсера ДЗ2.
                        result = await self.parser.parse_html(
                            html,
                            url
                        )

                        self.processed_urls[url] = result

                        # Добавляем найденные ссылки,
                        # если текущая глубина позволяет обход.
                        if depth < self.max_depth:

                            for link in result["links"]:

                                link = self._normalize_url(link)

                                # Проверяем принадлежность
                                # к одному из стартовых доменов.
                                if same_domain_only:
                                    allowed = any(
                                        self._is_same_domain(
                                            link,
                                            domain
                                        )
                                        for domain in base_domains
                                    )

                                    if not allowed:
                                        continue

                                self._add_url(
                                    url=link,
                                    depth=depth + 1,
                                    priority=-(depth + 1),
                                    max_pages=max_pages,
                                    include_patterns=include_patterns,
                                    exclude_patterns=exclude_patterns
                                )

                        # Отмечаем страницу обработанной
                        # только после добавления найденных ссылок.
                        self.queue.mark_processed(url)

                        self._print_progress()

                except Exception as error:
                    error_message = (
                        f"{type(error).__name__}: {error}"
                    )

                    logging.exception(
                        "Ошибка при обработке URL: %s",
                        url
                    )

                    self.failed_urls[url] = error_message

                    self.queue.mark_failed(
                        url,
                        error_message
                    )

                    self._print_progress()

        # Создаём несколько параллельных workers.
        workers = [
            asyncio.create_task(worker())
            for _ in range(self.max_concurrent)
        ]

        try:
            await asyncio.gather(*workers)

        finally:
            # Безопасно завершаем оставшиеся задачи.
            for task in workers:
                if not task.done():
                    task.cancel()

            await asyncio.gather(
                *workers,
                return_exceptions=True
            )

        elapsed = time.perf_counter() - self.start_time

        # Итоговая статистика.
        print("\n\n=== Итоговая статистика обхода ===")

        print(
            "Успешно обработано:",
            len(self.processed_urls)
        )

        print(
            "Ошибок:",
            len(self.failed_urls)
        )

        print(
            "Посещено URL:",
            len(self.visited_urls)
        )

        print(
            "Добавлено в очередь:",
            self.scheduled_count
        )

        print(
            "Время обхода:",
            f"{elapsed:.2f} сек."
        )

        speed = (
            len(self.processed_urls) / elapsed
            if elapsed > 0
            else 0
        )

        print(
            "Средняя скорость:",
            f"{speed:.2f} страниц/сек."
        )

        print("\nСтатистика очереди:")
        print(self.queue.get_stats())

        print("\nСтатистика семафоров:")
        print(self.semaphore_manager.get_stats())

        return self.processed_urls


# ============================================================
# 4. Тестирование очереди
# ============================================================

async def test_queue():
    """Проверяет работу очереди и приоритетов."""

    print("\n=== Тест очереди с приоритетами ===")

    queue = CrawlerQueue()

    queue.add_url(
        "https://example.com/low",
        priority=1
    )

    queue.add_url(
        "https://example.com/high",
        priority=10
    )

    queue.add_url(
        "https://example.com/medium",
        priority=5
    )

    first = await queue.get_next()
    second = await queue.get_next()
    third = await queue.get_next()

    print("Первый URL:", first)
    print("Второй URL:", second)
    print("Третий URL:", third)

    queue.mark_processed(first)
    queue.mark_processed(second)
    queue.mark_failed(third, "Тестовая ошибка")

    print(
        "Статистика очереди:",
        queue.get_stats()
    )

    print(
        "Дубликат добавлен:",
        queue.add_url(
            "https://example.com/low",
            priority=100
        )
    )


# ============================================================
# 5. Тестирование фильтров и глубины
# ============================================================

async def test_filters_and_depth():
    """Проверяет фильтры URL и ограничение глубины."""

    print("\n=== Тест фильтрации URL ===")

    crawler = AsyncCrawler(
        max_concurrent=2,
        max_depth=2
    )

    url = "https://example.com/blog/article"

    print(
        "Валидный URL:",
        crawler.parser.is_valid_url(url)
    )

    print(
        "Исключённый паттерн:",
        crawler._matches_patterns(
            url,
            include_patterns=None,
            exclude_patterns=[r"/blog/"]
        )
    )

    print(
        "Подходящий включающий паттерн:",
        crawler._matches_patterns(
            url,
            include_patterns=[r"/blog/"],
            exclude_patterns=None
        )
    )

    print(
        "Неподходящий включающий паттерн:",
        crawler._matches_patterns(
            url,
            include_patterns=[r"/news/"],
            exclude_patterns=None
        )
    )

    print("\n=== Тест ограничения глубины ===")

    depth_0 = crawler._add_url(
        "https://example.com/page0",
        depth=0
    )

    depth_2 = crawler._add_url(
        "https://example.com/page2",
        depth=2
    )

    depth_3 = crawler._add_url(
        "https://example.com/page3",
        depth=3
    )

    print("Добавлена страница глубины 0:", depth_0)
    print("Добавлена страница глубины 2:", depth_2)
    print("Добавлена страница глубины 3:", depth_3)

    print(
        "Статистика очереди:",
        crawler.queue.get_stats()
    )


# ============================================================
# 6. Основная демонстрация и сохранение результатов
# ============================================================

async def main():
    """Запускает тесты и демонстрацию краулера."""

    await test_queue()

    await test_filters_and_depth()

    print("\n=== Запуск краулера ===")

    # Создаём единый AsyncCrawler ДЗ1–ДЗ3.
    crawler = AsyncCrawler(
        max_concurrent=5,
        max_depth=2,
        max_per_domain=2
    )

    start_urls = [
        "https://www.python.org"
    ]

    try:
        results = await crawler.crawl(
            start_urls=start_urls,
            max_pages=40,
            same_domain_only=True,
            exclude_patterns=[
                r"/download/",
                r"/accounts/"
            ]
        )

        # Сохраняем результаты и ошибки в JSON.
        output_data = {
            "pages": results,
            "failed_urls": crawler.failed_urls,
            "visited_urls": list(crawler.visited_urls),
            "statistics": {
                "processed": len(crawler.processed_urls),
                "failed": len(crawler.failed_urls),
                "visited": len(crawler.visited_urls),
                "scheduled": crawler.scheduled_count
            }
        }

        with open(
            "crawler_results.json",
            "w",
            encoding="utf-8"
        ) as file:
            json.dump(
                output_data,
                file,
                ensure_ascii=False,
                indent=4
            )

        print(
            "\nРезультаты сохранены в crawler_results.json"
        )

        # Проверяем отсутствие дубликатов.
        print("\n=== Проверка дубликатов ===")

        print(
            "Посещено URL:",
            len(crawler.visited_urls)
        )

        print(
            "Уникальных URL:",
            len(set(crawler.visited_urls))
        )

        print(
            "Дубликатов нет:",
            len(crawler.visited_urls)
            == len(set(crawler.visited_urls))
        )

        # Выводим неудачные URL.
        print("\n=== Неудачные URL ===")

        for url, error in crawler.failed_urls.items():
            print(url, "->", error)

    finally:
        await crawler.close()


if __name__ == "__main__":
    asyncio.run(main())
