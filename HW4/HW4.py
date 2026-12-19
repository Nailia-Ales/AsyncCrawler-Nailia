
import asyncio
import logging
import random
import time

from collections import defaultdict
from urllib.parse import urlparse
from urllib.robotparser import RobotFileParser

import aiohttp

from HW3.HW3 import AsyncCrawler as Day3Crawler


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)


# ============================================================
# 1. RateLimiter — ограничение частоты запросов
# ============================================================

class RateLimiter:
    """Ограничивает частоту запросов к доменам."""

    def __init__(
        self,
        requests_per_second: float = 1.0,
        per_domain: bool = True
    ):
        if requests_per_second <= 0:
            raise ValueError(
                "requests_per_second должен быть больше 0"
            )

        self.requests_per_second = requests_per_second
        self.per_domain = per_domain

        self.interval = 1.0 / requests_per_second

        self.last_request = {}
        self.locks = defaultdict(asyncio.Lock)

        self.request_times = []
        self.delays = []

    async def acquire(
        self,
        domain: str = None,
        min_interval: float = None
    ):
        """Ожидает разрешения на следующий запрос."""

        if not self.per_domain:
            key = "global"
        else:
            key = domain or "unknown"

        interval = self.interval

        if min_interval is not None:
            interval = max(interval, min_interval)

        async with self.locks[key]:
            now = time.monotonic()

            previous = self.last_request.get(key)

            if previous is not None:
                elapsed = now - previous
                wait_time = interval - elapsed

                if wait_time > 0:
                    await asyncio.sleep(wait_time)

            request_time = time.monotonic()

            if previous is not None:
                actual_delay = request_time - previous
                self.delays.append(actual_delay)

            self.last_request[key] = request_time
            self.request_times.append(request_time)

    def get_stats(self) -> dict:
        """Возвращает статистику запросов."""

        now = time.monotonic()

        recent_requests = [
            request_time
            for request_time in self.request_times
            if now - request_time <= 1
        ]

        current_speed = len(recent_requests)

        average_delay = (
            sum(self.delays) / len(self.delays)
            if self.delays
            else 0
        )

        return {
            "current_requests_per_second": current_speed,
            "average_delay": average_delay,
            "total_requests": len(self.request_times)
        }


# ============================================================
# 2. RobotsParser — работа с robots.txt
# ============================================================

class RobotsParser:
    """Загружает и проверяет правила robots.txt."""

    def __init__(self, user_agent: str = "*"):
        self.user_agent = user_agent

        self.cache = {}

        self.session = None

    async def _get_session(self):
        """Создаёт HTTP-сессию при первом обращении."""

        if self.session is None or self.session.closed:
            headers = {
                "User-Agent": self.user_agent
            }

            self.session = aiohttp.ClientSession(
                headers=headers,
                timeout=aiohttp.ClientTimeout(total=10)
            )

        return self.session

    async def fetch_robots(self, base_url: str) -> dict:
        """Загружает robots.txt и сохраняет его в кэш."""

        parsed_url = urlparse(base_url)
        domain = parsed_url.netloc.lower()

        if domain in self.cache:
            return self.cache[domain]

        robots_url = (
            f"{parsed_url.scheme}://{parsed_url.netloc}/robots.txt"
        )

        parser = RobotFileParser()
        parser.set_url(robots_url)

        try:
            session = await self._get_session()

            async with session.get(robots_url) as response:

                if response.status == 200:
                    robots_text = await response.text()

                    parser.parse(robots_text.splitlines())

                    logging.info(
                        "Файл robots.txt загружен: %s",
                        robots_url
                    )

                elif response.status == 404:
                    parser.parse([])

                    logging.info(
                        "robots.txt не найден: %s",
                        robots_url
                    )

                else:
                    parser.parse([
                        "User-agent: *",
                        "Disallow: /"
                    ])

                    logging.warning(
                        "Не удалось получить robots.txt: %s",
                        response.status
                    )

        except (aiohttp.ClientError, asyncio.TimeoutError) as error:

            parser.parse([
                "User-agent: *",
                "Disallow: /"
            ])

            logging.warning(
                "Ошибка загрузки robots.txt для %s: %s",
                domain,
                error
            )

        self.cache[domain] = {
            "parser": parser
        }

        return self.cache[domain]

    def can_fetch(
        self,
        url: str,
        user_agent: str = "*"
    ) -> bool:
        """Проверяет, разрешён ли доступ к URL."""

        parsed_url = urlparse(url)
        domain = parsed_url.netloc.lower()

        if domain not in self.cache:
            logging.warning(
                "Правила robots.txt ещё не загружены для %s",
                domain
            )
            return False

        parser = self.cache[domain]["parser"]

        return parser.can_fetch(user_agent, url)

    def get_crawl_delay(
        self,
        user_agent: str = "*",
        domain: str = None
    ) -> float:
        """Возвращает задержку из robots.txt конкретного домена."""

        if domain is None:
            return 0.0

        domain = domain.lower()

        if domain not in self.cache:
            return 0.0

        parser = self.cache[domain]["parser"]

        delay = parser.crawl_delay(user_agent)

        return float(delay) if delay is not None else 0.0

    async def close(self):
        """Закрывает HTTP-сессию."""

        if self.session is not None and not self.session.closed:
            await self.session.close()


# ============================================================
# 3. AsyncCrawler — расширение краулера третьего дня
# ============================================================

class AsyncCrawler(Day3Crawler):
    """Краулер с Rate Limiting и соблюдением robots.txt."""

    def __init__(
        self,
        max_concurrent: int = 10,
        max_depth: int = 2,
        max_per_domain: int = 3,
        requests_per_second: float = 1.0,
        per_domain: bool = True,
        respect_robots: bool = True,
        min_delay: float = 0.5,
        jitter: float = 0.2,
        user_agent: str = "MyBot/1.0",
        max_retries: int = 3
    ):
        super().__init__(
            max_concurrent=max_concurrent,
            max_depth=max_depth,
            max_per_domain=max_per_domain
        )

        if min_delay < 0:
            raise ValueError(
                "min_delay не может быть отрицательным"
            )

        if jitter < 0:
            raise ValueError(
                "jitter не может быть отрицательным"
            )

        if max_retries < 0:
            raise ValueError(
                "max_retries не может быть отрицательным"
            )

        self.rate_limiter = RateLimiter(
            requests_per_second=requests_per_second,
            per_domain=per_domain
        )

        self.robots_parser = RobotsParser(
            user_agent=user_agent
        )

        self.respect_robots = respect_robots
        self.min_delay = min_delay
        self.jitter = jitter
        self.user_agent = user_agent
        self.max_retries = max_retries

        self.blocked_urls = []

        self.successful_requests = 0
        self.failed_requests = 0

        self._day4_session = None

    async def _get_session(self):
        """Создаёт HTTP-сессию краулера."""

        if (
            self._day4_session is None
            or self._day4_session.closed
        ):
            headers = {
                "User-Agent": self.user_agent
            }

            timeout = aiohttp.ClientTimeout(total=10)

            self._day4_session = aiohttp.ClientSession(
                headers=headers,
                timeout=timeout
            )

        return self._day4_session

    async def _check_robots(self, url: str) -> bool:
        """Проверяет разрешение на загрузку URL."""

        if not self.respect_robots:
            return True

        parsed_url = urlparse(url)

        base_url = (
            f"{parsed_url.scheme}://{parsed_url.netloc}"
        )

        await self.robots_parser.fetch_robots(base_url)

        allowed = self.robots_parser.can_fetch(
            url,
            self.user_agent
        )

        if not allowed:
            if url not in self.blocked_urls:
                self.blocked_urls.append(url)

            logging.warning(
                "URL запрещён правилами robots.txt: %s",
                url
            )

        return allowed

    async def fetch_url(self, url: str):
        """
        Загружает страницу с соблюдением ограничений.

        Перед каждым запросом:
        1. Проверяет robots.txt.
        2. Ожидает разрешения RateLimiter.
        3. Получает глобальный семафор.
        4. Получает доменный семафор.
        5. Выполняет HTTP-запрос.
        6. При временной ошибке использует backoff.
        """

        # Проверяем robots.txt до отправки запроса.
        if not await self._check_robots(url):
            return None

        parsed_url = urlparse(url)

        domain = parsed_url.netloc.lower()

        rate_limit_domain = parsed_url.hostname or "unknown"

        for attempt in range(self.max_retries + 1):

            # Получаем Crawl-delay текущего домена.
            crawl_delay = 0.0

            if self.respect_robots:
                crawl_delay = (
                    self.robots_parser.get_crawl_delay(
                        user_agent=self.user_agent,
                        domain=domain
                    )
                )

            # Добавляем случайную задержку.
            random_delay = random.uniform(
                0,
                self.jitter
            )

            required_delay = (
                max(self.min_delay, crawl_delay)
                + random_delay
            )

            # Сначала ждём разрешения RateLimiter.
            # Пока ждём, семафоры не занимаются.
            await self.rate_limiter.acquire(
                domain=rate_limit_domain,
                min_interval=required_delay
            )

            try:
                session = await self._get_session()

                # ГЛАВНОЕ ИСПРАВЛЕНИЕ:
                # Используем SemaphoreManager из HW3.
                #
                # Он ограничивает одновременно выполняемые
                # запросы глобально и отдельно по доменам.
                #
                # Семафоры освобождаются автоматически
                # при выходе из блока async with.
                async with self.semaphore_manager.limit(url):

                    async with session.get(url) as response:

                        if response.status == 200:
                            html = await response.text()

                            self.successful_requests += 1

                            logging.info(
                                "Страница загружена: %s",
                                url
                            )

                            return html

                        if response.status in (
                            429,
                            500,
                            502,
                            503,
                            504
                        ):
                            raise aiohttp.ClientResponseError(
                                request_info=response.request_info,
                                history=response.history,
                                status=response.status,
                                message="Временная ошибка сервера"
                            )

                        logging.warning(
                            "Ошибка HTTP %s при загрузке %s",
                            response.status,
                            url
                        )

                        self.failed_requests += 1

                        return None

            except (
                aiohttp.ClientError,
                asyncio.TimeoutError
            ) as error:

                if attempt >= self.max_retries:
                    logging.error(
                        "Не удалось загрузить %s после %s попыток: %s",
                        url,
                        self.max_retries + 1,
                        error
                    )

                    self.failed_requests += 1

                    return None

                # Экспоненциальный backoff:
                # 1 секунда, 2 секунды, 4 секунды и т.д.
                backoff = 2 ** attempt

                logging.warning(
                    "Ошибка запроса. Повтор через %s сек.: %s",
                    backoff,
                    url
                )

                await asyncio.sleep(backoff)

        return None

    def get_speed_stats(self) -> dict:
        """Возвращает статистику скорости."""

        stats = self.rate_limiter.get_stats()

        stats["blocked_urls"] = len(self.blocked_urls)

        stats["successful_requests"] = (
            self.successful_requests
        )

        stats["failed_requests"] = self.failed_requests

        return stats

    async def close(self):
        """Закрывает все HTTP-сессии."""

        if (
            self._day4_session is not None
            and not self._day4_session.closed
        ):
            await self._day4_session.close()

        await self.robots_parser.close()

        await super().close()


# ============================================================
# 4. Тестирование RateLimiter
# ============================================================

async def test_rate_limiter():
    """Проверяет ограничение скорости запросов."""

    print("\n=== Тест RateLimiter ===")

    limiter = RateLimiter(
        requests_per_second=2.0,
        per_domain=True
    )

    start = time.perf_counter()

    for _ in range(3):
        await limiter.acquire("example.com")

    elapsed = time.perf_counter() - start

    print("Три запроса к одному домену:")
    print(f"Время выполнения: {elapsed:.2f} сек.")

    print("Статистика:")
    print(limiter.get_stats())

    assert elapsed >= 0.9

    print("Тест одного домена пройден!")


async def test_different_domains():
    """Проверяет отдельные лимиты разных доменов."""

    print("\n=== Тест разных доменов ===")

    limiter = RateLimiter(
        requests_per_second=2.0,
        per_domain=True
    )

    start = time.perf_counter()

    await asyncio.gather(
        limiter.acquire("example.com"),
        limiter.acquire("python.org")
    )

    elapsed = time.perf_counter() - start

    print(
        "Два разных домена обработаны за:",
        f"{elapsed:.2f} сек."
    )

    assert elapsed < 0.5

    print("Тест разных доменов пройден!")


async def test_robots_parser():
    """Проверяет загрузку robots.txt."""

    print("\n=== Тест RobotsParser ===")

    robots = RobotsParser(
        user_agent="MyBot/1.0"
    )

    try:
        rules = await robots.fetch_robots(
            "https://www.python.org"
        )

        print("Robots.txt загружен.")

        print(
            "Главная страница разрешена:",
            robots.can_fetch(
                "https://www.python.org/",
                "MyBot/1.0"
            )
        )

        print(
            "Crawl-delay:",
            robots.get_crawl_delay(
                user_agent="MyBot/1.0",
                domain="www.python.org"
            )
        )

    finally:
        await robots.close()


async def test_blocked_url():
    """Проверяет блокировку URL по robots.txt."""

    print("\n=== Тест блокировки URL ===")

    parser = RobotFileParser()
    parser.set_url("https://example.com/robots.txt")

    parser.parse([
        "User-agent: *",
        "Allow: /private/public/",
        "Disallow: /private/"
    ])

    robots = RobotsParser()
    robots.cache["example.com"] = {
        "parser": parser
    }

    blocked = not robots.can_fetch(
        "https://example.com/private/data"
    )

    allowed = robots.can_fetch(
        "https://example.com/private/public/"
    )

    print(f"/private/data запрещён: {blocked}")
    print(f"/private/public/ разрешён: {allowed}")

    assert blocked
    assert allowed

    print("Тест блокировки URL пройден!")


# ============================================================
# 5. Тест глобального и доменного ограничения
# ============================================================

async def test_semaphore_limits():
    """
    Проверяет, что SemaphoreManager действительно
    ограничивает количество одновременных запросов.
    """

    print("\n=== Тест SemaphoreManager ===")

    crawler = AsyncCrawler(
        max_concurrent=2,
        max_per_domain=1,
        respect_robots=False
    )

    active_requests = 0
    max_active_requests = 0

    active_by_domain = defaultdict(int)
    max_active_by_domain = defaultdict(int)

    async def fake_request(url):
        nonlocal active_requests
        nonlocal max_active_requests

        domain = urlparse(url).hostname

        async with crawler.semaphore_manager.limit(url):

            active_requests += 1
            active_by_domain[domain] += 1

            max_active_requests = max(
                max_active_requests,
                active_requests
            )

            max_active_by_domain[domain] = max(
                max_active_by_domain[domain],
                active_by_domain[domain]
            )

            # Имитируем HTTP-запрос.
            await asyncio.sleep(0.2)

            active_requests -= 1
            active_by_domain[domain] -= 1

    urls = [
        "https://example.com/page1",
        "https://example.com/page2",
        "https://python.org/page1",
        "https://python.org/page2",
        "https://github.com/page1",
        "https://github.com/page2"
    ]

    try:
        await asyncio.gather(
            *(fake_request(url) for url in urls)
        )

        print(
            "Максимум одновременных запросов:",
            max_active_requests
        )

        print(
            "Максимум запросов к одному домену:",
            dict(max_active_by_domain)
        )

        assert max_active_requests <= 2

        for domain, count in max_active_by_domain.items():
            assert count <= 1

        print("Глобальное ограничение работает!")
        print("Доменное ограничение работает!")

    finally:
        await crawler.close()


# ============================================================
# 6. Демонстрация краулера
# ============================================================

async def demo_crawler():
    """Запускает краулер с ограничением скорости."""

    print("\n=== Демонстрация AsyncCrawler ===")

    crawler = AsyncCrawler(
        max_concurrent=5,
        max_depth=1,
        max_per_domain=2,
        requests_per_second=2.0,
        per_domain=True,
        respect_robots=True,
        min_delay=0.5,
        jitter=0.2,
        user_agent="MyBot/1.0"
    )

    try:
        results = await crawler.crawl(
            start_urls=[
                "https://www.python.org"
            ],
            max_pages=5,
            same_domain_only=True
        )

        print("\n=== Результаты обхода ===")

        print(
            "Успешно обработано страниц:",
            len(results)
        )

        print("\n=== Статистика скорости ===")

        stats = crawler.get_speed_stats()

        print(
            "Текущая скорость:",
            stats["current_requests_per_second"],
            "запросов/сек."
        )

        print(
            "Средняя задержка:",
            f'{stats["average_delay"]:.2f} сек.'
        )

        print(
            "Заблокировано robots.txt:",
            stats["blocked_urls"]
        )

        print(
            "Успешных запросов:",
            stats["successful_requests"]
        )

        print(
            "Неудачных запросов:",
            stats["failed_requests"]
        )

        if crawler.blocked_urls:
            print("\nЗапрещённые URL:")

            for url in crawler.blocked_urls:
                print(url)

    finally:
        await crawler.close()


# ============================================================
# 7. Главная функция
# ============================================================

async def main():

    await test_rate_limiter()

    await test_different_domains()

    await test_blocked_url()

    await test_semaphore_limits()

    await test_robots_parser()

    await demo_crawler()


if __name__ == "__main__":
    asyncio.run(main())
