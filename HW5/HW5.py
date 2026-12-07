import asyncio
import json
import logging
import time

from collections import Counter, defaultdict
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from urllib.parse import urlparse

import aiohttp

from HW4.HW4 import AsyncCrawler as Day4Crawler


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)


# ============================================================
# 1. Классы ошибок
# ============================================================

class CrawlerError(Exception):
    """Базовая ошибка краулера."""


class TransientError(CrawlerError):
    """Временная ошибка. Запрос можно повторить."""

    def __init__(self, message, status=None, retry_after=None, url=None):
        super().__init__(message)
        self.status = status
        self.retry_after = retry_after
        self.url = url


class PermanentError(CrawlerError):
    """Постоянная ошибка. Повторять запрос бессмысленно."""

    def __init__(self, message, status=None, url=None):
        super().__init__(message)
        self.status = status
        self.url = url


class NetworkError(CrawlerError):
    """Сетевая ошибка: соединение, DNS и т.д."""

    def __init__(self, message, url=None):
        super().__init__(message)
        self.url = url


class ParseError(CrawlerError):
    """Ошибка обработки или парсинга HTML."""

    def __init__(self, message, url=None):
        super().__init__(message)
        self.url = url


class CircuitOpenError(PermanentError):
    """Домен временно заблокирован Circuit Breaker."""


# ============================================================
# 2. RetryStrategy — управление повторами
# ============================================================

class RetryStrategy:
    """
    Управляет повторными попытками выполнения запросов.

    max_retries — количество повторов после первой попытки.
    Например, max_retries=3 означает максимум 4 попытки всего.
    """

    def __init__(
        self,
        max_retries: int = 3,
        backoff_factor: float = 2.0,
        retry_on: list = None,
        max_retries_by_error: dict = None,
        max_retries_by_status: dict = None
    ):

        if max_retries < 0:
            raise ValueError(
                "max_retries не может быть отрицательным"
            )

        if backoff_factor < 0:
            raise ValueError(
                "backoff_factor не может быть отрицательным"
            )

        self.max_retries = max_retries
        self.backoff_factor = backoff_factor

        self.retry_on = tuple(
            retry_on or [
                TransientError,
                NetworkError
            ]
        )

        # Количество повторов для разных типов ошибок.
        self.max_retries_by_error = {
            TransientError: max_retries,
            NetworkError: max_retries
        }

        if max_retries_by_error:
            self.max_retries_by_error.update(
                max_retries_by_error
            )

        # Отдельные лимиты для HTTP-статусов.
        self.max_retries_by_status = {
            429: max_retries,
            503: max_retries,
            500: min(2, max_retries)
        }

        if max_retries_by_status:
            self.max_retries_by_status.update(
                max_retries_by_status
            )

        # Разные коэффициенты задержки.
        self.backoff_factors = {
            TransientError: 1.0,
            NetworkError: 1.5
        }

        # Статистика.
        self.error_counts = Counter()
        self.successful_retries = 0

        self.retry_wait_times = []
        self.retry_operation_times = []

        self.error_events = []
        self.permanent_urls = []

    def _get_url(self, args, kwargs):
        """Получает URL из аргументов функции."""

        if "url" in kwargs:
            return kwargs["url"]

        if args and isinstance(args[0], str):
            return args[0]

        return "unknown"

    def _normalize_error(self, error, url):
        """
        Преобразует стандартные ошибки
        в наши классы ошибок.
        """

        if isinstance(error, CrawlerError):
            if getattr(error, "url", None) is None:
                error.url = url
            return error

        if isinstance(error, asyncio.TimeoutError):
            return TransientError(
                "Превышено время ожидания запроса",
                url=url
            )

        if isinstance(error, aiohttp.ClientConnectorError):
            return NetworkError(
                f"Ошибка подключения: {error}",
                url=url
            )

        if isinstance(error, aiohttp.ClientError):
            return NetworkError(
                f"Ошибка сети: {error}",
                url=url
            )

        if isinstance(error, OSError):
            return NetworkError(
                f"Сетевая ошибка: {error}",
                url=url
            )

        return error

    @staticmethod
    def _get_retry_after_seconds(value):
        """
        Преобразует Retry-After в секунды.
        Заголовок может содержать число секунд
        или дату в формате HTTP.
        """

        if value is None:
            return None

        try:
            return max(0.0, float(value))
        except (TypeError, ValueError):
            pass

        try:
            retry_date = parsedate_to_datetime(str(value))

            if retry_date.tzinfo is None:
                retry_date = retry_date.replace(
                    tzinfo=timezone.utc
                )

            return max(
                0.0,
                (
                    retry_date - datetime.now(timezone.utc)
                ).total_seconds()
            )

        except (TypeError, ValueError, OverflowError):
            return None

    def _get_retry_limit(self, error):
        """Определяет лимит повторов для конкретной ошибки."""

        if (
            isinstance(error, TransientError)
            and error.status in self.max_retries_by_status
        ):
            return self.max_retries_by_status[error.status]

        for error_type, limit in self.max_retries_by_error.items():
            if isinstance(error, error_type):
                return limit

        return self.max_retries

    def _get_backoff_factor(self, error):
        """Возвращает коэффициент задержки для типа ошибки."""

        if isinstance(error, TransientError):
            return 1.0

        if isinstance(error, NetworkError):
            return 1.5

        return 1.0

    def record_error(self, error, url, attempt=1):
        """Сохраняет информацию об ошибке."""

        error_name = type(error).__name__

        self.error_counts[error_name] += 1

        event = {
            "time": datetime.now().isoformat(),
            "url": url,
            "error_type": error_name,
            "message": str(error),
            "attempt": attempt,
            "status": getattr(error, "status", None)
        }

        self.error_events.append(event)

        if isinstance(error, PermanentError):
            if url not in self.permanent_urls:
                self.permanent_urls.append(url)

        logging.error(
            "Ошибка: %s | URL: %s | Попытка: %s | %s",
            error_name,
            url,
            attempt,
            error
        )

    async def execute_with_retry(
        self,
        coro,
        *args,
        **kwargs
    ):
        """
        Выполняет функцию с автоматическими повторами.

        coro — асинхронная функция.

        Дополнительные внутренние параметры:
        _retry_attempt_kwarg — имя аргумента, куда передаётся номер попытки;
        _before_attempt — функция, вызываемая перед каждой попыткой;
        _on_error — функция, вызываемая после каждой ошибки.
        """

        url = self._get_url(args, kwargs)

        # Убираем специальные параметры,
        # чтобы они не передавались в coro.
        attempt_kwarg = kwargs.pop(
            "_retry_attempt_kwarg",
            None
        )

        before_attempt = kwargs.pop(
            "_before_attempt",
            None
        )

        on_error = kwargs.pop(
            "_on_error",
            None
        )

        operation_start = time.perf_counter()
        attempt = 0

        while True:

            attempt += 1

            # Перед каждой попыткой можно выполнить проверку.
            if before_attempt is not None:
                result = before_attempt(attempt)

                if asyncio.iscoroutine(result):
                    await result

            call_kwargs = dict(kwargs)

            if attempt_kwarg:
                call_kwargs[attempt_kwarg] = attempt

            try:

                result = await coro(
                    *args,
                    **call_kwargs
                )

                if attempt > 1:
                    self.successful_retries += 1

                    self.retry_operation_times.append(
                        time.perf_counter() - operation_start
                    )

                    logging.info(
                        "Повтор оказался успешным: %s",
                        url
                    )

                logging.info(
                    "Запрос успешно выполнен: %s",
                    url
                )

                return result

            except Exception as original_error:

                error = self._normalize_error(
                    original_error,
                    url
                )

                self.record_error(
                    error,
                    url,
                    attempt
                )

                # После ошибки вызываем дополнительную функцию,
                # например, для учёта ошибки в Circuit Breaker.
                if on_error is not None:
                    callback_result = on_error(error, attempt)

                    if asyncio.iscoroutine(callback_result):
                        await callback_result

                # Постоянные ошибки не повторяем.
                if isinstance(error, PermanentError):

                    logging.warning(
                        "Повтор не выполняется: постоянная ошибка."
                    )

                    raise error

                # Ошибки, не входящие в retry_on,
                # также не повторяем.
                if not isinstance(error, self.retry_on):
                    raise error

                # Определяем лимит повторов.
                retry_limit = self._get_retry_limit(error)

                # Количество уже выполненных повторов.
                retries_done = attempt - 1

                # Если лимит исчерпан.
                if retries_done >= retry_limit:

                    if attempt > 1:
                        self.retry_operation_times.append(
                            time.perf_counter() - operation_start
                        )

                    logging.error(
                        "Попытки исчерпаны: %s",
                        url
                    )

                    raise error

                # Выбираем коэффициент задержки.
                type_factor = self._get_backoff_factor(error)

                # Экспоненциальный backoff:
                # задержка увеличивается после каждой ошибки.
                delay = (
                    self.backoff_factor
                    * type_factor
                    * (2 ** (attempt - 1))
                )

                # Для HTTP 429 учитываем Retry-After.
                if (
                    isinstance(error, TransientError)
                    and error.status == 429
                    and error.retry_after is not None
                ):
                    retry_after = self._get_retry_after_seconds(
                        error.retry_after
                    )

                    if retry_after is not None:
                        delay = max(delay, retry_after)

                logging.warning(
                    "Повтор %s из %s через %.2f сек. URL: %s",
                    retries_done + 1,
                    retry_limit,
                    delay,
                    url
                )

                wait_start = time.perf_counter()

                await asyncio.sleep(delay)

                wait_time = (
                    time.perf_counter() - wait_start
                )

                self.retry_wait_times.append(wait_time)

    def get_stats(self):
        """Возвращает статистику повторов и ошибок."""

        # Среднее полное время операций,
        # в которых потребовались повторные попытки.
        average_retry_time = (
            sum(self.retry_operation_times)
            / len(self.retry_operation_times)
            if self.retry_operation_times
            else 0
        )

        # Среднее время ожидания между попытками.
        average_retry_wait = (
            sum(self.retry_wait_times)
            / len(self.retry_wait_times)
            if self.retry_wait_times
            else 0
        )

        return {
            "errors_by_type": dict(self.error_counts),
            "successful_retries": self.successful_retries,
            "average_retry_time": round(average_retry_time, 3),
            "average_retry_wait": round(average_retry_wait, 3),
            "permanent_errors": len(self.permanent_urls),
            "permanent_urls": self.permanent_urls,
            "total_error_events": len(self.error_events)
        }

    def save_report(self, filename="error_report.json"):
        """Сохраняет отчёт об ошибках в JSON."""

        report = {
            "created_at": datetime.now().isoformat(),
            "statistics": self.get_stats(),
            "errors": self.error_events
        }

        with open(
            filename,
            "w",
            encoding="utf-8"
        ) as file:

            json.dump(
                report,
                file,
                ensure_ascii=False,
                indent=4
            )

        logging.info(
            "Отчёт об ошибках сохранён: %s",
            filename
        )


# ============================================================
# 3. Circuit Breaker — дополнительная защита
# ============================================================

class CircuitBreaker:
    """
    Временно блокирует домен,
    если на нём слишком много ошибок.
    """

    def __init__(
        self,
        failure_threshold=5,
        recovery_timeout=30
    ):

        self.failure_threshold = failure_threshold
        self.recovery_timeout = recovery_timeout

        self.failures = defaultdict(int)
        self.blocked_until = {}

    def is_allowed(self, domain):
        """Проверяет, разрешены ли запросы к домену."""

        blocked_time = self.blocked_until.get(domain)

        if blocked_time is None:
            return True

        if time.monotonic() >= blocked_time:

            logging.info(
                "Circuit Breaker разрешает пробный запрос: %s",
                domain
            )

            # Не сбрасываем счётчик здесь.
            # Он будет сброшен после успешного запроса.
            self.blocked_until.pop(domain, None)

            return True

        return False

    def record_failure(self, domain):
        """Учитывает каждую неудачную попытку домена."""

        self.failures[domain] += 1

        if self.failures[domain] >= self.failure_threshold:

            self.blocked_until[domain] = (
                time.monotonic()
                + self.recovery_timeout
            )

            logging.warning(
                "Circuit Breaker заблокировал домен: %s",
                domain
            )

    def record_success(self, domain):
        """Сбрасывает счётчик ошибок после успеха."""

        self.failures[domain] = 0
        self.blocked_until.pop(domain, None)


# ============================================================
# 4. AsyncCrawler — расширение HW4
# ============================================================

class AsyncCrawler(Day4Crawler):
    """
    Краулер пятого дня.

    Сохраняет функциональность HW1-HW4
    и добавляет автоматические повторы.
    """

    def __init__(
        self,
        max_concurrent=10,
        max_depth=2,
        max_per_domain=3,
        requests_per_second=1.0,
        per_domain=True,
        respect_robots=True,
        min_delay=0.5,
        jitter=0.2,
        user_agent="MyBot/1.0",
        retry_strategy=None,
        connect_timeout=5,
        read_timeout=10,
        total_timeout=15,
        circuit_breaker_enabled=True
    ):

        # Инициализируем весь функционал HW4.
        # Его собственный цикл повторов не используется.
        super().__init__(
            max_concurrent=max_concurrent,
            max_depth=max_depth,
            max_per_domain=max_per_domain,
            requests_per_second=requests_per_second,
            per_domain=per_domain,
            respect_robots=respect_robots,
            min_delay=min_delay,
            jitter=jitter,
            user_agent=user_agent,
            max_retries=0
        )

        self.retry_strategy = (
            retry_strategy or RetryStrategy(
                max_retries=3,
                backoff_factor=2.0,
                retry_on=[
                    TransientError,
                    NetworkError
                ],
                max_retries_by_error={
                    TransientError: 3,
                    NetworkError: 2
                },
                max_retries_by_status={
                    429: 3,
                    503: 3,
                    500: 2
                }
            )
        )

        self.connect_timeout = connect_timeout
        self.read_timeout = read_timeout
        self.total_timeout = total_timeout

        self.circuit_breaker_enabled = (
            circuit_breaker_enabled
        )

        self.circuit_breaker = CircuitBreaker(
            failure_threshold=5,
            recovery_timeout=30
        )

        self.failed_requests = 0

        # Оборачиваем парсер, чтобы сохранять ParseError.
        self._install_parse_error_tracking()

    def _install_parse_error_tracking(self):
        """Добавляет регистрацию ошибок парсинга."""

        original_parse = self.parser.parse_html

        async def safe_parse(html, url):

            try:
                return await original_parse(
                    html,
                    url
                )

            except Exception as error:

                parse_error = ParseError(
                    f"Ошибка парсинга: {error}",
                    url=url
                )

                self.retry_strategy.record_error(
                    parse_error,
                    url,
                    attempt=1
                )

                raise parse_error from error

        self.parser.parse_html = safe_parse

    async def _fetch_once(
        self,
        url,
        attempt=1
    ):
        """
        Выполняет одну попытку загрузки страницы.

        Повторами управляет RetryStrategy.
        """

        parsed_url = urlparse(url)

        domain = parsed_url.hostname or "unknown"

        # Увеличиваем тайм-аут при каждой попытке.
        timeout_multiplier = 2 ** (attempt - 1)

        timeout = aiohttp.ClientTimeout(
            total=self.total_timeout * timeout_multiplier,
            connect=self.connect_timeout * timeout_multiplier,
            sock_read=self.read_timeout * timeout_multiplier
        )

        # Учитываем robots.txt.
        crawl_delay = 0.0

        if self.respect_robots:

            crawl_delay = (
                self.robots_parser.get_crawl_delay(
                    user_agent=self.user_agent,
                    domain=parsed_url.netloc.lower()
                )
            )

        # Сохраняем ограничения HW4.
        required_delay = (
            max(self.min_delay, crawl_delay)
            + self.jitter
        )

        await self.rate_limiter.acquire(
            domain=domain,
            min_interval=required_delay
        )

        session = await self._get_session()

        async with session.get(
            url,
            timeout=timeout
        ) as response:

            # Успешный ответ.
            if response.status == 200:

                html = await response.text()

                self.successful_requests += 1

                logging.info(
                    "Страница загружена: %s",
                    url
                )

                return html

            # HTTP 429 — Too Many Requests.
            if response.status == 429:

                retry_after = response.headers.get(
                    "Retry-After"
                )

                raise TransientError(
                    "HTTP 429: слишком много запросов",
                    status=429,
                    retry_after=retry_after,
                    url=url
                )

            # HTTP 503 — Service Unavailable.
            if response.status == 503:

                raise TransientError(
                    "HTTP 503: сервер временно недоступен",
                    status=503,
                    url=url
                )

            # HTTP 500 — Internal Server Error.
            if response.status == 500:

                raise TransientError(
                    "HTTP 500: внутренняя ошибка сервера",
                    status=500,
                    url=url
                )

            # Другие ошибки 5xx также временные.
            if response.status >= 500:

                raise TransientError(
                    f"HTTP {response.status}: ошибка сервера",
                    status=response.status,
                    url=url
                )

            # Постоянные ошибки.
            if response.status in (401, 403, 404):

                raise PermanentError(
                    f"HTTP {response.status}: постоянная ошибка",
                    status=response.status,
                    url=url
                )

            # Остальные ошибки клиента.
            if response.status >= 400:

                raise PermanentError(
                    f"HTTP {response.status}: ошибка клиента",
                    status=response.status,
                    url=url
                )

            raise TransientError(
                f"Неожиданный HTTP статус: {response.status}",
                status=response.status,
                url=url
            )

    async def fetch_url(self, url):
        """
        Загружает страницу с помощью RetryStrategy.
        """

        parsed_url = urlparse(url)

        domain = parsed_url.hostname or "unknown"

        # Проверяем robots.txt один раз перед повторами.
        if not await self._check_robots(url):
            return None

        # Circuit Breaker проверяется перед каждой попыткой.
        async def before_attempt(attempt):

            if self.circuit_breaker_enabled:

                if not self.circuit_breaker.is_allowed(domain):

                    raise CircuitOpenError(
                        f"Домен временно заблокирован: {domain}",
                        url=url
                    )

        # Каждая ошибка учитывается Circuit Breaker.
        async def on_error(error, attempt):

            if self.circuit_breaker_enabled:
                self.circuit_breaker.record_failure(domain)

        try:

            result = await self.retry_strategy.execute_with_retry(
                self._fetch_once,
                url,
                _retry_attempt_kwarg="attempt",
                _before_attempt=before_attempt,
                _on_error=on_error
            )

            if self.circuit_breaker_enabled:
                self.circuit_breaker.record_success(domain)

            return result

        except PermanentError as error:

            self.failed_requests += 1

            logging.error(
                "Постоянная ошибка загрузки: %s | %s",
                url,
                error
            )

            return None

        except (
            TransientError,
            NetworkError
        ) as error:

            self.failed_requests += 1

            logging.error(
                "Загрузка окончательно не удалась: %s | %s",
                url,
                error
            )

            return None

    def get_error_stats(self):
        """Возвращает статистику ошибок."""

        return self.retry_strategy.get_stats()

    def save_error_report(
        self,
        filename="error_report.json"
    ):
        """Сохраняет отчёт об ошибках."""

        self.retry_strategy.save_report(filename)

    async def close(self):
        """Закрывает все сессии."""

        await super().close()


# ============================================================
# 5. Тесты RetryStrategy
# ============================================================

async def test_timeout_retry():
    """Проверяет повторы при таймауте."""

    print("\n=== Тест повторов при таймауте ===")

    strategy = RetryStrategy(
        max_retries=3,
        backoff_factor=0.01
    )

    attempts = 0

    async def fake_request(url):

        nonlocal attempts

        attempts += 1

        if attempts < 3:
            raise asyncio.TimeoutError()

        return "Успех"

    result = await strategy.execute_with_retry(
        fake_request,
        "https://example.com"
    )

    print("Результат:", result)
    print("Количество попыток:", attempts)

    assert result == "Успех"
    assert attempts == 3

    print("Тест таймаута пройден!")


async def test_503_retry():
    """Проверяет повторы при HTTP 503."""

    print("\n=== Тест повторов при HTTP 503 ===")

    strategy = RetryStrategy(
        max_retries=3,
        backoff_factor=0.01
    )

    attempts = 0

    async def fake_request(url):

        nonlocal attempts

        attempts += 1

        if attempts < 3:
            raise TransientError(
                "HTTP 503",
                status=503,
                url=url
            )

        return "Страница загружена"

    result = await strategy.execute_with_retry(
        fake_request,
        "https://example.com"
    )

    print("Результат:", result)
    print("Количество попыток:", attempts)

    assert attempts == 3

    print("Тест HTTP 503 пройден!")


async def test_404_no_retry():
    """Проверяет отсутствие повторов при HTTP 404."""

    print("\n=== Тест отсутствия повторов при HTTP 404 ===")

    strategy = RetryStrategy(
        max_retries=3,
        backoff_factor=0.01
    )

    attempts = 0

    async def fake_request(url):

        nonlocal attempts

        attempts += 1

        raise PermanentError(
            "HTTP 404: страница не найдена",
            status=404,
            url=url
        )

    try:

        await strategy.execute_with_retry(
            fake_request,
            "https://example.com/not-found"
        )

    except PermanentError:
        print("Получена постоянная ошибка.")

    print("Количество попыток:", attempts)

    assert attempts == 1

    assert (
        "https://example.com/not-found"
        in strategy.get_stats()["permanent_urls"]
    )

    print("Тест HTTP 404 пройден!")


async def test_exponential_backoff():
    """Проверяет увеличение задержки."""

    print("\n=== Тест экспоненциального backoff ===")

    strategy = RetryStrategy(
        max_retries=2,
        backoff_factor=0.05
    )

    attempts = 0

    async def fake_request(url):

        nonlocal attempts

        attempts += 1

        if attempts < 3:
            raise TransientError(
                "Временная ошибка",
                url=url
            )

        return "Успех"

    await strategy.execute_with_retry(
        fake_request,
        "https://example.com"
    )

    delays = strategy.retry_wait_times

    print(
        "Задержки:",
        [round(delay, 3) for delay in delays]
    )

    assert len(delays) == 2

    assert delays[1] > delays[0]

    print("Тест экспоненциального backoff пройден!")


async def test_500_limited_retries():
    """Проверяет отдельный лимит повторов для HTTP 500."""

    print("\n=== Тест лимита повторов при HTTP 500 ===")

    strategy = RetryStrategy(
        max_retries=3,
        backoff_factor=0.01
    )

    attempts = 0

    async def fake_request(url):

        nonlocal attempts

        attempts += 1

        raise TransientError(
            "HTTP 500",
            status=500,
            url=url
        )

    try:

        await strategy.execute_with_retry(
            fake_request,
            "https://example.com/server-error"
        )

    except TransientError:
        pass

    # Одна первая попытка и два повтора.
    assert attempts == 3

    print("Количество попыток:", attempts)
    print("Тест HTTP 500 пройден!")


async def test_error_statistics():
    """Проверяет статистику ошибок."""

    print("\n=== Тест статистики ошибок ===")

    strategy = RetryStrategy(
        max_retries=1,
        backoff_factor=0.01
    )

    async def fake_request(url):
        raise PermanentError(
            "HTTP 404",
            status=404,
            url=url
        )

    try:

        await strategy.execute_with_retry(
            fake_request,
            "https://example.com/missing"
        )

    except PermanentError:
        pass

    stats = strategy.get_stats()

    print(stats)

    assert stats["errors_by_type"]["PermanentError"] == 1

    assert (
        "https://example.com/missing"
        in stats["permanent_urls"]
    )

    print("Тест статистики пройден!")


# ============================================================
# 6. Демонстрация настоящего краулера
# ============================================================

async def demo_crawler():
    """
    Демонстрирует обработку разных HTTP-ошибок.

    Используем тестовые адреса httpbin.org.
    """

    print("\n=== Демонстрация AsyncCrawler HW5 ===")

    strategy = RetryStrategy(
        max_retries=2,
        backoff_factor=0.2,
        retry_on=[
            TransientError,
            NetworkError
        ],
        max_retries_by_error={
            TransientError: 2,
            NetworkError: 2
        },
        max_retries_by_status={
            429: 2,
            503: 2,
            500: 2
        }
    )

    crawler = AsyncCrawler(
        max_concurrent=3,
        max_depth=0,
        max_per_domain=2,
        requests_per_second=2.0,
        per_domain=True,
        respect_robots=False,
        min_delay=0.5,
        jitter=0.1,
        user_agent="MyBot/1.0",
        retry_strategy=strategy,
        connect_timeout=3,
        read_timeout=1,
        total_timeout=5,
        circuit_breaker_enabled=False
    )

    test_urls = [
        # Должен вернуть HTTP 503.
        "https://httpbin.org/status/503",

        # Должен вернуть HTTP 404.
        "https://httpbin.org/status/404",

        # Задерживает ответ, чтобы проверить таймаут.
        "https://httpbin.org/delay/3"
    ]

    try:

        results = await crawler.crawl(
            start_urls=test_urls,
            max_pages=3,
            same_domain_only=True
        )

        print("\n=== Результаты обхода ===")

        print(
            "Успешно обработано:",
            len(results)
        )

        print(
            "Неудачных запросов:",
            crawler.failed_requests
        )

        print("\n=== Статистика ошибок ===")

        print(crawler.get_error_stats())

        crawler.save_error_report(
            "error_report.json"
        )

    finally:

        await crawler.close()


# ============================================================
# 7. Главная функция
# ============================================================

async def main():
    """Запускает тесты и демонстрацию."""

    await test_timeout_retry()

    await test_503_retry()

    await test_404_no_retry()

    await test_exponential_backoff()

    await test_500_limited_retries()

    await test_error_statistics()

    await demo_crawler()


if __name__ == "__main__":
    asyncio.run(main())