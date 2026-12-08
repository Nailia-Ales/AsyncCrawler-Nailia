
import asyncio
import csv
import json
import logging
from abc import ABC, abstractmethod
from datetime import datetime, timezone
from io import StringIO
from pathlib import Path

import aiofiles
import aiosqlite

from HW5.HW5 import AsyncCrawler as Day5Crawler


# ============================================================
# НАСТРОЙКИ
# ============================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)

logger = logging.getLogger("HW6")

OUTPUT_DIR = Path(__file__).resolve().parent


# ============================================================
# 1. ПОДГОТОВКА ДАННЫХ
# ============================================================

def make_serializable(value):
    """Преобразует datetime в строку для JSON."""

    if isinstance(value, datetime):
        return value.isoformat()

    return value


def prepare_record(data):
    """Приводит данные к единому формату."""

    return {
        "url": data.get("url", ""),
        "title": data.get("title", ""),
        "text": data.get("text", ""),
        "links": data.get("links", []),
        "metadata": data.get("metadata", {}),
        "crawled_at": data.get(
            "crawled_at",
            datetime.now(timezone.utc)
        ),
        "status_code": data.get("status_code", 200),
        "content_type": data.get(
            "content_type",
            "text/html"
        )
    }


# ============================================================
# 2. DATA STORAGE — БАЗОВЫЙ КЛАСС
# ============================================================

class DataStorage(ABC):
    """Общий интерфейс для хранилищ."""

    @abstractmethod
    async def save(self, data: dict):
        pass

    @abstractmethod
    async def close(self):
        pass


class RetryStorage(DataStorage):
    """Базовый класс с повторами при ошибках записи."""

    def __init__(self, max_retries=3):
        self.max_retries = max_retries
        self.saved_count = 0
        self.failed_count = 0

    async def save_with_retry(self, data):

        for attempt in range(1, self.max_retries + 1):

            try:
                await self._save_once(data)

                self.saved_count += 1
                return True

            except Exception as error:

                logger.error(
                    "Ошибка сохранения. Попытка %s из %s: %s",
                    attempt,
                    self.max_retries,
                    error
                )

                if attempt < self.max_retries:
                    delay = 0.1 * (2 ** (attempt - 1))
                    await asyncio.sleep(delay)

        self.failed_count += 1

        raise OSError(
            f"Не удалось сохранить: {data.get('url', 'unknown')}"
        )

    @abstractmethod
    async def _save_once(self, data):
        pass

    def get_stats(self):

        return {
            "saved": self.saved_count,
            "failed": self.failed_count
        }


# ============================================================
# 3. JSON STORAGE
# ============================================================

class JSONStorage(RetryStorage):
    """Асинхронное сохранение данных в JSON."""

    def __init__(self, filename, max_retries=3):
        super().__init__(max_retries)

        self.filename = Path(filename)
        self.lock = asyncio.Lock()

        self.started = False
        self.closed = False

    async def _save_once(self, data):

        async with self.lock:

            if self.closed:
                raise RuntimeError("JSONStorage закрыт")

            record = prepare_record(data)

            serialized = json.dumps(
                record,
                ensure_ascii=False,
                indent=4,
                default=make_serializable
            )

            if not self.started:

                async with aiofiles.open(
                    self.filename,
                    "w",
                    encoding="utf-8"
                ) as file:

                    await file.write("[\n")
                    await file.write(serialized)

                self.started = True

            else:

                async with aiofiles.open(
                    self.filename,
                    "a",
                    encoding="utf-8"
                ) as file:

                    await file.write(",\n")
                    await file.write(serialized)

    async def save(self, data):
        return await self.save_with_retry(data)

    async def close(self):

        async with self.lock:

            if self.closed:
                return

            if not self.started:

                async with aiofiles.open(
                    self.filename,
                    "w",
                    encoding="utf-8"
                ) as file:

                    await file.write("[]")

            else:

                async with aiofiles.open(
                    self.filename,
                    "a",
                    encoding="utf-8"
                ) as file:

                    await file.write("\n]")

            self.closed = True

        logger.info("JSON сохранён: %s", self.filename)

    async def read_all(self):

        async with aiofiles.open(
            self.filename,
            "r",
            encoding="utf-8"
        ) as file:

            content = await file.read()

        return json.loads(content)


# ============================================================
# 4. CSV STORAGE
# ============================================================

class CSVStorage(RetryStorage):
    """Асинхронное сохранение данных в CSV."""

    def __init__(
        self,
        filename,
        encoding="utf-8",
        max_retries=3
    ):
        super().__init__(max_retries)

        self.filename = Path(filename)
        self.encoding = encoding

        self.lock = asyncio.Lock()

        self.headers = [
            "url",
            "title",
            "text",
            "links",
            "metadata",
            "crawled_at",
            "status_code",
            "content_type"
        ]

        self.header_written = False
        self.closed = False

    async def _save_once(self, data):

        async with self.lock:

            if self.closed:
                raise RuntimeError("CSVStorage закрыт")

            record = prepare_record(data)

            row = {
                "url": record["url"],
                "title": record["title"],
                "text": record["text"],
                "links": json.dumps(
                    record["links"],
                    ensure_ascii=False
                ),
                "metadata": json.dumps(
                    record["metadata"],
                    ensure_ascii=False
                ),
                "crawled_at": make_serializable(
                    record["crawled_at"]
                ),
                "status_code": record["status_code"],
                "content_type": record["content_type"]
            }

            buffer = StringIO(newline="")

            writer = csv.DictWriter(
                buffer,
                fieldnames=self.headers,
                quoting=csv.QUOTE_MINIMAL
            )

            if not self.header_written:
                writer.writeheader()

            writer.writerow(row)

            content = buffer.getvalue()

            # Первую запись делаем в режиме "w".
            # Все следующие записи добавляем в конец файла.
            mode = "a" if self.header_written else "w"

            async with aiofiles.open(
                self.filename,
                mode,
                encoding=self.encoding,
                newline=""
            ) as file:

                await file.write(content)

            self.header_written = True

    async def save(self, data):
        return await self.save_with_retry(data)

    async def close(self):

        async with self.lock:
            self.closed = True

        logger.info("CSV сохранён: %s", self.filename)

    async def read_all(self):

        async with aiofiles.open(
            self.filename,
            "r",
            encoding=self.encoding
        ) as file:

            content = await file.read()

        reader = csv.DictReader(StringIO(content))

        return list(reader)


# ============================================================
# 5. SQLITE STORAGE
# ============================================================

class SQLiteStorage(RetryStorage):
    """Асинхронное сохранение данных в SQLite."""

    def __init__(
        self,
        filename,
        batch_size=10,
        max_retries=3
    ):
        super().__init__(max_retries)

        self.filename = Path(filename)
        self.batch_size = batch_size

        self.connection = None
        self.buffer = {}

        self.lock = asyncio.Lock()
        self.closed = False

    async def init_db(self):
        """Создаёт таблицу и индексы."""

        if self.connection is not None:
            return

        self.connection = await aiosqlite.connect(
            self.filename
        )

        await self.connection.execute("""
            CREATE TABLE IF NOT EXISTS pages (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                url TEXT NOT NULL UNIQUE,
                title TEXT,
                text TEXT,
                links TEXT,
                metadata TEXT,
                crawled_at TEXT,
                status_code INTEGER,
                content_type TEXT
            )
        """)

        await self.connection.execute("""
            CREATE INDEX IF NOT EXISTS idx_pages_url
            ON pages(url)
        """)

        await self.connection.execute("""
            CREATE INDEX IF NOT EXISTS idx_pages_title
            ON pages(title)
        """)

        await self.connection.commit()

        logger.info("SQLite: таблица pages создана")

    async def _flush_batch(self):
        """Сохраняет накопленные записи одной группой."""

        if not self.buffer:
            return

        records = list(self.buffer.values())

        await self.connection.executemany(
            """
            INSERT OR REPLACE INTO pages (
                url,
                title,
                text,
                links,
                metadata,
                crawled_at,
                status_code,
                content_type
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            records
        )

        await self.connection.commit()

        self.buffer.clear()

    async def _save_once(self, data):

        async with self.lock:

            if self.closed:
                raise RuntimeError("SQLiteStorage закрыт")

            if self.connection is None:
                await self.init_db()

            record = prepare_record(data)

            if not record["url"]:
                raise ValueError("У записи отсутствует URL")

            self.buffer[record["url"]] = (
                record["url"],
                record["title"],
                record["text"],
                json.dumps(
                    record["links"],
                    ensure_ascii=False
                ),
                json.dumps(
                    record["metadata"],
                    ensure_ascii=False
                ),
                make_serializable(record["crawled_at"]),
                record["status_code"],
                record["content_type"]
            )

            if len(self.buffer) >= self.batch_size:
                await self._flush_batch()

    async def save(self, data):
        return await self.save_with_retry(data)

    async def close(self):

        async with self.lock:

            if self.closed:
                return

            if self.connection is not None:

                await self._flush_batch()

                await self.connection.close()
                self.connection = None

            self.closed = True

        logger.info("SQLite сохранена: %s", self.filename)

    async def read_all(self):
        """Читает все записи из SQLite."""

        connection = await aiosqlite.connect(self.filename)

        try:
            async with connection.execute(
                    """
                    SELECT url, title, text, links, metadata,
                           crawled_at, status_code, content_type
                    FROM pages
                    """
            ) as cursor:

                rows = await cursor.fetchall()

            records = []

            for row in rows:
                records.append({
                    "url": row[0],
                    "title": row[1],
                    "text": row[2],
                    "links": json.loads(row[3]),
                    "metadata": json.loads(row[4]),
                    "crawled_at": row[5],
                    "status_code": row[6],
                    "content_type": row[7]
                })

            return records

        finally:
            await connection.close()


# ============================================================
# 6. MULTI STORAGE
# ============================================================

class MultiStorage(DataStorage):
    """Сохраняет одну запись сразу в несколько хранилищ."""

    def __init__(self, storages):

        self.storages = storages
        self.failed_saves = 0

    async def save(self, data):

        results = await asyncio.gather(
            *[
                storage.save(data)
                for storage in self.storages
            ],
            return_exceptions=True
        )

        for storage, result in zip(
            self.storages,
            results
        ):

            if isinstance(result, Exception):

                self.failed_saves += 1

                logger.error(
                    "Ошибка хранилища %s: %s",
                    type(storage).__name__,
                    result
                )

    async def close(self):

        results = await asyncio.gather(
            *[
                storage.close()
                for storage in self.storages
            ],
            return_exceptions=True
        )

        for storage, result in zip(
            self.storages,
            results
        ):

            if isinstance(result, Exception):

                logger.error(
                    "Ошибка закрытия %s: %s",
                    type(storage).__name__,
                    result
                )

    def get_stats(self):

        stats = {}

        for storage in self.storages:

            stats[type(storage).__name__] = (
                storage.get_stats()
            )

        stats["failed_saves"] = self.failed_saves

        return stats


# ============================================================
# 7. ASYNC CRAWLER HW6
# ============================================================

class AsyncCrawler(Day5Crawler):
    """Расширяет HW5 автоматическим сохранением страниц."""

    def __init__(self, storage=None, **kwargs):

        super().__init__(**kwargs)

        self.storage = storage
        self.storage_errors = 0

        if self.storage is not None:
            self._install_storage()

    def _install_storage(self):
        """Добавляет сохранение после парсинга HTML."""

        original_parse = self.parser.parse_html

        async def parse_and_save(html, url):

            result = await original_parse(html, url)

            record = {
                "url": result.get("url", url),
                "title": result.get("title", ""),
                "text": result.get("text", ""),
                "links": result.get("links", []),
                "metadata": result.get("metadata", {}),
                "crawled_at": datetime.now(timezone.utc),
                "status_code": 200,
                "content_type": "text/html"
            }

            try:

                await self.storage.save(record)

            except Exception as error:

                self.storage_errors += 1

                logger.error(
                    "Ошибка сохранения страницы %s: %s",
                    url,
                    error
                )

            return result

        self.parser.parse_html = parse_and_save

    async def close(self):

        try:
            await super().close()

        finally:

            if self.storage is not None:
                await self.storage.close()

    def get_storage_stats(self):

        if self.storage is None:
            return {}

        if hasattr(self.storage, "get_stats"):
            stats = self.storage.get_stats()
        else:
            stats = {}

        stats["crawler_storage_errors"] = (
            self.storage_errors
        )

        return stats


# ============================================================
# 8. ТЕСТОВЫЕ ДАННЫЕ
# ============================================================

def create_test_record(number=1):

    return {
        "url": f"https://example.com/page/{number}",
        "title": f"Тестовая страница {number}",
        "text": "Текст страницы для проверки сохранения.",
        "links": [
            "https://example.com/about",
            "https://example.com/contact"
        ],
        "metadata": {
            "description": "Описание страницы",
            "keywords": "Python, crawler"
        },
        "crawled_at": datetime.now(timezone.utc),
        "status_code": 200,
        "content_type": "text/html"
    }


# ============================================================
# 9. ТЕСТ JSON
# ============================================================

async def test_json_storage():

    print("\n=== Тест JSONStorage ===")

    storage = JSONStorage(
        OUTPUT_DIR / "test_results.json"
    )

    await storage.save(create_test_record(1))
    await storage.save(create_test_record(2))

    await storage.close()

    records = await storage.read_all()

    assert len(records) == 2

    assert records[0]["url"] == (
        "https://example.com/page/1"
    )

    print("JSON: данные сохранены и прочитаны")
    print("Количество записей:", len(records))


# ============================================================
# 10. ТЕСТ CSV
# ============================================================

async def test_csv_storage():

    print("\n=== Тест CSVStorage ===")

    storage = CSVStorage(
        OUTPUT_DIR / "test_results.csv"
    )

    await storage.save(create_test_record(1))
    await storage.save(create_test_record(2))

    await storage.close()

    records = await storage.read_all()

    assert len(records) == 2

    assert records[0]["title"] == "Тестовая страница 1"

    print("CSV: данные сохранены и прочитаны")
    print("Количество записей:", len(records))


# ============================================================
# 11. ТЕСТ SQLITE
# ============================================================

async def test_sqlite_storage():

    print("\n=== Тест SQLiteStorage ===")

    storage = SQLiteStorage(
        OUTPUT_DIR / "test_results.db",
        batch_size=2
    )

    await storage.init_db()

    await storage.save(create_test_record(1))
    await storage.save(create_test_record(2))

    await storage.close()

    records = await storage.read_all()

    assert len(records) == 2

    assert records[0]["url"] == (
        "https://example.com/page/1"
    )

    print("SQLite: данные сохранены и прочитаны")
    print("Количество записей:", len(records))


# ============================================================
# 12. ТЕСТ ОШИБОК СОХРАНЕНИЯ
# ============================================================

class FailingStorage(RetryStorage):
    """Искусственно создаёт ошибку записи."""

    def __init__(self):
        super().__init__(max_retries=3)
        self.attempts = 0

    async def _save_once(self, data):

        self.attempts += 1

        raise OSError("Искусственная ошибка записи")

    async def save(self, data):
        return await self.save_with_retry(data)

    async def close(self):
        pass


async def test_storage_error():

    print("\n=== Тест обработки ошибок ===")

    storage = FailingStorage()

    try:

        await storage.save(create_test_record())

    except OSError:
        print("Ошибка сохранения обработана")

    assert storage.attempts == 3
    assert storage.failed_count == 1

    print("Количество попыток:", storage.attempts)
    print("Тест обработки ошибок пройден!")


# ============================================================
# 13. ЧТЕНИЕ СОХРАНЁННЫХ ДАННЫХ
# ============================================================

async def demonstrate_reading():

    print("\n=== Чтение сохранённых данных ===")

    json_storage = JSONStorage(
        OUTPUT_DIR / "crawler_results.json"
    )

    csv_storage = CSVStorage(
        OUTPUT_DIR / "crawler_results.csv"
    )

    sqlite_storage = SQLiteStorage(
        OUTPUT_DIR / "crawler.db"
    )

    json_records = await json_storage.read_all()
    csv_records = await csv_storage.read_all()
    db_records = await sqlite_storage.read_all()

    print("JSON:", len(json_records), "записей")
    print("CSV:", len(csv_records), "записей")
    print("SQLite:", len(db_records), "записей")

    if json_records:

        first = json_records[0]

        print("\nПример записи:")
        print("URL:", first["url"])
        print("Заголовок:", first["title"])
        print("Длина текста:", len(first["text"]))
        print("Количество ссылок:", len(first["links"]))


# ============================================================
# 14. ДЕМОНСТРАЦИЯ КРАУЛЕРА
# ============================================================

async def run_demo():

    print("\n=== Демонстрация AsyncCrawler HW6 ===")

    json_storage = JSONStorage(
        OUTPUT_DIR / "crawler_results.json"
    )

    csv_storage = CSVStorage(
        OUTPUT_DIR / "crawler_results.csv"
    )

    sqlite_storage = SQLiteStorage(
        OUTPUT_DIR / "crawler.db",
        batch_size=5
    )

    storage = MultiStorage([
        json_storage,
        csv_storage,
        sqlite_storage
    ])

    crawler = AsyncCrawler(
        storage=storage,
        max_concurrent=3,
        max_depth=0,
        max_per_domain=2,
        requests_per_second=2.0,
        per_domain=True,
        respect_robots=False,
        min_delay=0.5,
        jitter=0.1,
        user_agent="MyBot/1.0",
        connect_timeout=5,
        read_timeout=10,
        total_timeout=15,
        circuit_breaker_enabled=False
    )

    start_urls = [
        "https://example.com",
        "https://httpbin.org/html"
    ]

    try:

        results = await crawler.crawl(
            start_urls=start_urls,
            max_pages=2,
            same_domain_only=True
        )

        print("\n=== Результаты обхода ===")

        print(
            "Успешно обработано:",
            len(results)
        )

        print(
            "Ошибок загрузки:",
            getattr(crawler, "failed_requests", 0)
        )

        print(
            "Ошибок сохранения:",
            crawler.storage_errors
        )

        print("\n=== Статистика хранилищ ===")

        print(crawler.get_storage_stats())

    finally:

        await crawler.close()

    await demonstrate_reading()


# ============================================================
# 15. MAIN
# ============================================================

async def main():

    print("\n========== ТЕСТЫ HW6 ==========")

    await test_json_storage()

    await test_csv_storage()

    await test_sqlite_storage()

    await test_storage_error()

    print("\nВсе тесты завершены!")

    await run_demo()


if __name__ == "__main__":
    asyncio.run(main())
