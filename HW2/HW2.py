
import asyncio
import logging
import time
from urllib.parse import urljoin, urlparse

from bs4 import BeautifulSoup

from HW1.HW1 import AsyncCrawler


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)


class HTMLParser:
    """Парсер HTML, извлекающий структурированные данные."""

    def _empty_result(self, url: str) -> dict:
        """Создаёт пустой результат с одинаковой структурой."""
        return {
            "url": url,
            "title": "",
            "text": "",
            "links": [],
            "metadata": {
                "title": "",
                "description": "",
                "keywords": ""
            },
            "images": [],
            "headings": {
                "h1": [],
                "h2": [],
                "h3": []
            },
            "tables": [],
            "lists": []
        }

    async def parse_html(self, html: str, url: str) -> dict:
        """Разбирает HTML и извлекает данные страницы."""
        result = self._empty_result(url)

        if not isinstance(html, str):
            logging.warning(
                "HTML должен быть строкой. URL: %s",
                url
            )
            return result

        try:
            soup = BeautifulSoup(html, "lxml")
        except Exception:
            logging.exception(
                "Не удалось разобрать HTML. URL: %s",
                url
            )
            return result

        # Извлекаем заголовок страницы.
        try:
            if soup.title:
                result["title"] = soup.title.get_text(
                    " ",
                    strip=True
                )
        except Exception:
            logging.exception(
                "Ошибка при извлечении title. URL: %s",
                url
            )

        # Извлекаем текст страницы.
        try:
            result["text"] = self.extract_text(soup)
        except Exception:
            logging.exception(
                "Ошибка при извлечении текста. URL: %s",
                url
            )

        # Извлекаем ссылки.
        try:
            result["links"] = self.extract_links(soup, url)
        except Exception:
            logging.exception(
                "Ошибка при извлечении ссылок. URL: %s",
                url
            )

        # Извлекаем метаданные.
        try:
            result["metadata"] = self.extract_metadata(soup)
        except Exception:
            logging.exception(
                "Ошибка при извлечении метаданных. URL: %s",
                url
            )

        # Извлекаем изображения.
        try:
            result["images"] = self.extract_images(soup, url)
        except Exception:
            logging.exception(
                "Ошибка при извлечении изображений. URL: %s",
                url
            )

        # Извлекаем заголовки h1, h2, h3.
        try:
            result["headings"] = self.extract_headings(soup)
        except Exception:
            logging.exception(
                "Ошибка при извлечении заголовков. URL: %s",
                url
            )

        # Извлекаем таблицы.
        try:
            result["tables"] = self.extract_tables(soup)
        except Exception:
            logging.exception(
                "Ошибка при извлечении таблиц. URL: %s",
                url
            )

        # Извлекаем списки.
        try:
            result["lists"] = self.extract_lists(soup)
        except Exception:
            logging.exception(
                "Ошибка при извлечении списков. URL: %s",
                url
            )

        return result

    def is_valid_url(self, url: str) -> bool:
        """Проверяет, является ли URL допустимым HTTP(S)-адресом."""
        if not isinstance(url, str) or not url.strip():
            return False

        try:
            parsed_url = urlparse(url.strip())

            if parsed_url.scheme not in ("http", "https"):
                return False

            if not parsed_url.netloc or not parsed_url.hostname:
                return False

            # Дополнительно проверяем корректность порта.
            _ = parsed_url.port

            return True

        except ValueError:
            return False

    def extract_links(
        self,
        soup: BeautifulSoup,
        base_url: str,
        same_domain_only: bool = False
    ) -> list[str]:
        """Извлекает ссылки и преобразует относительные URL в абсолютные."""
        links = []
        base_domain = urlparse(base_url).hostname

        for link in soup.find_all("a", href=True):
            href = link["href"].strip()

            if not href:
                continue

            absolute_url = urljoin(base_url, href)

            if not self.is_valid_url(absolute_url):
                logging.warning(
                    "Пропущен некорректный URL: %s",
                    href
                )
                continue

            link_domain = urlparse(absolute_url).hostname

            if same_domain_only:
                if not base_domain or not link_domain:
                    continue

                if link_domain.lower() != base_domain.lower():
                    continue

            links.append(absolute_url)

        return links

    def extract_text(
        self,
        soup: BeautifulSoup,
        selector: str = None
    ) -> str:
        """Извлекает весь текст или текст выбранного элемента."""
        if selector:
            element = soup.select_one(selector)

            if element:
                return element.get_text(" ", strip=True)

            return ""

        return soup.get_text(" ", strip=True)

    def extract_metadata(self, soup: BeautifulSoup) -> dict:
        """Извлекает title, description и keywords."""
        title = ""

        if soup.title:
            title = soup.title.get_text(" ", strip=True)

        description_tag = soup.find(
            "meta",
            attrs={"name": "description"}
        )

        keywords_tag = soup.find(
            "meta",
            attrs={"name": "keywords"}
        )

        description = ""
        keywords = ""

        if description_tag:
            description = description_tag.get("content", "")

        if keywords_tag:
            keywords = keywords_tag.get("content", "")

        return {
            "title": title,
            "description": description,
            "keywords": keywords
        }

    def extract_images(
        self,
        soup: BeautifulSoup,
        base_url: str
    ) -> list[dict]:
        """Извлекает изображения с атрибутами src и alt."""
        images = []

        for image in soup.find_all("img", src=True):
            src = image["src"].strip()

            if not src:
                continue

            absolute_src = urljoin(base_url, src)

            images.append({
                "src": absolute_src,
                "alt": image.get("alt", "")
            })

        return images

    def extract_headings(self, soup: BeautifulSoup) -> dict:
        """Извлекает заголовки h1, h2 и h3."""
        headings = {}

        for tag in ["h1", "h2", "h3"]:
            elements = soup.find_all(tag)

            headings[tag] = [
                element.get_text(" ", strip=True)
                for element in elements
            ]

        return headings

    def extract_tables(self, soup: BeautifulSoup) -> list[dict]:
        """Извлекает содержимое HTML-таблиц."""
        tables = []

        for table in soup.find_all("table"):
            rows = []

            for row in table.find_all("tr"):
                cells = row.find_all(["th", "td"])

                row_data = [
                    cell.get_text(" ", strip=True)
                    for cell in cells
                ]

                if row_data:
                    rows.append(row_data)

            tables.append({
                "rows": rows
            })

        return tables

    def extract_lists(self, soup: BeautifulSoup) -> list[dict]:
        """Извлекает элементы маркированных и нумерованных списков."""
        lists = []

        for list_tag in soup.find_all(["ul", "ol"]):
            items = [
                item.get_text(" ", strip=True)
                for item in list_tag.find_all(
                    "li",
                    recursive=False
                )
            ]

            lists.append({
                "type": list_tag.name,
                "items": items
            })

        return lists


class ParsingCrawler(AsyncCrawler):
    """Краулер, который загружает страницы и разбирает их HTML."""

    def __init__(self, max_concurrent: int = 10):
        super().__init__(max_concurrent)
        self.parser = HTMLParser()

    async def fetch_and_parse(self, url: str) -> dict:
        """Загружает страницу и возвращает извлечённые данные."""
        try:
            html = await self.fetch_url(url)

            if html is None:
                logging.warning(
                    "Не удалось загрузить страницу: %s",
                    url
                )
                return self.parser._empty_result(url)

            return await self.parser.parse_html(html, url)

        except Exception:
            logging.exception(
                "Ошибка при загрузке или обработке страницы: %s",
                url
            )
            return self.parser._empty_result(url)


async def main() -> None:
    parser = HTMLParser()

    # 1. Проверяем валидацию URL.
    test_urls = [
        "https://example.com/about",
        "http://example.org",
        "javascript:void(0)",
        "mailto:test@example.com",
        "",
        "https:///about"
    ]

    print("=== Проверка валидации URL ===")

    for url in test_urls:
        print(repr(url), "->", parser.is_valid_url(url))

    # 2. Проверяем парсинг корректного HTML.
    valid_html = """
    <html>
        <head>
            <title>Тестовая страница</title>
            <meta name="description" content="Описание страницы">
            <meta name="keywords" content="Python, HTML, парсер">
        </head>
        <body>
            <h1>Главный заголовок</h1>
            <h2>Первый раздел</h2>
            <p>Это текст для проверки парсера.</p>

            <a href="/about">О нас</a>
            <a href="https://example.org">Внешний сайт</a>
            <a href="javascript:void(0)">Кнопка</a>
            <a href="">Пустая ссылка</a>
            <a href="mailto:test@example.com">Написать</a>

            <img src="/images/photo.jpg" alt="Тестовое фото">

            <ul>
                <li>Первый пункт</li>
                <li>Второй пункт</li>
            </ul>

            <ol>
                <li>Первый шаг</li>
                <li>Второй шаг</li>
            </ol>

            <table>
                <tr>
                    <th>Имя</th>
                    <th>Возраст</th>
                </tr>
                <tr>
                    <td>Анна</td>
                    <td>25</td>
                </tr>
            </table>
        </body>
    </html>
    """

    base_url = "https://example.com/catalog/page.html"

    valid_result = await parser.parse_html(valid_html, base_url)

    print("\n=== Проверка корректного HTML ===")
    print("URL:", valid_result["url"])
    print("Заголовок:", valid_result["title"])
    print("Метаданные:", valid_result["metadata"])
    print("Текст:", valid_result["text"])
    print("Ссылки:", valid_result["links"])
    print("Изображения:", valid_result["images"])
    print("Заголовки:", valid_result["headings"])
    print("Таблицы:", valid_result["tables"])
    print("Списки:", valid_result["lists"])

    # 3. Проверяем извлечение только внутренних ссылок.
    soup = BeautifulSoup(valid_html, "lxml")

    all_links = parser.extract_links(soup, base_url)

    internal_links = parser.extract_links(
        soup,
        base_url,
        same_domain_only=True
    )

    print("\n=== Проверка фильтрации ссылок ===")
    print("Все допустимые ссылки:", all_links)
    print("Количество ссылок:", len(all_links))
    print("Внутренние ссылки:", internal_links)
    print("Количество внутренних ссылок:", len(internal_links))

    # 4. Проверяем извлечение текста по CSS-селектору.
    selected_text = parser.extract_text(soup, "h1")

    print("\n=== Проверка CSS-селектора ===")
    print("Текст из h1:", selected_text)

    # 5. Проверяем повреждённый HTML.
    broken_html = """
    <html>
        <head>
            <title>Моя страница</title>
        </head>
        <body>
            <h1>Привет
            <p>Текст без закрывающего тега.
            <a href="/about">О нас
        </body>
    </html>
    """

    print("\n=== Проверка повреждённого HTML ===")

    broken_result = await parser.parse_html(
        broken_html,
        "https://example.com/test"
    )

    print("Заголовок:", broken_result["title"])
    print("Текст:", broken_result["text"])
    print("Ссылки:", broken_result["links"])
    print("Заголовки:", broken_result["headings"])

    # 6. Проверяем пустой HTML.
    print("\n=== Проверка пустого HTML ===")

    empty_result = await parser.parse_html(
        "",
        "https://example.com/empty"
    )

    print("Заголовок:", empty_result["title"])
    print("Текст:", empty_result["text"])
    print("Метаданные:", empty_result["metadata"])
    print("Ссылки:", empty_result["links"])
    print("Изображения:", empty_result["images"])
    print("Заголовки:", empty_result["headings"])
    print("Таблицы:", empty_result["tables"])
    print("Списки:", empty_result["lists"])

    # 7. Загружаем и парсим несколько настоящих страниц.
    urls = [
        "https://example.com",
        "https://www.python.org",
        "https://httpbin.org/html"
    ]

    crawler = ParsingCrawler(max_concurrent=2)

    try:
        print("\n=== Загрузка и парсинг страниц ===")

        start_time = time.perf_counter()

        results = await asyncio.gather(
            *(crawler.fetch_and_parse(url) for url in urls)
        )

        elapsed_time = time.perf_counter() - start_time

        # 8. Выводим статистику по каждой странице.
        successful = 0

        for result in results:
            page_stats = {
                "url": result["url"],
                "title": result["title"],
                "text_length": len(result["text"]),
                "links_count": len(result["links"]),
                "links": result["links"],
                "images_count": len(result["images"])
            }

            if result["title"] or result["text"]:
                successful += 1

            print("\n--- Результат страницы ---")
            print("URL:", page_stats["url"])
            print("Заголовок:", page_stats["title"])
            print("Длина текста:", page_stats["text_length"])
            print("Количество ссылок:", page_stats["links_count"])
            print("Ссылки:", page_stats["links"])
            print("Количество изображений:", page_stats["images_count"])

        print("\n=== Итоговая статистика ===")
        print("Всего страниц:", len(urls))
        print("Страниц с полученными данными:", successful)
        print(f"Общее время загрузки и парсинга: {elapsed_time:.2f} секунд")

    finally:
        await crawler.close()


if __name__ == "__main__":
    asyncio.run(main())