# AdvancedCrawler — HW7

## Установка зависимостей

В активированном виртуальном окружении проекта:

```bash
pip install aiohttp beautifulsoup4 lxml aiofiles aiosqlite pyyaml
```

`pyyaml` нужен только для YAML-конфигурации. JSON работает без него.

## Запуск

Из корня проекта:

```bash
python HW7/HW7.py --config config.json
```

Переопределить стартовые URL и параметры командной строки:

```bash
python HW7/HW7.py --urls https://example.com https://python.org --max-pages 100 --max-depth 2 --rate-limit 2 --respect-robots --output results.json
```

Проверить sitemap и статистику:

```bash
python HW7/HW7.py --test
```

Запустить локальный тест производительности на 100, 500 и 1000 страницах:

```bash
python HW7/HW7.py --benchmark
```

## Конфигурация

`config.json` содержит секции:

- `crawler` — конкурентность, rate limit, robots.txt, тайм-ауты и Circuit Breaker;
- `crawl` — стартовые URL, max_pages, глубина, доменное ограничение и фильтры;
- `sitemap` — автоматическое использование `/sitemap.xml` или явный список sitemap URL;
- `storage` — форматы JSON/CSV/SQLite;
- `logging` — уровень, файл и параметры ротации;
- `output` — имена JSON- и HTML-отчётов.

CLI-параметры имеют приоритет над значениями из конфигурационного файла.

## Результаты

После обхода создаются:

- `crawler_data/pages.json`, `crawler_data/pages.csv`, `crawler_data/pages.db` — страницы в хранилищах HW6;
- `results.json` — страницы, ошибки и итоговая статистика;
- `report.html` — HTML-отчёт с KPI, распределением HTTP-статусов и топом доменов;
- `logs/crawler.log` — ротируемый лог.

## Основные API

```python
from HW7.HW7 import AdvancedCrawler

async def run():
    crawler = AdvancedCrawler.from_config("config.json")
    try:
        await crawler.crawl()
        stats = crawler.get_stats()
        print(stats)
        crawler.export_to_json("results.json")
        crawler.export_to_html_report("report.html")
    finally:
        await crawler.close()
```

`SitemapParser.fetch_sitemap(url)` возвращает URL из обычного sitemap и рекурсивно обходит sitemap index. `CrawlerStats.get_stats()` возвращает количество страниц, успешных/неудачных страниц, среднюю скорость, HTTP-статусы, топ доменов и время работы.

## Примечание по тесту производительности

`--benchmark` поднимает локальный HTTP-сервер и сравнивает асинхронный краулер с последовательными запросами `urllib` для 100, 500 и 1000 страниц. Это воспроизводимый технический тест на текущем компьютере, а не универсальная оценка скорости на произвольных сайтах. Пиковая память измеряется через `tracemalloc`.
