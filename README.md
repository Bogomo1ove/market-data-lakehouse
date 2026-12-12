# Market Data Lakehouse

Учебный проект для загрузки дневных OHLCV-котировок AAPL, MSFT и NVDA из Twelve Data в S3-совместимое хранилище SeaweedFS.

## Текущее состояние

Основной поток: Twelve Data → Polars → Parquet с Zstd → SeaweedFS S3.
Первоначально загружается до 100 записей на инструмент. Последующие запуски повторно запрашивают данные начиная за 7 календарных дней до последней сохранённой даты. Новые записи заменяют старые по ключу `(symbol, datetime)`.

Основной pipeline пока обновляет только Parquet. Для Iceberg подготовлены скрипты первоначальной миграции и сверки. Изолированная проверка PyIceberg Upsert на SeaweedFS выполнена успешно; интеграция в pipeline — следующий этап.

## Локальный запуск

Команды выполняются из корня проекта. Требуются Python, Docker Compose и ключ Twelve Data.

```bash
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
cp .env.example .env
```

Заполните `.env`: `API_KEY`, `S3_ACCESS_KEY`, `S3_SECRET_KEY`, `S3_BUCKET`. Для локального S3 используются `http://localhost:8333` и регион `us-east-1` по умолчанию. Значения можно переопределить через `S3_ENDPOINT_URL` и `S3_REGION`.

```bash
docker compose up -d
.venv/bin/python -m app.ingestion.pipeline
```

Parquet сохраняется по ключам `processed/<SYMBOL>_1day.parquet`. SeaweedFS использует persistent volume. Команда `docker compose down -v` удаляет данные тома.

## Тесты

```bash
.venv/bin/python -m pytest -q
```

Unit-тесты подменяют API и S3; реальный ключ Twelve Data не требуется. Интеграционный тест по умолчанию пропускается.

```bash
.venv/bin/python -m pytest tests/integration/test_iceberg_upsert.py --run-integration -q -s
```

Интеграционный тест требует запущенный SeaweedFS, S3 credentials в `.env`, REST Catalog на `http://localhost:8181` и warehouse `s3://market-data-iceberg`. Он создаёт уникальную таблицу `market_data.ohlcv_upsert_test_<uuid>` и сохраняет её для анализа. При каждом запуске создаётся новая таблица; автоматического удаления нет. Основная таблица `market_data.ohlcv` не используется.

Проверяются первоначальная вставка, обновление, добавление записи, составной ключ, отсутствие дублей, повторный и пустой Upsert, snapshots и чтение предыдущего состояния.

Проверка 12 декабря 2026 года на PyIceberg 0.12.0 и PyArrow 26.0.0: после первоначальной вставки — один snapshot; после обновления со вставкой — четыре snapshots суммарно. Повторный и пустой Upsert не создают snapshots. Это наблюдение для текущего окружения, а не требование к числу снимков при каждом обновлении.

## Служебные скрипты

Скрипты запускаются явно через `python -m`; импорт не запускает операции с хранилищем.

```bash
.venv/bin/python -m scripts.check_s3_parquet
.venv/bin/python -m scripts.init_iceberg
.venv/bin/python -m scripts.migrate_parquet_to_iceberg
.venv/bin/python -m scripts.verify_iceberg
```

`check_s3_parquet` записывает тестовый объект в S3. `init_iceberg` создаёт namespace и основную таблицу при их отсутствии. Миграция предназначена только для первоначального переноса в пустую таблицу: повторно запускать её для уже перенесённых данных не нужно. `verify_iceberg` сравнивает текущие Parquet и Iceberg; после обновления только Parquet они могут отличаться.

## Ограничения и следующий этап

Поддерживается только интервал `1day`. Первоначальная загрузка ограничена `outputsize` и не учитывает `end_date`. Parquet целиком читается и перезаписывается в памяти. Полноценная проверка OHLCV, конкурентная запись и торговый календарь пока отсутствуют. Версии зависимостей не закреплены, Docker-образ использует `latest`.

Далее: выделить Iceberg storage layer и общие настройки каталога, затем адаптировать incremental pipeline к Upsert и добавить тесты ошибок и частичного выполнения. Исходные Parquet сохраняются до подтверждения новой реализации.
