# streaming — collector

Сбор метрик постов и сообществ: Kafka producer и consumer (группа; offset фиксируется после записи в БД).

## Архитектура / Schema

`producer` → Kafka топики `post-metrics` / `post-metrics.clips` (ключ: `community_key`) → `consumer group` (metrics-writer) → PostgreSQL `raw.post_metrics_stream` + DLQ топик `post-metrics.dlq`.

| Компонент | Описание |
|---|---|
| **Producer** | Асинхронная пакетная отправка событий в Kafka (`producer.send()` + `asyncio.gather`) с ретраями и DLQ при исчерпании попыток |
| **Kafka** | Топики: `post-metrics` (6 partitions), `post-metrics.clips` (6 partitions), `post-metrics.dlq` (3 partitions) |
| **Consumer group** | `metrics-writer`, `enable_auto_commit=False`, вручную `commit` после успешной записи в БД |
| **PostgreSQL** | Таблица `raw.post_metrics_stream` (views/likes/reposts/comments — `BIGINT`, event_id UNIQUE, ON CONFLICT DO NOTHING) |
| **DLQ** | Сообщения с ошибками валидации или записываемые в `post-metrics.dlq` с описанием ошибки |

## Команды запуска

Локальный запуск модулей (при доступных брокере и БД на хосте):

```bash
# Запуск producer (отправка данных из data/samples/features_labels_sample.csv)
python -m streaming.producer --source samples --batch-size 100

# Запуск consumer (потребление метрик и запись в PostgreSQL)
python -m streaming.consumer --max-records 200 --timeout-ms 1000
```

## Запуск стенда

Все команды выполняются из корня репозитория.

### Подготовка окружения

Если локальный файл `.env` ещё не создан, скопируйте шаблон и заполните переменные (для БД, портов и образов из `deployment/docker-compose.yml`):

```bash
cp .env.example .env
```

### Подъём стенда и проверка состояния

Запуск PostgreSQL, Kafka (KRaft), инициализации топиков и одного экземпляра `consumer`:

```bash
docker compose --env-file .env -f deployment/docker-compose.yml -f deployment/docker-compose.streaming.yml --profile streaming up -d --build postgres kafka kafka-init consumer
```

Для проверки горизонтального масштабирования можно поднять несколько обработчиков в одной группе `metrics-writer`:

```bash
docker compose --env-file .env -f deployment/docker-compose.yml -f deployment/docker-compose.streaming.yml --profile streaming up -d --scale consumer=3 consumer
```

Проверка статуса контейнеров и журналов `consumer`:

```bash
docker compose --env-file .env -f deployment/docker-compose.yml -f deployment/docker-compose.streaming.yml --profile streaming ps
docker compose --env-file .env -f deployment/docker-compose.yml -f deployment/docker-compose.streaming.yml --profile streaming logs -f consumer
```

### Отправка тестовых событий

Запуск `producer` внутри контейнера (читает `data/samples/features_labels_sample.csv` и отправляет события в `kafka:9092`):

```bash
docker compose --env-file .env -f deployment/docker-compose.yml -f deployment/docker-compose.streaming.yml --profile streaming run --rm producer
```

При необходимости запуск `producer` с хоста через внешний порт Kafka (`localhost:29092`):

```bash
python -m streaming.producer --source samples --bootstrap-servers localhost:29092 --batch-size 100
```

### Проверка отставания потребителей (consumer lag)

```bash
docker compose --env-file .env -f deployment/docker-compose.yml -f deployment/docker-compose.streaming.yml --profile streaming exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --group metrics-writer --describe
```

После обработки всей пачки событий значение в колонке `LAG` по всем партициям должно быть равно `0`.

### Проверка записей в PostgreSQL

Учётные данные `POSTGRES_USER` и `POSTGRES_DB` передаются в контейнер `postgres` из `.env`:

```bash
docker compose --env-file .env -f deployment/docker-compose.yml -f deployment/docker-compose.streaming.yml --profile streaming exec postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "SELECT COUNT(*) AS total, COUNT(DISTINCT event_id) AS unique_events FROM raw.post_metrics_stream;"'
```

### Остановка стенда

Остановка контейнеров с сохранением томов БД и Kafka:

```bash
docker compose --env-file .env -f deployment/docker-compose.yml -f deployment/docker-compose.streaming.yml --profile streaming down
```

Остановка с полной очисткой томов PostgreSQL и Kafka:

Внимание: флаг -v удаляет тома с данными стенда (markly_attest_*); для обычной остановки — без -v.

```bash
docker compose --env-file .env -f deployment/docker-compose.yml -f deployment/docker-compose.streaming.yml --profile streaming down -v
```

## Сценарии проверки

| Сценарий | Ожидаемый результат |
|---|---|
| **N->N** | Отправка N событий → ровно N строк в `raw.post_metrics_stream`, повторная отправка — без дублей (ON CONFLICT DO NOTHING) |
| **Повтор без дублей** | Две идентичные пачки событий записаны один раз, event_id гарантирует уникальность |
| **scale=3** | 3 consumer-инstance с одним group_id, партиции распределяются, никаких конфликтов offset |
| **Падение consumer** | При аварийном завершении offset неcommit → при перезапуске consumer дозаписывает с начала незакоммиченной пачки (seek) |
| **DLQ** | Ядовитые сообщения (bad JSON, validation error) уходят в `post-metrics.dlq`, валидные продолжают писаться в БД |

## Результаты проверки на стенде (12.12.2026, Kafka 3.9.0 KRaft + PostgreSQL 16)

### Автоматические проверки
- `ruff check .` — `All checks passed!`
- `pytest tests/test_streaming.py -v` — `15 passed` (unit-тесты, включая `seek`, `DataError` → `SAVEPOINT` → DLQ, `OperationalError` → reconnect, `ensure_streaming_schema`)
- `RUN_INTEGRATION_TESTS=1 pytest tests/test_streaming_integration.py -v` — `2 passed` (`0 skipped`)

### Живые сценарии стенда (контейнеры `kafka`, `postgres`, `consumer`)
1. **N → N:** 500 уникальных событий отправлены за `0.225s`, `lag=0` за `0.259s`; в БД `COUNT(*) = 500`, `COUNT(DISTINCT event_id) = 500`.
2. **Повтор без дублей:** повторная отправка тех же 500 событий за `0.020s`, `lag=0` за `0.214s`; в БД `COUNT(*) = 500`, дублей `0`.
3. **Масштабирование (`--scale consumer=3`):** 12 партиций (`post-metrics` 6 + `post-metrics.clips` 6) распределились равномерно по 4 на каждый инстанс (`[2, 5]`, `[0, 3]`, `[1, 4]` в обоих топиках); 600 событий отправлены за `0.028s`, `lag=0` за `0.214s`; в БД `COUNT(*) = 600`, `COUNT(DISTINCT event_id) = 600`.
4. **Сбой записи (переименование таблицы `raw.post_metrics_stream` → `pms_hidden`):** отправлено 500 событий, выдержано 8 с (в логах повторы каждые 2 с и `seek` без коммита offset); таблица возвращена, отправлено ещё 500 событий; без рестарта `consumer` `lag=0` за `0.926s`; в БД `COUNT(*) = 1000`, `COUNT(DISTINCT event_id) = 1000` (потерь `0`).
5. **Падение PostgreSQL (`docker stop` на 20 с):** отправлено 1000 событий, пауза 20 с (в логах `connection is lost` и цикл переподключения каждые 2.0 с); после `docker start` без рестарта `consumer` `lag=0` за `0.213s`; в БД `COUNT(*) = 1000`, `COUNT(DISTINCT event_id) = 1000` (потерь `0`).
6. **Ядовитые сообщения → DLQ:** отправлена пачка 10 валидных + 1 невалидный JSON (`{not-valid-json`) + 1 с переполнением `BIGINT` (`views=99999999999999999999999999`); `lag=0` за `0.213s`; в БД `COUNT(*) = 10`, в топике `post-metrics.dlq` — `2` сообщения (`invalid json` и `db error: bigint out of range`).

## Таблица «критерий 4.2 -> файл»

| Критерий | Файл/коммит |
|---|---|
| seek/commit per-batch + reconnect | `streaming/consumer.py` — `process_batch` с `consumer.seek`, `await consumer.commit(offsets)` и переподключением при `OperationalError` |
| SAVEPOINT + DLQ + BIGINT + миграция при старте | `sql/streaming.sql`, `streaming/consumer.py` — `BIGINT` колонки, `SAVEPOINT` rollback для `DataError`, `ensure_streaming_schema` |
| CI integration | `.github/workflows/ci.yml` — `-r streaming/requirements.txt`, сервис `kafka` (`apache/kafka:3.9.0`), интеграционные тесты |
| async batch producer | `streaming/producer.py` — `send_batch_with_retry` с `asyncio.gather` |
| В1–В4 (rollback/autostart/batch/producer/tests) | `streaming/consumer.py`, `streaming/producer.py`, `tests/test_streaming.py`, `tests/test_streaming_integration.py` |

