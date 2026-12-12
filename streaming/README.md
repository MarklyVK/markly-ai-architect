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

```bash
# Запуск producer (отправка sample-данных)
python -m streaming.producer --source samples --batch-size 100

# Запуск consumer (потребление метрик)
python -m streaming.consumer --max-records 200 --timeout-ms 1000
```

## Сценарии проверки

| Сценарий | Ожидаемый результат |
|---|---|
| **N->N** | Отправка N событий → ровно N строк в `raw.post_metrics_stream`, повторная отправка — без дублей (ON CONFLICT DO NOTHING) |
| **Повтор без дублей** | Две идентичные пачки событий записаны один раз, event_id гарантирует уникальность |
| **scale=3** | 3 consumer-инstance с одним group_id, партиции распределяются, никаких конфликтов offset |
| **Падение consumer** | При аварийном завершении offset неcommit → при перезапуске consumer дозаписывает с начала незакоммиченной пачки (seek) |
| **DLQ** | Ядовитые сообщения (bad JSON, validation error) уходят в `post-metrics.dlq`, валидные продолжают писаться в БД |

## Таблица «критерий 4.2 -> файл»

| Критерий | Файл/коммит |
|---|---|
| seek/commit per-batch | `streaming/consumer.py` — `process_batch` с `consumer.seek` и `await consumer.commit(offsets)` |
| SAVEPOINT + DLQ + BIGINT | `sql/streaming.sql` — `BIGINT` колонки + `SAVEPOINT` rollback для `DataError` |
| CI integration | `.github/workflows/ci.yml` — `-r streaming/requirements.txt` |
| async batch producer | `streaming/producer.py` — `send_batch_with_retry` с `asyncio.gather` |
| В1–В4 (rollback/autostart/batch/producer/tests) | `streaming/consumer.py`, `streaming/producer.py`, `tests/test_streaming.py` |

