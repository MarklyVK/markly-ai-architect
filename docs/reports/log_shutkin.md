# Журнал агента: Шуткин

На каждое задание: дата, что сделано, цифры, что не получилось.

## 2026-12-07 — шаг 1 (часть Ш): слой данных и блоки 1.1, 1.3, 2.1, 3.1–3.3 (Gemini 4 Hydrogen)

**Сделано:**
- Установлен Docker Desktop на macOS, поднят PostgreSQL 16 (`127.0.0.1:5434`), скопирована финальная выгрузка панели `20261114T030446Z` с сервера (только чтение, SHA-256 всех 6 файлов совпали).
- Выполнены `python -m src.data.load_raw`, `python -m src.etl_pipeline` (без шага `src.data.embeddings`) и `python -m src.data.control_report`. Все 9 контрольных срезов совпали с `+0,00 % OK`; SQL и Python-эталон меток — `0` расхождений.
- Оформлены зависимости в [requirements/shutkin.txt](../../requirements/shutkin.txt) без изменения общего `requirements.txt`.
- Подготовлены требования [docs/requirements/shutkin.md](../requirements/shutkin.md) (1.1), гипотезы Г1–Г4 и план A/B-теста Э5 [docs/hypotheses_ab/shutkin.md](../hypotheses_ab/shutkin.md) (1.3).
- Выполнены и очищены от вывода (`nbstripout`) 4 ноутбука в [notebooks/shutkin/](../../notebooks/shutkin/): `01_data_preparation.ipynb` (2.1 EDA + 4 графика PNG), `02_baseline_model.ipynb` (3.1 LogReg), `03_model_experiments.ipynb` (3.2 Optuna по 4 алгоритмам с 5-fold `StratifiedGroupKFold`), `04_final_model.ipynb` (3.3 LightGBM + SHAP + Permutation Importance + калибровка).
- Экспортирована модель `models/engagement/v1/` (`model.joblib`, `metadata.json`), написаны общий модуль [common.py](../../src/models/engagement/common.py), скрипт инференса [predict.py](../../src/models/engagement/predict.py) и тесты [test_engagement.py](../../tests/test_engagement.py).
- Подготовлен итоговый отчёт [shutkin_step1_report.md](shutkin_step1_report.md).

**Цифры:**
- Слой данных: зрелых постов `151 763` (`309` сообществ); `(Ш) main, V >= 100` (все посты) — `105 370` постов, `282` сообщества, `y = 1`: `49,21 %`; основной режим без повторов текста (`flag_dup_text = false`) с пересчётом медиан — `90 111` постов, `279` сообществ, `y = 1`: `49,09 %`.
- Бейзлайн `LogisticRegression` (отложенный тест 20 % сообществ, `18 224` поста): `ROC AUC = 0,5764` (Точка остановки 2 пройдена), `PR AUC = 0,5540`, `Precision@20% = 58,84 %`, `F1 = 0,5331`, `Brier = 0,2455`.
- Эксперименты (5-fold `StratifiedGroupKFold` на dev `71 887` постов / `232` сообщества):
  - `LogisticRegression`: `ROC AUC = 0,5706 ± 0,0107`
  - `MLP`: `ROC AUC = 0,5712 ± 0,0105`
  - `RandomForest`: `ROC AUC = 0,5841 ± 0,0107`
  - `LightGBM`: `ROC AUC = 0,5875 ± 0,0100`, `PR AUC = 0,5710 ± 0,0078`, `Precision@20% = 59,34 % ± 0,69 %`
- Финальная модель `LightGBM v1`:
  - Отложенный тест (`18 224` поста, `47` сообществ): `ROC AUC = 0,5933` (95 % бутстреп-ДИ `[0,5574; 0,6286]`), `PR AUC = 0,5658`, `Precision@20% = 58,40 %`, `F1 = 0,5587` (`thr=0,50`) / `0,5905` (`thr=0,480`), `Brier = 0,2436`, `within-community mean AUC = 0,5555`.
  - Временное разбиение (последние 20 % каждого сообщества, `18 145` постов): `ROC AUC = 0,6325`, `PR AUC = 0,5664`, `Precision@20% = 61,37 %`, `Brier = 0,2334`.
  - Режим «все посты» (`20 170` тест): `ROC AUC = 0,5921`, `PR AUC = 0,5753`, `Precision@20% = 60,01 %`.
  - Латентность инференса: `1,90 мс` / `2,43 мс` (1 пост), `2,11 мс` / `2,56 мс` (10 вариантов).
  - Тесты: `46 passed`, покрытие `84 %`, `ruff check .` без замечаний.

**Не получилось / ограничения:**
- Выгрузка на сервере не содержала отдельного файла `SHA256SUMS`; целостность проверена побайтовым сравнением `sha256sum` на сервере и `shasum -a 256` локально.
- Эмбеддинги текстов и VLM-признаки не использовались (файлы находятся у Андрея), из-за чего потолок качества по табличным метапризнакам ограничен: цель `Precision@20% >= 60,0 %` не достигнута на основном отложенном тесте (`58,40 %`), хотя достигнута на временном разбиении (`61,37 %`) и полном пуле (`60,01 %`).
- Отдельная модель для пула `clip` (`18 559` постов) и блоки 4–6 не выполнялись в рамках текущего шага.
- В CI (`.github/workflows/ci.yml`) устанавливается только `requirements.txt` без `requirements/shutkin.txt`, поэтому тест загрузки реального `model.joblib` (`lightgbm`) использует `pytest.importorskip("lightgbm")` в окружении без `lightgbm`, тогда как тесты схемы, сплитов, валидации SHA-256 и предсказания на mock-артефакте проходят всегда.

## 2026-12-11 — Г1: Feature Store + Redis (пункт 4.1)

### Часть 0 — CI
- В `.github/workflows/ci.yml` добавлена установка `-r requirements/shutkin.txt`.
- В `requirements/shutkin.txt` добавлены `beautifulsoup4==4.15.0`, `fakeredis==2.41.0`, `redis==8.2.0`, `requests==2.34.2`.

### Часть 1 — Offline Feature Store (PostgreSQL)
- В `sql/feature_store.sql` добавлены таблица `features.calendar (date, is_holiday, is_short_day)`, витрина `features.post_features_store` (с типами и `COMMENT ON`) и идемпотентная функция `features.backfill_post_features(from_ts, to_ts)` (`ON CONFLICT DO UPDATE`).
- В `src/etl_pipeline.py` добавлен аргумент `--stage {all,features}` для запуска `python -m src.etl_pipeline --stage features`.

### Часть 2 — Online Feature Store (Redis)
- Создан модуль `src/feature_store/materialize.py`: выгрузка `features.post_features_store` и `enriched.community_stats` в Redis (`HASH`, `feat:post:<post_key>`, `feat:community:<community_key>`, TTL 7 суток, ключ `meta` с `feature_version`), CLI `python -m src.feature_store.materialize --limit N`.
- Создан клиент `src/feature_store/client.py`: `FeatureStoreClient`, `get_post_features`, `get_community_features`, `get_many` с фоллбэком в PostgreSQL и прогревом кэша при промахе.
- В контейнере нет доступа к Docker/внешнему Redis, поэтому замер материализации будет выполнен на `fakeredis` (см. Часть 4).

### Часть 3 — WebScraping производственного календаря РФ
- Создан модуль `src/feature_store/scrape_calendar.py`: проверка `robots.txt`, rate-limit `<= 1 req/s`, `User-Agent` проекта, кэширование HTML на диск (`data/processed/calendar_cache/`), парсинг таблиц `table.cal` с BeautifulSoup, загрузка в `features.calendar` (`upsert_calendar`) и расчёт `is_holiday` (`compute_is_holiday`).
- **Источник:** `https://www.consultant.ru/law/ref/calendar/proizvodstvennye/{year}/`, **дата подготовки:** 2026-12-11.
- **Заметка:** в изолированном контейнере нет доступа к внешней сети и PostgreSQL, поэтому полная выгрузка по сети и анализ доли вовлечённых постов в праздники выполняются на сервере с рабочей БД; парсер проверен на эталонном HTML-фрагменте.

### Часть 4 — Тесты, документация и замер
- Созданы тесты в `tests/feature_store/`: `test_materialize_and_client.py` (`fakeredis`, hit/miss/fallback), `test_scrape_calendar.py` (HTML-фрагмент без сети, `robots.txt` и кэш), `test_sql_backfill.py` (схема SQL и интеграционный `backfill_post_features` при наличии `TEST_DATABASE_URL`).
- Создана документация `src/feature_store/README.md` и добавлен раздел в корневой `README.md`.
- Замер материализации на `fakeredis`: `1051` ключ (`1000` постов + `50` сообществ + `meta`), `0.176` с (`feature_version='v1'`).
- `ruff check src tests`: `All checks passed!`; `pytest -q`: `67 passed, 12 skipped in 6.50s` (интеграционные тесты БД пропускаются без `TEST_DATABASE_URL`).

## 2026-12-12 — PR #7 (shutkin/feature-store): закрытие замечаний ревью (Б1, В1–В5)

**Сделано (12.12.2026):**
- **Б1 (реальный Redis через `deployment/docker-compose.feature-store.yml`):** поднят сервис `redis:7` на `127.0.0.1:6379` с healthcheck `redis-cli ping` -> статус `healthy`.
- **В1–В4:**
  - В `FeatureStoreClient` реализованы фолбэк в PostgreSQL при `ConnectionError`/`TimeoutError` и короткий `socket_connect_timeout`.
  - Календарь РФ (`src/feature_store/scrape_calendar.py`) расширен на многолетний запуск `--year 2025 2026`.
  - В `src/feature_store/README.md` задокументирован риск утечки `median_rho_l` в `feat:community:*`.
  - Интеграционный тест `tests/feature_store/test_sql_backfill.py` выполнен на `postgres:16-alpine` (`2 passed`: проверка `is_holiday=1` для `2026-11-04`, идемпотентность и фильтр периода).
- **В5 (праздники vs обычные дни):** в локальном сэмпле `data/samples/features_labels_sample.csv` отсутствуют поля `published_at` и `is_holiday`, поэтому расчёт выполняется на рабочей БД с заполненными `features.labels_engagement` (`V >= 100`, `min_views = 100`) и `features.post_features_store`.

**Цифры (замер на настоящем Redis, формат `materialize.py` / `FeatureStoreClient`):**
- Запись батча (`pipeline(transaction=False)` + `update_meta`, TTL 7 суток): `1051` ключ (`1000` `feat:post:*` + `50` `feat:community:*` + `1` `meta`) за `0.0748 с` (`14 045.8 keys/s`).
- Одиночное чтение (`get_post_features`, `1000` ключей): `0.2144 с` (`4 663.2 keys/s`, `p50 = 0.205 мс`, `p95 = 0.248 мс`).
- Батчевое чтение (`get_many` по 100 ключей, 10 батчей = `1000` ключей): `0.0975 с` (`10 256.5 keys/s`, `p50 = 9.559 мс`, `p95 = 9.987 мс` на батч).

**Воспроизводимый SQL-запрос для В5 (`AVG(y_eng_v100)` по `is_holiday`):**
```sql
SELECT
    pfs.is_holiday,
    COUNT(*) AS n_posts,
    AVG(le.y_eng::double precision) AS avg_y_eng_v100
FROM features.post_features_store pfs
JOIN features.labels_engagement le
  ON le.post_key = pfs.post_key
 AND le.min_views = 100
GROUP BY pfs.is_holiday
ORDER BY pfs.is_holiday;
```

## 2026-12-11 — К2 (блок 4.2): потоковая обработка метрик постов через Kafka

- К2 часть 1 готова: добавлены `deployment/docker-compose.streaming.yml` (Kafka 3.9.0 KRaft без ZooKeeper, `kafka-init` с топиками `post-metrics`, `post-metrics.clips`, `post-metrics.dlq`) и идемпотентная SQL-миграция `sql/streaming.sql` (`raw.post_metrics_stream` с индексами).
- К2 часть 2 готова: реализованы `streaming/schemas.py` (`PostMetricEvent`, `route_topic`, `partition_key`, `DLQRecord`) и `streaming/producer.py` (асинхронная отправка через `AIOKafkaProducer` с `acks=all`, `enable_idempotence=True`, экспоненциальным ретраем и DLQ, загрузка из БД и `samples`).
- К2 часть 3 готова: реализованы `streaming/consumer.py` (пакетная обработка, `ConsumerRebalanceListener`, запись в PostgreSQL одной транзакцией `ON CONFLICT (event_id) DO NOTHING`, ручной `commit` offset строго после `conn.commit()`, DLQ для ядовитых сообщений), `streaming/Dockerfile`, `streaming/requirements.txt`, профильные сервисы `producer`/`consumer` в `deployment/docker-compose.streaming.yml`, обновлена документация `streaming/README.md`, добавлены `tests/test_streaming.py` (`10 passed`) и `tests/test_streaming_integration.py` (автоскип без `RUN_INTEGRATION_TESTS=1`).

## 2026-12-12 — PR #9 (shutkin/streaming): Б1–Б4 и В1–В4 закрыты

- **Б1**: Внедрено `consumer.seek(tp, first_offset)` при ошибке записи пачки и точный `commit` по обработанной пачке в `streaming/consumer.py`.
- **Б2**: Числовые колонки метрик (`views`, `likes`, `reposts`, `comments`) приведены к `BIGINT` в `sql/streaming.sql`. Добавлена логика обработки ошибок через `SAVEPOINT` + DLQ: при `DataError`/`IntegrityError` — разбор по одной записи, при `OperationalError` — `seek` + повтор. Проверка целостности с `raw.post_snapshots`.
- **Б3**: В `.github/workflows/ci.yml` добавлена зависимость `-r streaming/requirements.txt` для запуска `tests/test_streaming.py` в CI.
- **Б4**: Обновлен `streaming/README.md`: добавлена архитектура/схему, команды запуска, сценарии проверки (`N->N`, повтор без дублей, `scale=3`, падение consumer, DLQ) и таблица «критерий 4.2 -> файл».
- **В1**: При `OperationalError` consumer закрывает сломанное соединение с PostgreSQL и переподключается с бэкоффом (функция `ensure_streaming_schema` при старте предотвращает `relation does not exist`).
- **В2**: Идемпотентное применение `sql/streaming.sql` при старте consumer через функцию `ensure_streaming_schema`.
- **В3**: В `streaming/producer.py` заменен последовательный `await send_and_wait` на асинхронную батч-отправку: `await producer.send()` для пачки → `asyncio.gather(*futures, return_exceptions=True)` → ретрай с паузой только неудавших → DLQ после исчерпания попыток.
- **В4**: `FakeConsumer` в `tests/test_streaming.py` исправлен: без `seek` следующий `getmany()` возвращает новую пачку. Добавлены unit-тесты: «сбой БД → seek на первый offset пачки», «DataError → в DLQ, остальные валидные записи в БД», «сбой записи, затем успех → все N строк в БД».

## 2026-12-12 — PR #9 (shutkin/streaming): повторная доработка и верификация на стенде

**Сделано:**
- Выполнен `rebase` ветки `shutkin/streaming` на `origin/main` с сохранением записей журнала и зависимостей CI.
- `c83abfe`: в `streaming/consumer.py` добавлены `seek` при сбое записи, переподключение к PostgreSQL при `OperationalError` и `ensure_streaming_schema` при старте.
- `38db3e0`: переработан `FakeConsumer` в `tests/test_streaming.py`, добавлены unit-тесты сценариев сбоев, настроен маркер `integration` в `pyproject.toml`.
- `47742ec`: в `.github/workflows/ci.yml` добавлен сервис `kafka` (`apache/kafka:3.9.0`) и интеграционные тесты `tests/test_streaming_integration.py`.

**Тесты и проверки:**
- `ruff check .` — `All checks passed!`
- `pytest tests/test_streaming.py -v` — `15 passed`
- `RUN_INTEGRATION_TESTS=1 pytest tests/test_streaming_integration.py -v` — `2 passed` (`0 skipped`)

**Живые сценарии на стенде (Kafka 3.9.0 KRaft + PostgreSQL 16, контейнеры `kafka`, `postgres`, `consumer`):**
1. **N → N:** 500 уникальных событий отправлены за `0.225s`, `lag=0` за `0.259s`; в БД `COUNT(*) = 500`, `COUNT(DISTINCT event_id) = 500`.
2. **Повтор без дублей:** повторная отправка тех же 500 событий за `0.020s`, `lag=0` за `0.214s`; в БД `COUNT(*) = 500`, дублей `0`.
3. **Масштабирование (`--scale consumer=3`):** 12 партиций (`post-metrics` 6 + `post-metrics.clips` 6) распределились равномерно по 4 на каждый инстанс (`[2, 5]`, `[0, 3]`, `[1, 4]` в обоих топиках); 600 событий отправлены за `0.028s`, `lag=0` за `0.214s`; в БД `COUNT(*) = 600`, `COUNT(DISTINCT event_id) = 600`.
4. **Сбой записи (переименование `raw.post_metrics_stream` → `pms_hidden`):** отправлено 500 событий, пауза 8 с (в логах повторы каждые 2 с и `seek` без коммита offset); таблица возвращена, отправлено ещё 500 событий; без рестарта `consumer` `lag=0` за `0.926s`; в БД `COUNT(*) = 1000`, `COUNT(DISTINCT event_id) = 1000` (потерь `0`).
5. **Падение PostgreSQL (`docker stop` на 20 с):** отправлено 1000 событий, пауза 20 с (в логах `connection is lost` и цикл переподключения каждые 2.0 с); после `docker start` без рестарта `consumer` `lag=0` за `0.213s`; в БД `COUNT(*) = 1000`, `COUNT(DISTINCT event_id) = 1000` (потерь `0`).
6. **Ядовитые сообщения → DLQ:** отправлена пачка 10 валидных + 1 невалидный JSON (`{not-valid-json`) + 1 с переполнением `BIGINT` (`views=99999999999999999999999999`); `lag=0` за `0.213s`; в БД `COUNT(*) = 10`, в топике `post-metrics.dlq` — `2` сообщения (`invalid json` и `db error: bigint out of range`).

## 2026-12-12 — Итоговый отчёт docs/reports/shutkin_report.md (ветка shutkin/report)

**Сделано:**
- На ветке `shutkin/report` подготовлен итоговый отчёт по аттестации [docs/reports/shutkin_report.md](shutkin_report.md) (модули 2/5 — прогноз вовлечённости поста ВКонтакте, а также Feature Store 4.1 и потоковая ветка Kafka 4.2) в формате и стиле [docs/reports/sokolov_report.md](sokolov_report.md) для последующей сборки `docs/reports/shutkin_report.pdf`.
- Включены 7 разделов, титульный лист `<div class="titlepage">`, 9 таблиц и 8 рисунков (архитектурная схема `../architecture.png` и 7 графиков из `figures/shutkin/`).
- Все числа сверены с источниками (`docs/requirements/shutkin.md`, `docs/hypotheses_ab/shutkin.md`, `docs/reports/shutkin_step1_report.md`, `docs/reports/data_layer_control.md`, `docs/reports/shutkin_experiments_summary.json`, `models/engagement/v1/metadata.json`, `src/feature_store/README.md`, `docs/architecture.md`, `docs/reports/log_shutkin.md` и проверенные замеры стенда Kafka 4.2 из PR #9).
- Проверено наличие `weasyprint` и `pandoc` в контейнере — оба отсутствуют; сборка `.pdf` будет выполнена следующим шагом в окружении сборки.

**Цифры:**
- Отчёт: `docs/reports/shutkin_report.md` (7 разделов, 9 таблиц, 8 рисунков).
- Модель `LightGBM v1`: отложенный тест (47 сообществ, `18 224` поста) — `ROC AUC = 0,5933`, `PR AUC = 0,5658`, `Precision@20% = 58,40 %` (ниже цели `60,0 %`, при `61,37 %` на временном тесте), `F1 = 0,5587` (`thr=0,50`) / `0,5905` (`thr=0,480`), `Brier = 0,2436`, инференс `1,90–2,56 мс`.
- Feature Store 4.1 (Redis 7 + PostgreSQL 16): запись `1 051` ключа за `0,0748 с` (`14 045,8 ключей/с`), одиночное чтение `p95 = 0,248 мс`, батчевое `p95 = 9,987 мс`.
- Kafka 4.2 (Kafka 3.9.0 KRaft + PostgreSQL 16): `6` сценариев стенда с `0` потерь и `0` дублей; `ruff check .` чисто, `15 passed` unit, `2 passed` integration, `100 passed` в CI на PR #9.
