# src/feature_store — Feature Store (Offline PG + Online Redis + Календарь РФ)

Реализация пункта **4.1** итоговой аттестации: единое хранилище признаков для задачи вовлечённости поста (`L/V`) и статистики сообществ.

## Архитектура

1. **Offline (PostgreSQL):**
   - `features.calendar (date, is_holiday, is_short_day)` — производственный календарь РФ.
   - `features.post_features_store` — витрина ключевых признаков до публикации (`modality`, `text_len`, `has_link`, `publish_hour`, `publish_dow`, `is_weekend`, `is_holiday`, `is_short_day`, `size_bucket`, `log_members`, `hours_since_prev_post`, `n_posts_prev_7d`, `feature_version`) с `COMMENT ON`.
   - `features.backfill_post_features(from_ts, to_ts)` — идемпотентный пересчёт/заполнение витрины за период (`ON CONFLICT (post_key) DO UPDATE`).
2. **Online (Redis):**
   - `feat:post:<post_key>` (`HASH`, TTL 7 суток) — признаки поста.
   - `feat:community:<community_key>` (`HASH`, TTL 7 суток) — статистика сообщества из `enriched.community_stats`.
     **Важно (утечка таргета):** поле `median_rho_l` — медиана `L/V` сообщества по всему периоду; допустимо для онлайн-подсказки по новым постам, но является прямой утечкой таргета при офлайн-обучении/оценке.
   - `meta` (`HASH`) — `feature_version`, счётчики ключей и `updated_at`.
3. **Обогащение (WebScraping):**
   - `scrape_calendar.py` — загрузка производственного календаря РФ с публичного источника с проверкой `robots.txt`, rate-limit `<= 1 req/s`, `User-Agent` проекта и дисковым кэшем в `data/processed/calendar_cache/`.

## Запуск online-части (Redis + материализация)

```bash
# 1. Поднять Redis (порт 127.0.0.1:6379)
docker compose -f deployment/docker-compose.feature-store.yml up -d

# 2. Загрузить производственный календарь РФ в features.calendar
python -m src.feature_store.scrape_calendar --year 2025 2026

# 3. Пересчитать витрину offline-признаков и меток (PostgreSQL)
python -m src.etl_pipeline --stage features

# 4. Материализовать признаки из PostgreSQL в Redis
python -m src.feature_store.materialize --limit 1000
```

## Команды (справочно)

```bash
# 1. Offline ETL витрины признаков и меток
python -m src.etl_pipeline --stage features

# 2. Веб-скрейпинг производственного календаря РФ в features.calendar
python -m src.feature_store.scrape_calendar --year 2025 2026

# 3. Материализация offline -> online Redis
python -m src.feature_store.materialize --limit 1000
```

## Python API

```python
from src.feature_store import get_post_features, get_community_features, get_many

post_feats = get_post_features("-100_1")
comm_feats = get_community_features("100")
batch = get_many(["-100_1", "-100_2"])
```

При промахе в Redis клиент автоматически делает фоллбэк в PostgreSQL и прогревает кэш с TTL 7 суток.
