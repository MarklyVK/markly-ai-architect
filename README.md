# Markly — итоговая аттестация «Инженер-архитектор ИИ» (Иннополис, 2026)

Markly — система аналитики и управления контентом соцсетей. Здесь — проект итоговой аттестации; защита 15.12.2026.

## Команда

| Участник | `<фамилия>` | GitHub | Агент | ML-задача (блоки 1–3) |
|---|---|---|---|---|
| Андрей Соколов | `sokolov` | @AndreySokolovInterprogram | Claude Code | модуль 4 TOTE, «мотив поделиться»: 1, если R/L поста больше медианы своего сообщества |
| Алексей Шуткин | `shutkin` | @ashutkin7 | Gemini Antigravity | модули 2/5, вовлечённость: 1, если L/V больше медианы своего сообщества |
| Исаева Е. В. | `isaeva` | @Kate-PSU | Codex (VS Code, Windows) | модуль 1: целевое / нецелевое сообщество |

## Где какой пункт задания

Таблица показывает, где лежат материалы и код по каждому пункту.

### Блоки 1–3: каждый участник по своей задаче

| Пункт | Соколов | Шуткин | Исаева |
|---|---|---|---|
| 1.1 Требования | [docs/requirements/](docs/requirements/) | там же | там же |
| 1.2 Архитектура решения (общая) | [docs/architecture.md](docs/architecture.md) | там же | там же |
| 1.3 Гипотезы и A/B-тест | [docs/hypotheses_ab/](docs/hypotheses_ab/) | там же | там же |
| 2.1 Загрузка, EDA, очистка | [01_data_preparation](notebooks/sokolov/01_data_preparation.ipynb) | [01_data_preparation](notebooks/shutkin/01_data_preparation.ipynb) | [01_data_preparation](notebooks/isaeva/01_data_preparation.ipynb) |
| 2.2 Слои данных (общие) | [sql/](sql/), [src/data/](src/data/) | там же | там же |
| 3.1 Базовая модель | [02_baseline_model](notebooks/sokolov/02_baseline_model.ipynb) | [02_baseline_model](notebooks/shutkin/02_baseline_model.ipynb) | [02_baseline_model](notebooks/isaeva/02_baseline_model.ipynb) |
| 3.2 Эксперименты | [03_model_experiments](notebooks/sokolov/03_model_experiments.ipynb) | [03_model_experiments](notebooks/shutkin/03_model_experiments.ipynb) | [03_model_experiments](notebooks/isaeva/03_model_experiments.ipynb) |
| 3.3 Финальная модель | [04_final_model](notebooks/sokolov/04_final_model.ipynb), [tote_share_motive](src/models/tote_share_motive/) | [04_final_model](notebooks/shutkin/04_final_model.ipynb), [engagement](src/models/engagement/) | [04_final_model](notebooks/isaeva/04_final_model.ipynb), [target_audience](src/models/target_audience/) |

Общее для 3.3: выгруженные модели — [models/](models/), версии библиотек — [requirements.txt](requirements.txt).

### Блоки 4–6: общие

| Пункт | Папка / файл | Кто |
|---|---|---|
| 4.1 Feature Store | [sql/feature_store.sql](sql/feature_store.sql), [src/etl_pipeline.py](src/etl_pipeline.py), [src/features/](src/features/), [src/data/scraping/](src/data/scraping/) | все трое |
| 4.2 Потоковая обработка (Kafka) | [streaming/](streaming/) | все трое |
| 5.1 REST API (FastAPI) | [api/](api/) | все трое |
| 5.2 Docker и Docker Compose | [deployment/](deployment/) | все трое |
| 6.1 Тесты, покрытие больше 60 % | [tests/](tests/), [ci.yml](.github/workflows/ci.yml) | все трое |
| 6.2 Документация и Git | [README.md](README.md), [CONTRIBUTING.md](CONTRIBUTING.md), [.gitignore](.gitignore), [docs/](docs/) | все трое |

Отчёты и презентации: [docs/reports/](docs/reports/), [docs/presentations/](docs/presentations/).
Сверх задания: [services/](services/), [apps/web/](apps/web/).

## Запуск всего проекта

Заполните локальный `.env` по [списку переменных](.env.example). Для PostgreSQL
задайте `POSTGRES_IMAGE=postgres:16-alpine`, `POSTGRES_PORT=5434`, имя базы,
пользователя и пароль. Для стенда мониторинга проверены
`PROMETHEUS_IMAGE=prom/prometheus:v3.5.0` и `GRAFANA_IMAGE=grafana/grafana:12.3.0`.
Укажите `ML_SERVICE_PORT=8001`, `PROMETHEUS_PORT=9090`, `GRAFANA_PORT=3000`
и локальные логин и пароль `GRAFANA_ADMIN_USER` и `GRAFANA_ADMIN_PASSWORD`.
Redis 7 доступен сервисам по адресу `redis://redis:6379/0` внутри сети Compose.

```bash
docker compose --env-file .env -f deployment/docker-compose.yml up -d --build
docker compose --env-file .env -f deployment/docker-compose.yml ps
```

- OpenAPI с интерактивными запросами. [FastAPI /docs](http://127.0.0.1:8001/docs)
- Источник метрик и состояние цели `ml-service`. [Prometheus Targets](http://127.0.0.1:9090/targets)
- RPS, p95, ошибки HTTP и распределения скоров трёх моделей. [Grafana — ml-service](http://127.0.0.1:3000/d/ml-service/ml-service)

## ml-service

Три модели загружаются один раз при старте. Поля запросов и ответов определены
в [контракте v1](docs/contracts.md). Правила расчёта признаков и значения по
умолчанию описаны в [документации API](api/README.md).

```bash
base=http://127.0.0.1:8001
curl -fsS "$base/health"
curl -fsS "$base/metrics"
curl -fsS "$base/v1/models"

curl -fsS "$base/v1/target-audience/predict" \
  -H 'Content-Type: application/json' \
  -d '{"items":[{"id":"demo-group","text":"Афиша вымышленного сообщества о театре"}]}'

curl -fsS "$base/v1/posts/score" \
  -H 'Content-Type: application/json' \
  -d '{"items":[{"id":"demo-post","text":"Приходите на открытие выставки!","modality":"image","has_link":false,"published_at":"2026-12-11T12:00:00+03:00","community_size":1200}]}'
```

Настройка окружения разработчика и тесты описаны в [CONTRIBUTING.md](CONTRIBUTING.md).

## Feature Store (Offline PG + Online Redis)

- **Offline (PostgreSQL):** `sql/feature_store.sql` (`features.post_features_store`, `features.calendar`, `features.backfill_post_features(from_ts, to_ts)`) и стадия ETL `python -m src.etl_pipeline --stage features`.
- **Online (Redis):** `src/feature_store/materialize.py` (`feat:post:<post_key>`, `feat:community:<community_key>`, TTL 7 суток, ключ `meta`) и Python API `src/feature_store/client.py` (`get_post_features`, `get_community_features`, `get_many` с фоллбэком в PostgreSQL).
- **Обогащение (WebScraping):** `src/feature_store/scrape_calendar.py` (производственный календарь РФ с проверкой `robots.txt`, rate-limit `<= 1 req/s`, кэшем на диск).
- Подробности и команды: [src/feature_store/README.md](src/feature_store/README.md).

## Документы

- [Правила для агентов](RULES.md)
- [Порядок работы](CONTRIBUTING.md)
- [Архитектура системы (v3)](docs/architecture.md) и [диаграмма](docs/architecture.png)
- [Согласование системы (v1)](docs/agreement.md)
- [Журнал решений](docs/decisions.md)

## Лицензия

Лицензия не выбрана; все права у авторов.
