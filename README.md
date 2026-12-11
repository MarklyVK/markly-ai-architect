# Markly — итоговая аттестация «Инженер-архитектор ИИ» (Иннополис, 2026)

Markly — система аналитики и управления контентом соцсетей. Здесь — проект итоговой аттестации; защита 15.12.2026.

## Команда

| Участник | `<фамилия>` | GitHub | Агент | ML-задача (блоки 1–3) |
|---|---|---|---|---|
| Андрей Соколов | `sokolov` | @AndreySokolovInterprogram | Claude Code | модуль 4 TOTE, «мотив поделиться»: 1, если R/L поста больше медианы своего сообщества |
| Алексей Шуткин | `shutkin` | @ashutkin7 | Gemini Antigravity | модули 2/5, вовлечённость: 1, если L/V больше медианы своего сообщества |
| Исаева Е. В. | `isaeva` | @Kate-PSU | Codex (VS Code, Windows) | модуль 1: целевое / нецелевое сообщество |

## Где какой пункт задания

Таблица показывает, где лежит (или будет лежать) результат. Сейчас в репозитории только заготовки.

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

## Как запустить

Пока заглушка: кода системы ещё нет. Настройка окружения и тесты — в [CONTRIBUTING.md](CONTRIBUTING.md).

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
