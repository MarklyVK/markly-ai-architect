# Интеграционные тесты

Тесты связок: БД, Redis, Kafka, API.

Сейчас — слой данных в PostgreSQL (`test_data_layer_db.py`): синтетическая выгрузка → `load_raw` → ETL → метки;
функции меток на `data/samples` против эталона Python. Нужен `TEST_DATABASE_URL` — DSN **отдельной** тестовой БД
(тесты удаляют схемы raw/cleaned/features/enriched). Без переменной тесты пропускаются. В CI — service container.

Пункт задания: 6.1.
