# data/samples

Обезличенные выборки: не более 1 000 строк, без текстов, id сообществ хешированы.

- `features_labels_sample.csv` — 1 000 строк признаков и меток задач (А) и (Ш).
  Описание колонок и правил — в [data/README.md](../README.md#datasamples).
  Пересоздать: `python -m src.data.export_samples` (нужны слои в PostgreSQL и `ATTEST_ID_SALT` в `.env`).

Пункт задания: 2.1.
