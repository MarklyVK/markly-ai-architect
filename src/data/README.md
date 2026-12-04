# src/data

Загрузка в PostgreSQL, обогащение и отчёты по слою данных. Описание слоёв — [data/README.md](../../data/README.md).

| Модуль | Что делает |
|---|---|
| `load_raw.py` | parquet финальной выгрузки → слой `raw` через COPY, идемпотентно, сверка с `manifest.json` |
| `embeddings.py` | готовые текстовые эмбеддинги (PCA-32) и VLM-признаки → `enriched` (файлы только локально) |
| `control_report.py` | контрольная сверка с инвентарём, баланс классов, SQL против Python → `docs/reports/data_layer_control.md` |
| `export_samples.py` | обезличенная выборка `data/samples` (1 000 строк, id → sha256 с солью) |

ETL `raw → cleaned → features → enriched` — [src/etl_pipeline.py](../etl_pipeline.py).

Пункт задания: 2.1, 2.2, 4.1.
