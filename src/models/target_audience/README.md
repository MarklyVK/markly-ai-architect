# Модуль 1. Отбор целевых сообществ

Ответственная — Екатерина Исаева (@Kate-PSU). Финальная модель v1 присваивает сообществу балл класса 1 «доставка» и прогноз при пороге 0,5. Группы с пропущенными полями обрабатываются тем же способом, что при обучении.

## Проверка готовой модели

Из корня репозитория в виртуальном окружении Python 3.12+ выполните команды.

```sh
python -m pip install -r requirements/isaeva.txt
python -m src.models.target_audience.predict
```

Команда читает вымышленные примеры из `data/samples/target_audience.json`. `load_model()` сверяет SHA-256 артефакта, список входных признаков и порог. `predict(title=..., description=...)` возвращает `score` и `prediction`. `shortlist(communities)` возвращает позиции верхних 20 % с округлением вверх. Порядок на входе разрешает равные баллы.

## Воспроизведение обучения

1. Поместите `vk_groups_dataset.xlsx` в `data/raw/vk_groups_dataset/`. Ноутбук проверит SHA-256 и восстановит разбиение части 1. Источник и эмбеддинги хранятся локально. [Набор Zenodo](https://doi.org/10.5281/zenodo.18361974).
2. Для сверки с JISE используйте кэш `data/processed/isaeva/`. При отсутствии кэша установите опциональные версии PyTorch, Transformers и Hugging Face Hub из комментария в `requirements/isaeva.txt`. Для первого расчёта потребуется доступ к указанной ревизии E5 на Hugging Face.
3. Выполните ноутбук из корня репозитория. Он пересоздаст модель, метаданные, графики и локальный файл с агрегатами.

```sh
jupyter nbconvert --to notebook --execute notebooks/isaeva/04_final_model.ipynb \
  --output-dir=/tmp --output=isaeva-final-executed --ExecutePreprocessor.timeout=1800
nbstripout /tmp/isaeva-final-executed.ipynb
```

Текущий `model.joblib` занимает 8,72 МБ. В его словарях хранятся SHA-256 n-грамм, IDF и веса сохраняются при экспорте. Поле `git_sha` фиксирует HEAD репозитория на момент обучения, а `model_sha256` идентифицирует конкретные байты артефакта. [Итоговый отчёт](../../../docs/reports/isaeva_step1_report.md).
