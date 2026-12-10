# Модуль 4: TOTE, «мотив поделиться»

Ответственный: Андрей Соколов (@AndreySokolovInterprogram). Метка: 1, если R/L (репосты/лайки) поста выше медианы своего сообщества.

Пункт задания: 3.1–3.3.

| Файл | Что |
|---|---|
| `common.py` | выборка из PostgreSQL, признаки, разбиения, метрики, пайплайны |
| `predict.py` | загрузка `models/tote_share_motive/v1/` с проверкой, прогноз, ранжирование вариантов, вклады признаков |

```python
from src.models.tote_share_motive.predict import load_predictor

model = load_predictor()
model.rank_variants(variants)  # список dict с признаками features.post_features
model.explain(variants)        # вклад каждого признака в логит
```

Тестовый прогон: `python -m src.models.tote_share_motive.predict`.
Зависимости: `pip install -r requirements.txt -r requirements/sokolov.txt`.
