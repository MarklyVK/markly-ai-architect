# Данные

Пункты задания: 2.1 (загрузка, очистка), 2.2 (слои данных), 4.1 (offline-хранилище признаков).

**Сырые и обработанные данные в репозиторий не коммитятся.** В git — только README и обезличенная
выборка [samples/](samples/). Правила обезличивания — [RULES.md](../RULES.md), пункты 1–3.

## Откуда данные

Финальная замороженная выгрузка VK-панели `virality-2026-11`, метка `20261114T030446Z`
(панель заморожена 14.11.2026 03:05 UTC; собирал сервис `collector`). Пять parquet-файлов,
`manifest.json` и `SHA256SUMS`. Локально лежат в `data/raw/vk_panel_final/` (в `.gitignore`);
доступ к выгрузке — через Андрея.

| Файл | Таблица | Строк |
|---|---|---:|
| `communities.parquet` | `raw.communities` | 310 |
| `community_snapshots.parquet` | `raw.community_snapshots` | 1 860 |
| `posts.parquet` | `raw.posts` | 166 523 |
| `snapshots.parquet` | `raw.post_snapshots` | 544 779 |
| `media.parquet` | `raw.media` | 233 946 |

Число строк сверено с `manifest.json` и инвентарём данных (шаг 0); контрольные суммы — с `SHA256SUMS`.

## Как собрать слои

```bash
cp .env.example .env            # заполнить значения (в git .env не попадает)
docker compose --env-file .env -f deployment/docker-compose.yml up -d   # PostgreSQL 16, 127.0.0.1:5434
python -m src.data.load_raw     # parquet -> raw (COPY, идемпотентно, сверка с manifest)
python -m src.etl_pipeline      # raw -> cleaned -> features -> enriched, метки
python -m src.data.embeddings   # (необязательно) готовые эмбеддинги и VLM-признаки -> enriched
python -m src.data.control_report --out docs/reports/data_layer_control.md
python -m src.data.export_samples                                       # data/samples
```

Полный прогон на ПК — меньше минуты. SQL: [schema.sql](../sql/schema.sql) (схемы и raw),
[layers.sql](../sql/layers.sql) (cleaned, features, enriched), [feature_store.sql](../sql/feature_store.sql)
(метки и функции пересчёта). Цифры прогона — [docs/reports/data_layer_control.md](../docs/reports/data_layer_control.md).

## Слои

Ключи: `post_key = '<vk_owner_id>_<vk_post_id>'`, `community_key = community_vk_id`. В `data/samples`
оба заменены на sha256 с солью `ATTEST_ID_SALT`.

### raw — исходные данные

Таблицы повторяют parquet один к одному (`attachments` хранится как `jsonb`). Первичные ключи:
`raw.posts (vk_owner_id, vk_post_id)`, `raw.post_snapshots (id)`, `raw.communities (panel_id, community_vk_id)`,
`raw.community_snapshots (panel_id, community_vk_id, measured_at)`, `raw.media (vk_owner_id, vk_post_id, position, kind)`.
Индексы по `community_vk_id` и `(vk_owner_id, vk_post_id)`. `raw.load_log` — журнал загрузок (файл, sha256, строки).

### cleaned — очищенные данные

| Таблица | Строк | Что |
|---|---:|---|
| `cleaned.post_content` | 166 523 | модальность, вложения и числовые признаки текста каждого поста |
| `cleaned.posts` | 151 763 | зрелые посты с итоговыми V, L, R, C и флагами |
| `cleaned.cleaning_report` | 17 | сколько отсеяно и помечено на каждом шаге |

**Зрелый пост** — итоговый замер на возрасте ≥ 7 сут (`age_seconds ≥ 604800`). V, L, R, C берутся из
последнего снимка (`ORDER BY age_seconds DESC, measured_at DESC`). V — просмотры, L — лайки,
R — репосты, C — комментарии.

**Модальность** — по вложениям, по приоритету: `clip` (видео с `video_type = short_video`) → `video`
(любое другое видео или `n_video > 0`) → `image` (фото или `n_photo > 0`) → `text`.

Очистка: ничего не удаляется молча, всё сомнительное помечено колонкой.

| Шаг | Постов | Действие |
|---|---:|---|
| все посты выгрузки | 166 523 | — |
| дубли по ключу `(vk_owner_id, vk_post_id)` | 0 | отсеяно (первичный ключ) |
| удалённые (`deleted_at`) | 0 | отсеяно |
| нет ни одного замера | 559 | отсеяно |
| итоговый замер моложе 7 сут | 14 201 | отсеяно |
| **зрелые посты (`cleaned.posts`)** | **151 763** | итог, 309 сообществ |
| `flag_views_null`: V IS NULL | 13 170 | помечено: исключаются из (Ш), остаются в (А) |
| `is_repost` | 1 739 | помечено: исключаются из меток |
| `marked_as_ads` | 348 | помечено: исключаются из меток |
| `flag_dup_text`: повтор `text_norm_hash` в сообществе (не первый; пустой текст не считается) | 22 953 | помечено, в метках остаются |
| `flag_outlier_views`: \|log-z(V)\| > 4 внутри сообщества | 310 (223 вверх, 87 вниз) | помечено, в метках остаются |
| `flag_text_empty` | 24 903 | помечено |
| `flag_metrics_null`: L, R или C IS NULL | 0 | помечено |

### features — признаки и метки

**`features.post_features`** (151 763 строки) — только то, что известно **до публикации**.
V, L, R, C сюда не входят: из них строятся метки, это была бы утечка.

| Группа | Колонки |
|---|---|
| модальность | `modality`, one-hot `mod_text`, `mod_image`, `mod_video`, `mod_clip`; `pool` (`main` / `clip`) |
| вложения | `n_photo`, `n_video`, `n_clip`, `n_attachments`, `has_link` (ссылка или статья), `has_poll`, `has_audio` (аудио или подкаст), `has_doc`, `video_duration_s` |
| текст (только числа) | `has_text`, `text_len`, `log_text_len`, `n_words`, `n_lines`, `n_emoji`, `n_hashtags`, `n_mentions` (`[id…\|…]`, `[club…\|…]`, `@name`), `n_urls`, `n_questions`, `n_exclamations` (знаки внутри ссылок не считаются) |
| время (Europe/Moscow) | `publish_hour`, `publish_dow` (1 = пн), `is_weekend` |
| тип записи | `is_repost`, `marked_as_ads` |
| сообщество | `stratum`, `size_bucket`, `size_bucket_ord` (S=1 … XL=4), `log_members` = ln(`members_at_selection`) |
| ритм постинга | `hours_since_prev_post` (по всем постам сообщества в выгрузке), `n_posts_prev_7d` (постов за 7 сут до поста), `has_full_7d_history` |
| служебные | `post_key`, `community_key`, `published_at` (для разбиения по времени; не признак) |

Ограничения: `members_at_selection` замерено в ноябре 2026, а посты — с ноября 2025 (исторических
замеров подписчиков нет); `hours_since_prev_post` и `n_posts_prev_7d` занижены у самых ранних постов
сообщества (2,2 % постов без полных 7 сут истории — см. `has_full_7d_history`); `is_pinned` не признак
(закрепляют после публикации).

**Метки** (`sql/feature_store.sql`). Правило одно для обеих задач:

> y = 1, если ratio поста **строго больше** медианы ratio своего сообщества внутри того же пула;
> значение, равное медиане, даёт y = 0.

- (А) TOTE «мотив поделиться» (Андрей): ratio = R / L, в расчёт идут посты с L ≥ 10.
- (Ш) вовлечённость (Алексей): ratio = L / V, посты с V ≥ 100; V IS NULL не входят.
- Пулы: `main` = text / image / video; `clip` — отдельно. Медиана — по сообществу внутри пула,
  считается **после** порога.
- Репосты и рекламные записи исключаются; группы (пул, сообщество) с < 10 постами после фильтров исключаются.
- Ничья определяется с допуском 1e-12 (относительным) на округление float.

**Повторы текста (`dedup_mode`)** — группа: посты одного пула и сообщества с одинаковым непустым
текстом; медиана пересчитывается внутри режима. Для (А) основной режим `max` (копия с максимальными
V, затем L, затем самая ранняя), есть `first`, `sum` (копии суммируются, `n_copies`) и `keep_all`.
Для (Ш) по умолчанию `keep_all`. Метки `y_tote_l10` в `data/samples` посчитаны в `keep_all`.

| (А) main, L ≥ 10 | max | first | sum | keep_all |
|---|---:|---:|---:|---:|
| Постов | 44 834 | 44 374 | 45 770 | 48 641 |
| Сообществ | 226 | 226 | 228 | 230 |
| y = 1, % | 49,17 | 49,14 | 49,25 | 49,16 |

| Таблица | Порог | Пул | Постов | Сообществ | y = 1 |
|---|---:|---|---:|---:|---:|
| `features.labels_tote` (max) | L ≥ 10 | main | **44 834** | **226** | **49,17 %** |
| | L ≥ 10 | clip | 15 340 | 121 | 49,45 % |
| | L ≥ 5 | main / clip | 58 819 / 18 756 | 249 / 135 | 48,72 % / 48,96 % |
| | L ≥ 20 | main / clip | 32 006 / 12 116 | 199 / 98 | 49,33 % / 49,65 % |
| `features.labels_engagement` | V ≥ 100 | main | **105 370** | **282** | **49,21 %** |
| | V ≥ 100 | clip | 18 559 | 134 | 49,79 % |

Функции (они же «функции заполнения исторических данных» для п. 4.1):

```sql
SELECT * FROM features.fn_label_tote(10);                -- метки (А) при L >= 10, режим max
SELECT * FROM features.fn_label_tote(10, 10, true, 'sum'); -- другой режим повторов
SELECT * FROM features.fn_label_engagement(100);         -- метки (Ш) при V >= 100
SELECT * FROM features.fn_label_tote(15, 10, true);      -- другой порог; min_posts; исключать репосты/рекламу
SELECT features.fn_fill_labels_tote(15);                 -- записать метки L >= 15 в features.labels_tote
SELECT features.fn_fill_labels_engagement(200);          -- записать метки V >= 200
SELECT * FROM features.v_train_tote;                     -- признаки + y_tote (L >= 10)
SELECT * FROM features.v_train_engagement;               -- признаки + y_eng (V >= 100)
```

`features.label_input` — вход функций меток (ключи, пул, V/L/R/C, флаги), без текстов и признаков.
Эталонная реализация правила на Python — [src/features/labels.py](../src/features/labels.py);
на полных данных SQL и Python дают 0 расхождений.

### enriched — обогащение

| Таблица | Строк | Что |
|---|---:|---|
| `enriched.community_stats` | 308 | среднее и медиана ρ_R = R/V, ρ_L = L/V, ρ_C = C/V, медиана R/L, частота постинга — **за весь период**, только для EDA (не признак: видит будущее) |
| `enriched.post_community_history` | 151 763 | те же статистики сообщества **только из прошлого**: посты сообщества, опубликованные не позже `published_at − 7 сут` (у них уже есть итоговый замер), без репостов и рекламы |
| `enriched.post_text_emb_pca` | 76 232 | 32 главные компоненты текстовых эмбеддингов (Qwen3-VL-Embedding-2B, 2048 → 32; 37,2 % дисперсии); доли — `enriched.emb_pca_meta` |
| `enriched.post_vlm_flags` | 9 635 | 16 бинарных VLM-признаков медиа (face, food, humor, text_overlay, brand_logo, …) и `humor_strict` |

Допущение для истории: у постов из бэкфилла итоговый замер сделан позже момента t + 7 сут; считаем,
что после 7 сут счётчики почти не растут. PCA обучен на всех 76 232 векторах без меток
(трансдуктивно, без меток; для строгой проверки можно переобучить PCA только на train-части).

Эмбеддинги покрывают только часть пулов (они для отдельного эксперимента):

| Метки | Пул | Постов | с текстовым эмбеддингом | с VLM-признаками |
|---|---|---:|---:|---:|
| (А) L ≥ 10 | main | 48 641 | 33 967 (69,8 %) | 2 835 |
| (А) L ≥ 10 | clip | 15 469 | 2 966 | 2 118 |
| (Ш) V ≥ 100 | main | 105 370 | 72 497 (68,8 %) | 5 996 |
| (Ш) V ≥ 100 | clip | 18 559 | 3 646 | 2 478 |

## data/samples

[samples/features_labels_sample.csv](samples/features_labels_sample.csv) — 1 000 случайных строк
(seed 42) из постов с меткой (А) или (Ш): признаки `features.post_features`, вход меток
(пул, V, L, R, C, флаги) и метки `y_tote_l10`, `y_eng_v100` (пусто — пост не в пуле этой задачи).
Без текстов, без точного времени публикации; `post_hash`, `community_hash` — sha256 с солью;
`log_members` округлён до 0,1. Используется в интеграционных тестах. Метки в выборке посчитаны
на полных данных; пересчёт функцией на 1 000 строках даст другие медианы.

## vk_groups_dataset

Открытый набор сообществ ВКонтакте для задачи Исаевой. Источник: [Zenodo](https://zenodo.org/records/18361974), DOI `10.5281/zenodo.18361974`, лицензия [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/).

| Файл в `data/raw/vk_groups_dataset/` | Размер, байт | SHA-256 |
|---|---:|---|
| `vk_groups_dataset.xlsx` | 3 654 463 | `2a41096a9cee144e9c28d01cef796ab7030ba65332cbdc848d5a26d58fba2f7a` |

В XLSX шесть полей. `raw.vk_groups` сохраняет все значения этих полей с номером строки листа. При конфликте меток внутри одного ID `cleaned.vk_groups` сохраняет первую строку XLSX и помечает конфликт. Разные ID с одинаковыми нормализованными текстами сохраняются как отдельные сообщества и получают признак повтора. Пропущенное описание используется как пустая строка с отдельным флагом пропуска.

Запросы подтверждены Екатериной Исаевой по вызовам `groups.search` в ноутбуке сбора `Get data.ipynb`. В записи Zenodo 18361974 список запросов отсутствует.

| Класс | Запросы, по которым собирали данные | Запросы, запланированные в сборщике |
|---|---|---|
| 1 — доставка | доставка еды, пицца, суши, бургеры, роллы, еда на дом, доставка обедов | доставка шашлыка, доставка пирогов, кулинария, catering |
| 0 — прочее | новости, юмор, мемы, фотография, спорт, книги | фильмы, музыка, путешествия, искусство |

Загрузчик приводит токены к единому регистру и удаляет из обоих текстовых полей токены, начинающиеся с заданных основ обоих классов, а также заданные точные слова. Основы и слова определены в [загрузчике](../src/data/vk_groups/load.py). Из оставшегося текста вычисляются длины, число слов и доля латиницы. Наличие описания определяется по исходному полю. ID служит ключом строки и не используется как признак.

Хеш SHA-256 непустого текста после нормализации и удаления слов запросов задаёт группу. Пустой текст получает индивидуальную группу по хешу ID с отдельным префиксом. Загрузчик использует `StratifiedGroupKFold(n_splits=5, shuffle=True, random_state=2026)` и выбирает первый фолд, где тест занимает 19–21% сообществ, а разница доли каждого класса между частями составляет не более 1 процентного пункта.

```bash
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements/isaeva.txt
docker compose --env-file .env -f deployment/docker-compose.yml up -d --wait postgres
.venv/bin/python -m src.data.vk_groups.load
```

Ноутбук [01_data_preparation](../notebooks/isaeva/01_data_preparation.ipynb) читает эти слои из PostgreSQL и сохраняет PNG.
