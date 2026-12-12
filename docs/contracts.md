# Markly — контракт между сервисами v1 (10.12.2026). Менять только через штаб.

## Репозитории
- ОТКРЫТЫЙ github.com/MarklyVK/markly-ai-architect — то, что защищаем на курсе: данные, 3 модели, ml-service (FastAPI), Kafka, Redis (Feature Store), docker-compose, мониторинг моделей. Никаких секретов и персональных данных.
- ЗАКРЫТЫЙ github.com/MarklyVK/markly-platform — продукт: services/core (Django + DRF), services/generation (FastAPI + Celery), apps/web (Next.js), deploy/ (продакшн-compose, nginx, Prometheus, Grafana), .github/workflows.
- Self-hosted runner сервера подключается ТОЛЬКО к закрытому репозиторию (к открытому нельзя: чужие PR смогли бы выполнить код на сервере). Открытый репозиторий в CI собирает образ ml-service и публикует в ghcr.io/marklyvk/markly-ml-service:<тег>; закрытый при деплое берёт этот образ.
- Ветки: <фамилия>/<тема>; в main — только через PR. Корневые файлы закрытого репо (deploy/, .github/, README.md, .env.example) — зона Алексея; остальные трогают только свою папку.

## Переменные окружения (значения — только в .env на сервере / локально, в git — только имена в .env.example)
DATABASE_URL, REDIS_URL, ML_SERVICE_URL (http://ml-service:8001), GENERATION_URL (http://generation:8002), CORE_URL (http://core:8000), CLOUDRU_FM_BASE_URL (https://foundation-models.api.cloud.ru/v1), CLOUDRU_FM_API_KEY, IMAGE_PROVIDER, IMAGE_API_KEY, VK_ID_APP_ID, VK_ID_CLIENT_SECRET, DJANGO_SECRET_KEY, PUBLIC_BASE_URL (https://markly.ru).

## ml-service (открытый репо, папка api/, порт 8001)
- GET /health → {"status":"ok"}
- GET /metrics → Prometheus (число запросов, время ответа, распределение скоров по моделям)
- GET /v1/models → [{"name","version","trained_at","metrics":{...}}] для target_audience, engagement, share_motive
- POST /v1/target-audience/predict
  вход {"items":[{"id":"<любая строка>","text":"<название + описание сообщества>"}]} (1–1000 элементов)
  выход {"model":"target_audience","version":"v1","items":[{"id","score":0..1,"label":0|1,"uncertain":true|false}]}
  uncertain = попадание в 10 % наименее уверенных (по правилу модели Исаевой; если правила нет — |score−0,5| < порога из metadata).
- POST /v1/posts/score
  вход {"items":[{"id","text","modality":"text|image|video|clip","has_link":bool,"published_at":"ISO-8601","community_size":int|null}]} (1–50)
  выход {"items":[{"id","engagement":0..1,"share_motive":0..1}],"versions":{"engagement":"v1","share_motive":"v1"}}
  Признаки считаются ВНУТРИ сервиса функциями src/features/* по этим полям; чего нет — значение по умолчанию из metadata модели (документировать).
- Ошибки: 422 — неверный вход (pydantic), 503 — модель не загружена. Время ответа: < 300 мс на 10 постов.

## generation (закрытый, services/generation, порт 8002; FastAPI + Celery + Redis)
- POST /v1/generate
  вход {"point":{"name","sphere","city","description","facts":[{"kind":"product|price|address|other","text"}],"photo_urls":[...]},"audience":{"communities":[{"name","score"}]},"n_variants":3..5,"with_images":bool}
  выход {"job_id"}
- GET /v1/jobs/{job_id} → {"status":"queued|running|done|failed","error":null|str,"variants":[{"id","text","image_url":null|str,"scores":{"engagement","share_motive"},"rank":int,"models":{"text":"<id>","image":"<id>|null"},"cost_rub":float}]}
- GET /v1/models → таблица маршрутизатора: [{"task":"text|image|video","model","provider","free":bool,"price_rub","status":"primary|fallback|disabled"}]
- Правила: факты точки (товары, цены, адрес, названия) НЕ выдумываются — только из point.facts; варианты ранжируются вызовом ml-service POST /v1/posts/score (rank 1 = лучший по share_motive, при равенстве — по engagement); себестоимость каждого вызова модели пишется в БД/лог.

## core (закрытый, services/core, порт 8000; Django + DRF)
REST /api/v1/ (JSON; сессия — httpOnly cookie после входа):
- POST /api/v1/auth/vk-id — обмен кода VK ID (OAuth 2.1 + PKCE) на пользователя; POST /api/v1/auth/logout; GET /api/v1/me
- /api/v1/points/ — CRUD точек пользователя; паспорт точки = поля point из контракта generation + фото (загрузка файлов, хранение в MEDIA_ROOT, позже S3)
- GET /api/v1/points/{id}/audience?limit=50 — каталог сообществ (таблица catalog_community, импорт из открытого набора Zenodo 10.5281/zenodo.18361974, только название/описание/тематика) → ml-service /v1/target-audience/predict → топ по score с пометкой uncertain
- POST /api/v1/points/{id}/generate {"n_variants","with_images"} → списывает кредиты, вызывает generation, сохраняет проект → {"project_id","job_id"}
- GET /api/v1/projects/ ; GET /api/v1/projects/{id} (статус job, варианты, версии); POST /api/v1/projects/{id}/choose {"variant_id"}
- GET /api/v1/credits — баланс; начисление вручную в админке (оплаты на 15.12 нет)
- /admin — Django admin; /api/v1/health
## web (закрытый, apps/web; Next.js + TypeScript)
Ходит ТОЛЬКО в core /api/v1. Страницы: / (главная: что это и кому, кнопка «Войти через VK ID»), /login/callback, /app (кабинет), /app/points/new, /app/points/[id] (паспорт), /app/points/[id]/audience («Где искать клиентов»), /app/points/[id]/generate (варианты с оценками, выбор, «скопировать текст»), /app/projects, /privacy, /terms. Рынок — все отрасли, кроме общепита как главного примера.
