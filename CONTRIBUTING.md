# Порядок работы

Сначала прочитайте [RULES.md](RULES.md).

## Один раз после клонирования

Нужен Python 3.12.

```bash
python -m venv .venv
source .venv/bin/activate        # Windows (PowerShell): .venv\Scripts\Activate.ps1
pip install -r requirements.txt
pip install ruff pytest pytest-cov nbstripout
nbstripout --install --attributes .gitattributes   # вывод ячеек не попадёт в коммит
```

## Ветки

```bash
git switch main
git pull
git switch -c <фамилия>/<тема>   # sokolov/..., shutkin/..., isaeva/...
```

## Перед коммитом

1. `git status` — убедиться, что нет лишних файлов.
2. `git add <путь>` — только по путям.
3. `git diff --staged` — проверить, что нет токенов, паролей, id и персональных данных.
4. `ruff check .` и `pytest --cov=src --cov=api --cov=streaming`.
5. `git commit -m "<область>: <что сделано>"`.
6. Дописать `docs/reports/log_<фамилия>.md`.

## Pull Request

1. `git push -u origin <фамилия>/<тема>`.
2. Открыть PR в `main`: что сделано, какие цифры, как проверить.
3. Дождаться CI: без успешной проверки `lint-test` GitHub не даст сделать merge.
4. Штаб (Андрей + Claude) проверяет PR; merge делает Андрей.

Если секрет или персональные данные всё же попали в коммит — сразу сообщить Андрею. Удаления файла новым коммитом недостаточно: он остаётся в истории; секрет нужно отозвать.
