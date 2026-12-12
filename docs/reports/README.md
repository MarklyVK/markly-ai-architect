# Отчёты и журналы

sokolov_report.pdf, report_shutkin.pdf, report_isaeva.pdf (до 15 страниц) и журналы агентов log_<фамилия>.md.

Пункт задания: отчёт по блокам 1–6.

## Сборка PDF

Исходник — `docs/reports/<фамилия>_report.md`, результат — `docs/reports/<фамилия>_report.pdf`.
Стили и скрипт — в `docs/reports/build/` (pandoc → HTML → WeasyPrint, шрифт Liberation Serif).

Один раз установить зависимости:

```bash
python3 -m venv .venv-report
.venv-report/bin/pip install -r docs/reports/build/requirements.txt
```

Пересборка (из корня репозитория):

```bash
PYTHON=.venv-report/bin/python bash docs/reports/build/build.sh sokolov
```

Скрипт печатает число страниц. После сборки проверьте, что в PDF 5–15 страниц и все рисунки на месте.
