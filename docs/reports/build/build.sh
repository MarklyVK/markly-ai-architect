#!/usr/bin/env bash
# Сборка PDF отчёта: docs/reports/<фамилия>_report.md -> docs/reports/<фамилия>_report.pdf
# Запуск из корня репозитория:  bash docs/reports/build/build.sh sokolov
# Нужны: pandoc (в PATH или из пакета pypandoc_binary) и weasyprint (Python),
# см. docs/reports/build/requirements.txt. Шрифт — Liberation Serif (кириллица).
# Переменные: PYTHON — интерпретатор с weasyprint (по умолчанию python3), PANDOC — путь к pandoc.
set -euo pipefail

NAME="${1:?укажите фамилию, например: bash docs/reports/build/build.sh sokolov}"
BUILD_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPORTS_DIR="$(dirname "$BUILD_DIR")"
SRC="$REPORTS_DIR/${NAME}_report.md"
OUT="$REPORTS_DIR/${NAME}_report.pdf"
PYTHON="${PYTHON:-python3}"

[ -f "$SRC" ] || { echo "нет файла $SRC" >&2; exit 1; }

if [ -z "${PANDOC:-}" ]; then
  if command -v pandoc >/dev/null 2>&1; then
    PANDOC=pandoc
  else
    PANDOC="$("$PYTHON" -c 'import pypandoc; print(pypandoc.get_pandoc_path())')"
  fi
fi

TMP_HTML="$(mktemp --suffix=.html)"
trap 'rm -f "$TMP_HTML"' EXIT

# Пути к рисункам в .md — относительно docs/reports, поэтому собираем оттуда.
cd "$REPORTS_DIR"
"$PANDOC" "$SRC" -f markdown -t html5 -s --css "$BUILD_DIR/report.css" -o "$TMP_HTML"
"$PYTHON" - "$TMP_HTML" "$REPORTS_DIR/" "$OUT" <<'PY'
import sys, logging, weasyprint
logging.getLogger("weasyprint").setLevel(logging.ERROR)
html, base, out = sys.argv[1:4]
doc = weasyprint.HTML(html, base_url=base).render()
doc.write_pdf(out)
print(f"{out}: {len(doc.pages)} стр.")
PY
