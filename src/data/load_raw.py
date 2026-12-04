"""Загрузка финальной выгрузки VK-панели (parquet) в слой raw PostgreSQL через COPY.

Идемпотентно: каждая таблица перезаливается целиком в одной транзакции (TRUNCATE + COPY),
поэтому повторный запуск не дублирует строки. Если файл не менялся (тот же sha256)
и число строк в таблице совпадает, таблица пропускается (флаг --force перезальёт).

Запуск из корня репозитория:
    python -m src.data.load_raw                      # папка из PANEL_EXPORT_DIR или data/raw/vk_panel_final
    python -m src.data.load_raw --export-dir <папка> --force
"""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
from pathlib import Path

import psycopg
import pyarrow.parquet as pq
from psycopg import sql

from src.utils.db import REPO_ROOT, SQL_DIR, connect, get_env, run_sql_file

log = logging.getLogger("load_raw")

# parquet-файл -> таблица слоя raw
FILE_TO_TABLE: dict[str, str] = {
    "communities.parquet": "communities",
    "community_snapshots.parquet": "community_snapshots",
    "posts.parquet": "posts",
    "snapshots.parquet": "post_snapshots",
    "media.parquet": "media",
}
# ключ manifest.json["rows"] для каждого файла
FILE_TO_MANIFEST_KEY: dict[str, str] = {
    "communities.parquet": "communities",
    "community_snapshots.parquet": "community_snapshots",
    "posts.parquet": "posts",
    "snapshots.parquet": "snapshots",
    "media.parquet": "media",
}
BATCH_ROWS = 20_000


def file_sha256(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def clean_value(value: object) -> object:
    """PostgreSQL не хранит символ NUL в text — убираем его."""
    if isinstance(value, str) and "\x00" in value:
        return value.replace("\x00", "")
    return value


def read_manifest(export_dir: Path) -> dict:
    path = export_dir / "manifest.json"
    return json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}


def table_count(conn: psycopg.Connection, table: str) -> int:
    with conn.cursor() as cur:
        cur.execute(sql.SQL("SELECT count(*) FROM raw.{}").format(sql.Identifier(table)))
        return cur.fetchone()[0]


def already_loaded(conn: psycopg.Connection, table: str, sha: str, rows: int) -> bool:
    with conn.cursor() as cur:
        cur.execute(
            "SELECT file_sha256, rows_loaded FROM raw.load_log WHERE table_name = %s "
            "ORDER BY id DESC LIMIT 1",
            (table,),
        )
        last = cur.fetchone()
    return bool(last and last[0] == sha and last[1] == rows and table_count(conn, table) == rows)


def load_file(conn: psycopg.Connection, path: Path, table: str, force: bool = False) -> int:
    """Перезалить одну таблицу raw из parquet-файла. Возвращает число строк в таблице."""
    pf = pq.ParquetFile(path)
    rows_file = pf.metadata.num_rows
    sha = file_sha256(path)
    if not force and already_loaded(conn, table, sha, rows_file):
        log.info("raw.%s: без изменений (%d строк), пропуск", table, rows_file)
        return rows_file

    columns = pf.schema_arrow.names
    copy_sql = sql.SQL("COPY raw.{} ({}) FROM STDIN").format(
        sql.Identifier(table), sql.SQL(", ").join(map(sql.Identifier, columns))
    )
    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute(sql.SQL("TRUNCATE raw.{}").format(sql.Identifier(table)))
            with cur.copy(copy_sql) as copy:
                for batch in pf.iter_batches(batch_size=BATCH_ROWS, columns=columns):
                    cols = [batch.column(i).to_pylist() for i in range(batch.num_columns)]
                    for row in zip(*cols, strict=True):
                        copy.write_row([clean_value(v) for v in row])
        loaded = table_count(conn, table)
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO raw.load_log (table_name, source_file, file_sha256, rows_file, "
                "rows_loaded) VALUES (%s, %s, %s, %s, %s)",
                (table, path.name, sha, rows_file, loaded),
            )
    log.info("raw.%s: загружено %d строк (в файле %d)", table, loaded, rows_file)
    return loaded


def load_all(conn: psycopg.Connection, export_dir: Path, force: bool = False) -> dict[str, dict]:
    """Создать схемы и загрузить все файлы. Возвращает сверку: файл / manifest / таблица."""
    run_sql_file(conn, SQL_DIR / "schema.sql")
    conn.commit()
    manifest_rows = read_manifest(export_dir).get("rows", {})
    report: dict[str, dict] = {}
    for fname, table in FILE_TO_TABLE.items():
        path = export_dir / fname
        if not path.exists():
            log.warning("нет файла %s — пропуск", path)
            continue
        loaded = load_file(conn, path, table, force=force)
        report[table] = {
            "file": fname,
            "rows_parquet": pq.ParquetFile(path).metadata.num_rows,
            "rows_manifest": manifest_rows.get(FILE_TO_MANIFEST_KEY[fname]),
            "rows_table": loaded,
        }
    return report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--export-dir", type=Path, default=None)
    parser.add_argument("--force", action="store_true", help="перезалить даже без изменений")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")

    export_dir = args.export_dir or REPO_ROOT / get_env(
        "PANEL_EXPORT_DIR", "data/raw/vk_panel_final"
    )
    with connect() as conn:
        report = load_all(conn, Path(export_dir), force=args.force)
    ok = True
    for table, r in report.items():
        match = r["rows_table"] == r["rows_parquet"] and r["rows_manifest"] in (
            None,
            r["rows_table"],
        )
        ok &= match
        log.info(
            "сверка raw.%s: parquet=%s manifest=%s таблица=%s %s",
            table, r["rows_parquet"], r["rows_manifest"], r["rows_table"],
            "OK" if match else "РАСХОЖДЕНИЕ",
        )
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
