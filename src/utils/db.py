"""Подключение к PostgreSQL и чтение .env без сторонних библиотек.

Значения переменных берутся из окружения; если переменной там нет — из файла .env
в корне репозитория. Сами значения нигде не печатаются.
"""

from __future__ import annotations

import os
from pathlib import Path

import psycopg

REPO_ROOT = Path(__file__).resolve().parents[2]
SQL_DIR = REPO_ROOT / "sql"


def read_env_file(path: Path) -> dict[str, str]:
    """Разобрать файл вида KEY=VALUE (комментарии и пустые строки пропускаются)."""
    values: dict[str, str] = {}
    if not path.exists():
        return values
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        values[key.strip()] = value.strip().strip('"').strip("'")
    return values


def get_env(name: str, default: str | None = None, env_file: Path | None = None) -> str | None:
    """Переменная окружения; если её нет — значение из .env; иначе default."""
    if os.environ.get(name):
        return os.environ[name]
    value = read_env_file(env_file or REPO_ROOT / ".env").get(name)
    return value if value else default


def dsn_from_env() -> str:
    """DSN основной БД из POSTGRES_* (по умолчанию 127.0.0.1:5434)."""
    host = get_env("POSTGRES_HOST", "127.0.0.1")
    port = get_env("POSTGRES_PORT", "5434")
    db = get_env("POSTGRES_DB")
    user = get_env("POSTGRES_USER")
    password = get_env("POSTGRES_PASSWORD")
    if not (db and user and password):
        raise RuntimeError("Не заданы POSTGRES_DB / POSTGRES_USER / POSTGRES_PASSWORD (.env)")
    return psycopg.conninfo.make_conninfo(
        host=host, port=port, dbname=db, user=user, password=password
    )


def connect(dsn: str | None = None) -> psycopg.Connection:
    """Открыть соединение (autocommit выключен)."""
    return psycopg.connect(dsn or dsn_from_env())


def run_sql_file(conn: psycopg.Connection, path: Path) -> None:
    """Выполнить SQL-файл целиком (несколько команд за раз)."""
    sql = Path(path).read_text(encoding="utf-8")
    with conn.cursor() as cur:
        cur.execute(sql)
