"""Веб-скрейпинг производственного календаря РФ и загрузка в features.calendar.

Соблюдает robots.txt, rate-limit <= 1 req/s, User-Agent проекта и кэширует HTML на диск.
Источник: https://www.consultant.ru/law/ref/calendar/proizvodstvennye/{year}/

Запуск:
  python -m src.feature_store.scrape_calendar --year 2025 2026
"""

from __future__ import annotations

import argparse
import logging
import time
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path
from typing import Any
from urllib.parse import urljoin, urlparse
from urllib.robotparser import RobotFileParser

import requests
from bs4 import BeautifulSoup

from src.utils.db import REPO_ROOT, connect

log = logging.getLogger(__name__)

USER_AGENT = "MarklyFeatureStore/0.1 (+https://github.com/MarklyVK/markly-ai-architect)"
DEFAULT_BASE_URL = "https://www.consultant.ru/law/ref/calendar/proizvodstvennye/"
DEFAULT_CACHE_DIR = REPO_ROOT / "data" / "processed" / "calendar_cache"
MIN_REQUEST_INTERVAL_S = 1.0

MONTH_NAMES_RU: dict[str, int] = {
    "январь": 1,
    "февраль": 2,
    "март": 3,
    "апрель": 4,
    "май": 5,
    "июнь": 6,
    "июль": 7,
    "август": 8,
    "сентябрь": 9,
    "октябрь": 10,
    "ноябрь": 11,
    "декабрь": 12,
}


@dataclass(frozen=True)
class CalendarDay:
    """Запись производственного календаря на одну дату."""

    day: date
    is_holiday: bool
    is_short_day: bool


class RateLimiter:
    """Ограничитель частоты HTTP-запросов (<= 1 req/s)."""

    def __init__(self, min_interval_s: float = MIN_REQUEST_INTERVAL_S) -> None:
        self.min_interval_s = max(min_interval_s, 1.0)
        self._last_request_ts: float | None = None

    def wait(self) -> None:
        now = time.monotonic()
        if self._last_request_ts is not None:
            elapsed = now - self._last_request_ts
            if elapsed < self.min_interval_s:
                time.sleep(self.min_interval_s - elapsed)
        self._last_request_ts = time.monotonic()


def build_calendar_url(year: int, base_url: str = DEFAULT_BASE_URL) -> str:
    """Сформировать URL производственного календаря на год."""
    return urljoin(base_url.rstrip("/") + "/", f"{year}/")


def is_allowed_by_robots(
    target_url: str,
    session: requests.Session,
    user_agent: str = USER_AGENT,
    timeout_s: float = 10.0,
) -> bool:
    """Проверить robots.txt перед скрейпингом."""
    parsed = urlparse(target_url)
    robots_url = f"{parsed.scheme}://{parsed.netloc}/robots.txt"
    resp = session.get(robots_url, headers={"User-Agent": user_agent}, timeout=timeout_s)
    if resp.status_code >= 400:
        log.warning("robots.txt returned %s for %s", resp.status_code, robots_url)
        return resp.status_code == 404
    rp = RobotFileParser()
    rp.parse(resp.text.splitlines())
    return rp.can_fetch(user_agent, target_url)


def fetch_calendar_html(
    year: int,
    cache_dir: Path = DEFAULT_CACHE_DIR,
    base_url: str = DEFAULT_BASE_URL,
    session: requests.Session | None = None,
    rate_limiter: RateLimiter | None = None,
    force_refresh: bool = False,
    timeout_s: float = 15.0,
) -> str:
    """Загрузить HTML календаря с кэшированием на диск и проверкой robots.txt."""
    cache_path = cache_dir / f"calendar_{year}.html"
    if cache_path.exists() and not force_refresh:
        return cache_path.read_text(encoding="utf-8")

    url = build_calendar_url(year, base_url=base_url)
    sess = session or requests.Session()
    limiter = rate_limiter or RateLimiter()

    limiter.wait()
    if not is_allowed_by_robots(url, session=sess, user_agent=USER_AGENT, timeout_s=timeout_s):
        raise PermissionError(f"robots.txt запрещает загрузку {url}")

    limiter.wait()
    resp = sess.get(url, headers={"User-Agent": USER_AGENT}, timeout=timeout_s)
    resp.raise_for_status()
    html = resp.text

    cache_dir.mkdir(parents=True, exist_ok=True)
    cache_path.write_text(html, encoding="utf-8")
    return html


def parse_calendar_html(html: str, year: int) -> list[CalendarDay]:
    """Разобрать HTML производственного календаря (таблицы table.cal)."""
    soup = BeautifulSoup(html, "html.parser")
    days_map: dict[date, CalendarDay] = {}

    for table in soup.select("table.cal"):
        month_header = table.select_one("th.month, caption")
        if month_header is None:
            continue
        month_name = month_header.get_text(strip=True).lower()
        month = MONTH_NAMES_RU.get(month_name)
        if month is None:
            continue

        for cell in table.select("td"):
            raw_text = cell.get_text(strip=True).rstrip("*")
            if not raw_text.isdigit():
                continue
            day_num = int(raw_text)
            classes = set(cell.get("class", []))
            if "inactively" in classes or "other-month" in classes:
                continue
            try:
                current_date = date(year, month, day_num)
            except ValueError:
                continue

            is_short_day = bool(classes & {"preholiday", "short"}) or cell.get_text(strip=True).endswith("*")
            is_holiday = bool(classes & {"holiday", "weekend", "nowork"}) and not is_short_day
            days_map[current_date] = CalendarDay(
                day=current_date,
                is_holiday=is_holiday,
                is_short_day=is_short_day,
            )

    return [days_map[d] for d in sorted(days_map)]


def compute_is_holiday(
    published_at: datetime | date,
    calendar: dict[date, CalendarDay],
) -> int:
    """Вычислить признак is_holiday (0/1) по дате публикации и производственному календарю."""
    target_date = published_at.date() if isinstance(published_at, datetime) else published_at
    entry = calendar.get(target_date)
    if entry is not None:
        return int(entry.is_holiday)
    return int(target_date.isoweekday() >= 6)


def upsert_calendar(conn: Any, days: Iterable[CalendarDay]) -> int:
    """Идемпотентно записать производственный календарь в features.calendar."""
    rows = [(d.day, d.is_holiday, d.is_short_day) for d in days]
    if not rows:
        return 0
    sql = """
        INSERT INTO features.calendar (date, is_holiday, is_short_day)
        VALUES (%s, %s, %s)
        ON CONFLICT (date) DO UPDATE SET
            is_holiday   = EXCLUDED.is_holiday,
            is_short_day = EXCLUDED.is_short_day
    """
    with conn.cursor() as cur:
        cur.executemany(sql, rows)
    return len(rows)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Скрейпинг производственного календаря РФ в features.calendar")
    parser.add_argument(
        "--year",
        nargs="+",
        type=int,
        default=[2026],
        help="Год(ы) календаря (например: --year 2025 2026)",
    )
    parser.add_argument("--cache-dir", type=Path, default=DEFAULT_CACHE_DIR, help="Каталог для кэша HTML")
    parser.add_argument("--force-refresh", action="store_true", help="Игнорировать локальный кэш")
    parser.add_argument("--dry-run", action="store_true", help="Только скачать и разобрать, без записи в БД")
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    years = list(dict.fromkeys(args.year))
    all_days: list[CalendarDay] = []
    for year in years:
        html = fetch_calendar_html(year, cache_dir=args.cache_dir, force_refresh=args.force_refresh)
        days = parse_calendar_html(html, year=year)
        holidays = sum(1 for d in days if d.is_holiday)
        short_days = sum(1 for d in days if d.is_short_day)
        log.info(
            "Parsed %d days for %d (holidays=%d, short_days=%d)",
            len(days),
            year,
            holidays,
            short_days,
        )
        all_days.extend(days)

    if not args.dry_run:
        with connect() as conn:
            n = upsert_calendar(conn, all_days)
            log.info("Upserted %d rows into features.calendar", n)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
