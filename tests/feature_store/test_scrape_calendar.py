"""Тесты парсера производственного календаря РФ без сети."""

from __future__ import annotations

from datetime import UTC, date, datetime
from pathlib import Path
from unittest.mock import MagicMock

from src.feature_store.scrape_calendar import (
    CalendarDay,
    RateLimiter,
    compute_is_holiday,
    fetch_calendar_html,
    main,
    parse_calendar_html,
)

SAMPLE_CALENDAR_HTML = """
<html>
<body>
  <table class="cal">
    <thead><tr><th colspan="7" class="month">Январь</th></tr></thead>
    <tbody>
      <tr>
        <td class="inactively">29</td>
        <td class="holiday">1</td>
        <td class="holiday">2</td>
        <td class="weekend">10</td>
        <td class="workday">12</td>
      </tr>
    </tbody>
  </table>
  <table class="cal">
    <thead><tr><th colspan="7" class="month">Февраль</th></tr></thead>
    <tbody>
      <tr>
        <td class="preholiday">20*</td>
        <td class="holiday">23</td>
        <td class="workday">24</td>
      </tr>
    </tbody>
  </table>
</body>
</html>
"""


def test_parse_calendar_html_extracts_holidays_and_short_days() -> None:
    days = parse_calendar_html(SAMPLE_CALENDAR_HTML, year=2026)
    by_date = {d.day: d for d in days}

    assert date(2026, 1, 29) not in by_date  # inactively пропускается
    assert by_date[date(2026, 1, 1)] == CalendarDay(date(2026, 1, 1), is_holiday=True, is_short_day=False)
    assert by_date[date(2026, 1, 10)] == CalendarDay(date(2026, 1, 10), is_holiday=True, is_short_day=False)
    assert by_date[date(2026, 1, 12)] == CalendarDay(date(2026, 1, 12), is_holiday=False, is_short_day=False)
    assert by_date[date(2026, 2, 20)] == CalendarDay(date(2026, 2, 20), is_holiday=False, is_short_day=True)
    assert by_date[date(2026, 2, 23)] == CalendarDay(date(2026, 2, 23), is_holiday=True, is_short_day=False)
    assert by_date[date(2026, 2, 24)] == CalendarDay(date(2026, 2, 24), is_holiday=False, is_short_day=False)


def test_compute_is_holiday_uses_calendar_and_weekend_fallback() -> None:
    cal = {d.day: d for d in parse_calendar_html(SAMPLE_CALENDAR_HTML, year=2026)}
    assert compute_is_holiday(datetime(2026, 1, 1, 10, 0, tzinfo=UTC), cal) == 1
    assert compute_is_holiday(datetime(2026, 1, 12, 10, 0, tzinfo=UTC), cal) == 0
    # Воскресенье 2026-03-01 отсутствует в фрагменте -> fallback по выходному дню
    assert compute_is_holiday(date(2026, 3, 1), cal) == 1


def test_fetch_calendar_html_checks_robots_and_caches(tmp_path: Path) -> None:
    robots_resp = MagicMock(status_code=200, text="User-agent: *\nAllow: /\n")
    page_resp = MagicMock(status_code=200, text=SAMPLE_CALENDAR_HTML)
    page_resp.raise_for_status = MagicMock()

    session = MagicMock()
    session.get.side_effect = [robots_resp, page_resp]
    limiter = MagicMock(spec=RateLimiter)

    html = fetch_calendar_html(2026, cache_dir=tmp_path, session=session, rate_limiter=limiter)
    assert "Январь" in html
    assert (tmp_path / "calendar_2026.html").exists()
    assert limiter.wait.call_count == 2

    # Повторный вызов берёт из кэша без HTTP-запросов
    cached_html = fetch_calendar_html(2026, cache_dir=tmp_path, session=session, rate_limiter=limiter)
    assert cached_html == html
    assert session.get.call_count == 2


def test_main_supports_single_and_multiple_years(tmp_path: Path, caplog) -> None:
    (tmp_path / "calendar_2025.html").write_text(SAMPLE_CALENDAR_HTML, encoding="utf-8")
    (tmp_path / "calendar_2026.html").write_text(SAMPLE_CALENDAR_HTML, encoding="utf-8")

    with caplog.at_level("INFO"):
        rc_single = main(["--year", "2026", "--cache-dir", str(tmp_path), "--dry-run"])
        rc_multi = main(["--year", "2025", "2026", "--cache-dir", str(tmp_path), "--dry-run"])

    assert rc_single == 0
    assert rc_multi == 0
    assert "for 2025" in caplog.text
    assert "for 2026" in caplog.text
