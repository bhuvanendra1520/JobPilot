"""JSearch job-search API. Every page costs one request of a small monthly
allowance, so each request is counted on disk before it is sent and none is
retried."""
from __future__ import annotations

import json
import os
import time
from datetime import datetime
from pathlib import Path

import requests

from src import paths
from src.discovery import cleaning
from src.discovery.config import JSearchConfig
from src.discovery.schema import make_row
from src.discovery.sources.ats.base import PAYLOAD_SHAPE_ERRORS, job_items
from src.discovery.sources.ats.http import iso_date
from src.discovery.sources.base import Source, SourceResult

API_URL = "https://api.openwebninja.com/jsearch/search-v2"
KEY_NAME = "JSEARCH_API_KEY"
ENV_PATH = paths.REPO_ROOT / ".env"
USAGE_PATH = paths.JOBS / "jsearch_usage.json"
REQUEST_TIMEOUT = 60
# Bad key, no access, allowance spent: every later query would fail the same way.
FATAL_STATUSES = (401, 403, 429)


class UsageError(Exception):
    """The usage file cannot be trusted, so nothing may be sent."""


class JSearchError(Exception):
    """One query failed. The message never carries headers or response text."""

    def __init__(self, message: str, fatal: bool = False):
        super().__init__(message)
        self.fatal = fatal


def _now() -> datetime:
    return datetime.now()


def _read_env_file(path: Path) -> str:
    try:
        lines = path.read_text(encoding="utf-8").splitlines()
    except (OSError, UnicodeDecodeError):
        return ""
    for line in lines:
        name, sep, value = line.strip().removeprefix("export ").partition("=")
        if not sep or name.strip() != KEY_NAME:
            continue
        value = value.strip()
        if value[:1] in ("'", '"'):
            return value[1:].partition(value[0])[0].strip()
        return value.partition(" #")[0].strip()
    return ""


def load_api_key() -> str:
    return os.environ.get(KEY_NAME, "").strip() or _read_env_file(ENV_PATH)


def date_filter(now: datetime) -> str:
    """Mondays reach back over the weekend."""
    return "3days" if now.weekday() == 0 else "today"


def load_usage(now: datetime) -> tuple[int, int]:
    """(requests today, requests this month)."""
    try:
        data = json.loads(USAGE_PATH.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return 0, 0
    except (OSError, ValueError) as e:
        raise UsageError(f"cannot read {USAGE_PATH.name}: {type(e).__name__}") from e

    if not isinstance(data, dict):
        raise UsageError(f"{USAGE_PATH.name} is not a JSON object")
    for key in ("day", "month"):
        if not isinstance(data.get(key), str):
            raise UsageError(f"{USAGE_PATH.name}: bad {key!r}")
    for key in ("day_count", "month_count"):
        if type(data.get(key)) is not int or data[key] < 0:
            raise UsageError(f"{USAGE_PATH.name}: bad {key!r}")
    return (
        data["day_count"] if data["day"] == f"{now:%Y-%m-%d}" else 0,
        data["month_count"] if data["month"] == f"{now:%Y-%m}" else 0,
    )


def save_usage(now: datetime, day_count: int, month_count: int) -> None:
    tmp = USAGE_PATH.with_name(USAGE_PATH.name + ".tmp")
    try:
        USAGE_PATH.parent.mkdir(parents=True, exist_ok=True)
        tmp.write_text(json.dumps({
            "day": f"{now:%Y-%m-%d}", "day_count": day_count,
            "month": f"{now:%Y-%m}", "month_count": month_count,
        }, indent=2) + "\n", encoding="utf-8")
        os.replace(tmp, USAGE_PATH)
    except OSError as e:
        raise UsageError(f"cannot write {USAGE_PATH.name}: {type(e).__name__}") from e


def reserve_pages(now: datetime, settings: JSearchConfig) -> tuple[int, str]:
    """Count the next query's pages before it is sent. Returns (pages, ""),
    or (0, reason) when a limit is reached."""
    day, month = load_usage(now)
    if month >= settings.monthly_limit:
        return 0, f"monthly limit reached ({month}/{settings.monthly_limit} requests)"
    if day >= settings.daily_limit:
        return 0, f"daily limit reached ({day}/{settings.daily_limit} requests)"
    pages = min(settings.pages_per_query, settings.daily_limit - day,
                settings.monthly_limit - month)
    save_usage(now, day + pages, month + pages)
    return pages, ""


def fetch_page_set(key: str, query: str, pages: int, date_posted: str):
    """One GET, never retried."""
    try:
        resp = requests.get(
            API_URL,
            params={"query": query, "country": "us", "num_pages": pages,
                    "date_posted": date_posted},
            headers={"x-api-key": key},
            timeout=REQUEST_TIMEOUT,
            allow_redirects=False,  # a redirect would carry the key to another host
        )
    except requests.RequestException as e:
        # The type only: an invalid-header error quotes the key. `from None`
        # keeps it out of a logged traceback too.
        raise JSearchError(f"request failed: {type(e).__name__}") from None
    if resp.status_code != 200:
        raise JSearchError(f"HTTP {resp.status_code}",
                           fatal=resp.status_code in FATAL_STATUSES)
    try:
        return resp.json()
    except ValueError:
        raise JSearchError("response is not valid JSON") from None


def _text(value) -> str:
    return value.strip() if isinstance(value, str) else ""


def jsearch_rows(payload) -> list[dict]:
    if not isinstance(payload, dict):
        raise TypeError(f"expected a JSON object, got {type(payload).__name__}")
    rows: list[dict] = []
    for item in job_items(payload.get("data"), "jobs"):
        title = _text(item.get("job_title"))
        url = _text(item.get("job_apply_link"))
        if not title or not url:
            continue
        remote = item.get("job_is_remote") is True
        location = _text(item.get("job_location"))
        if remote and location.lower() in ("", "anywhere"):
            location = "Remote"
        rows.append(make_row(
            site="jsearch",
            company=_text(item.get("employer_name")),
            title=title,
            location=location,
            job_url=url,
            description=_text(item.get("job_description")),
            date_posted=iso_date(item.get("job_posted_at_datetime_utc")),
            is_remote=remote,
            min_amount=item.get("job_min_salary"),
            max_amount=item.get("job_max_salary"),
            job_type=_text(item.get("job_employment_type")),
        ))
    return rows


class JSearchSource(Source):
    name = "jsearch"

    def fetch(self, ctx) -> SourceResult:
        settings = ctx.config.jsearch
        if not settings.queries:
            return SourceResult([], ["Skipped: no jsearch queries in discovery.yaml"], [])
        key = load_api_key()
        if not key:
            return SourceResult(
                [], [f"Skipped: {KEY_NAME} is not set in the environment or .env"], [])

        rows: list[dict] = []
        errors: list[str] = []
        report: list[str] = []
        pacing = ctx.config.sources[self.name].pacing_seconds

        try:
            for i, query in enumerate(settings.queries):
                if ctx.deadline_reached():
                    break
                if i > 0:
                    time.sleep(pacing)

                now = _now()
                pages, reason = reserve_pages(now, settings)
                if not pages:
                    report.append(f"Stopped: {reason}")
                    break

                try:
                    found = jsearch_rows(fetch_page_set(key, query, pages, date_filter(now)))
                except JSearchError as e:
                    errors.append(f"query='{query}': {e}")
                    if e.fatal:
                        report.append("Stopped: the API refused the request")
                        break
                    continue
                except PAYLOAD_SHAPE_ERRORS as e:
                    errors.append(
                        f"query='{query}': unexpected response shape: {type(e).__name__}")
                    continue

                kept = 0
                for row in found:
                    row["vertical"] = cleaning.classify_vertical_from_title(row["title"])
                    if row["vertical"]:
                        rows.append(row)
                        kept += 1
                report.append(
                    f"- query='{query}' pages={pages}: {len(found)} fetched, {kept} kept")

            day, month = load_usage(_now())
            report.append(f"Requests used: {day}/{settings.daily_limit} today, "
                          f"{month}/{settings.monthly_limit} this month")
        except UsageError as e:
            errors.append(str(e))
            report.append("Stopped: request count unavailable, so nothing more was sent")

        return SourceResult(rows, report, errors)
