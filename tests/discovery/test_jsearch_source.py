"""JSearchSource: mapping, key handling and request limits. requests.get is
patched everywhere, so no test can reach the network."""
from __future__ import annotations

import json
import logging
from datetime import date, datetime

import pandas as pd
import pytest
import requests

from src.discovery.config import JSearchConfig
from src.discovery.schema import validate_frame
from src.discovery.sources import jsearch_source as js

KEY = "invented-key-123"
FRIDAY = datetime(2027, 1, 1, 9)
SATURDAY = datetime(2027, 1, 2, 9)
MONDAY = datetime(2027, 1, 4, 9)
MONTH_END = datetime(2027, 1, 31, 9)
NEXT_MONTH = datetime(2027, 2, 1, 9)


class _Ctx:
    def __init__(self, deadline=False, **settings):
        settings.setdefault("queries", ["widgets"])
        source = type("S", (), {"pacing_seconds": 0.0})
        self.config = type("C", (), {
            "sources": {"jsearch": source}, "jsearch": JSearchConfig(**settings)})
        self._deadline = deadline

    def deadline_reached(self):
        return self._deadline


class _Resp:
    def __init__(self, payload=None, status=200):
        self.status_code = status
        self._payload = payload

    def json(self):
        if self._payload is None:
            raise ValueError("no JSON")
        return self._payload


def _job(**over):
    return {
        "job_title": "Widget Assembly Consultant", "employer_name": "Acme",
        "job_apply_link": "https://example.com/1", "job_description": "d" * 3000,
        "job_location": "Austin, TX", "job_is_remote": False,
        "job_posted_at_datetime_utc": "2026-12-31T19:00:00.000Z",
        "job_min_salary": 100000, "job_max_salary": 120000,
        "job_employment_type": "Full-time", **over}


def _payload(*jobs):
    return {"status": "OK", "data": {"jobs": list(jobs), "cursor": "x"}}


@pytest.fixture
def api(monkeypatch):
    """Records each call; `responses` are used in order, the last repeating."""
    class Api:
        calls: list = []
        responses: list = [_Resp(_payload(_job()))]

    api = Api()
    api.calls = []

    def fake_get(url, **kw):
        api.calls.append({"url": url, **kw})
        r = api.responses[min(len(api.calls), len(api.responses)) - 1]
        if isinstance(r, Exception):
            raise r
        return r

    monkeypatch.setattr(js.requests, "get", fake_get)
    monkeypatch.setattr(js, "_now", lambda: FRIDAY)
    monkeypatch.setenv(js.KEY_NAME, KEY)
    return api


def _usage():
    return json.loads(js.USAGE_PATH.read_text(encoding="utf-8"))


def _pages(api):
    return [c["params"]["num_pages"] for c in api.calls]


# --- mapping ---------------------------------------------------------

def test_maps_a_job_to_a_row(api):
    res = js.JSearchSource().fetch(_Ctx())
    row, = res.rows
    assert row == {
        "site": "jsearch", "company": "Acme", "title": "Widget Assembly Consultant",
        "location": "Austin, TX", "job_url": "https://example.com/1",
        "job_url_direct": "https://example.com/1", "description": "d" * 3000,
        "date_posted": date(2026, 12, 31), "is_remote": False,
        "min_amount": 100000, "max_amount": 120000, "currency": "",
        "job_type": "Full-time", "job_level": "",
        "vertical": row["vertical"], "vertical_set_by": "",
    }
    assert row["vertical"]
    df = pd.DataFrame(res.rows)
    df["ingested_run_id"] = "r"
    df["scraped_date"] = pd.Timestamp(FRIDAY)
    validate_frame(df)


def test_remote_anywhere_reads_as_remote():
    remote, onsite, placed = js.jsearch_rows(_payload(
        _job(job_location="Anywhere", job_is_remote=True),
        _job(job_location="Anywhere"),
        _job(job_is_remote=True)))
    assert (remote["location"], remote["is_remote"]) == ("Remote", True)
    assert onsite["location"] == "Anywhere"
    assert placed["location"] == "Austin, TX"


def test_missing_fields_do_not_crash():
    rows = js.jsearch_rows(_payload(
        {"job_title": "T", "job_apply_link": "https://example.com/2"},
        _job(job_title=None), _job(job_apply_link=None), "not a job"))
    assert len(rows) == 1
    assert rows[0]["description"] == "" and rows[0]["date_posted"] is None


def test_unclassified_titles_are_dropped(api):
    api.responses = [_Resp(_payload(_job(), _job(job_title="Pastry Chef")))]
    res = js.JSearchSource().fetch(_Ctx())
    assert [r["title"] for r in res.rows] == ["Widget Assembly Consultant"]
    assert any("2 fetched, 1 kept" in line for line in res.report_lines)


# --- request ---------------------------------------------------------

@pytest.mark.parametrize("now, expected", [
    (MONDAY, "3days"), (FRIDAY, "today"), (SATURDAY, "today")])
def test_request_and_date_filter(api, monkeypatch, now, expected):
    monkeypatch.setattr(js, "_now", lambda: now)
    js.JSearchSource().fetch(_Ctx(pages_per_query=2))
    call, = api.calls
    assert call["url"] == js.API_URL
    assert call["params"] == {"query": "widgets", "country": "us", "num_pages": 2,
                              "date_posted": expected}
    assert call["headers"] == {"x-api-key": KEY}
    assert call["allow_redirects"] is False


def test_deadline_sends_nothing(api):
    js.JSearchSource().fetch(_Ctx(deadline=True))
    assert api.calls == []


# --- key -------------------------------------------------------------

def test_missing_key_skips_with_a_report_line(api, monkeypatch):
    monkeypatch.delenv(js.KEY_NAME)
    res = js.JSearchSource().fetch(_Ctx())
    assert (res.rows, res.errors, api.calls) == ([], [], [])
    assert "JSEARCH_API_KEY is not set" in res.report_lines[0]
    assert not js.USAGE_PATH.exists()


@pytest.mark.parametrize("line", [
    f"JSEARCH_API_KEY={KEY}", f'export JSEARCH_API_KEY="{KEY}"  # mine',
    f"JSEARCH_API_KEY = '{KEY}'", f"JSEARCH_API_KEY={KEY} # mine"])
def test_key_from_env_file(monkeypatch, line):
    monkeypatch.delenv(js.KEY_NAME, raising=False)
    js.ENV_PATH.write_text(f"# JSEARCH_API_KEY=old\nOTHER=x\n{line}\n", encoding="utf-8")
    assert js.load_api_key() == KEY


def test_environment_wins_over_env_file(monkeypatch):
    js.ENV_PATH.write_text("JSEARCH_API_KEY=from-file\n", encoding="utf-8")
    monkeypatch.setenv(js.KEY_NAME, KEY)
    assert js.load_api_key() == KEY


def test_key_is_never_reported_or_logged(api, caplog):
    caplog.set_level(logging.DEBUG)
    api.responses = [requests.exceptions.InvalidHeader(f"bad header {KEY}"),
                     _Resp(status=500), _Resp(_payload(_job()))]
    res = js.JSearchSource().fetch(_Ctx(queries=["a", "b", "c"]))
    assert len(res.errors) == 2
    assert KEY not in " ".join(res.errors + res.report_lines) + caplog.text
    assert KEY not in js.USAGE_PATH.read_text(encoding="utf-8")


def test_no_queries_sends_nothing(api):
    res = js.JSearchSource().fetch(_Ctx(queries=[]))
    assert api.calls == []
    assert "no jsearch queries" in res.report_lines[0]


# --- bad responses ---------------------------------------------------

@pytest.mark.parametrize("bad", [
    _Resp(None), _Resp([]), _Resp({"data": None}), _Resp({"data": {"jobs": "x"}}),
    _Resp(status=500), _Resp(status=302), requests.ConnectionError("down")])
def test_a_bad_response_costs_one_query_and_is_not_retried(api, bad):
    api.responses = [bad, _Resp(_payload(_job()))]
    res = js.JSearchSource().fetch(_Ctx(queries=["a", "b"]))
    assert [c["params"]["query"] for c in api.calls] == ["a", "b"]
    assert len(res.errors) == 1 and "query='a'" in res.errors[0]
    assert len(res.rows) == 1
    assert _usage()["day_count"] == 2  # the failed request still counts


@pytest.mark.parametrize("status", [401, 403, 429])
def test_a_refusal_stops_the_source(api, status):
    api.responses = [_Resp(status=status)]
    res = js.JSearchSource().fetch(_Ctx(queries=["a", "b"]))
    assert len(api.calls) == 1
    assert f"HTTP {status}" in res.errors[0]
    assert any("refused" in line for line in res.report_lines)


# --- limits ----------------------------------------------------------

def test_daily_limit_stops_cleanly_and_shrinks_the_last_query(api):
    res = js.JSearchSource().fetch(
        _Ctx(queries=["a", "b", "c"], pages_per_query=2, daily_limit=3))
    assert _pages(api) == [2, 1]
    assert any("daily limit reached (3/3" in line for line in res.report_lines)
    assert res.errors == [] and len(res.rows) == 2

    js.JSearchSource().fetch(_Ctx(daily_limit=3))  # a second run the same day
    assert len(api.calls) == 2


def test_monthly_limit_holds_across_days(api, monkeypatch):
    js.save_usage(FRIDAY, 1, 189)
    monkeypatch.setattr(js, "_now", lambda: MONTH_END)
    res = js.JSearchSource().fetch(_Ctx(queries=["a", "b"], pages_per_query=2))
    assert _pages(api) == [1]
    assert any("monthly limit reached (190/190" in line for line in res.report_lines)


def test_counts_reset_by_day_and_month():
    js.save_usage(MONTH_END, 8, 100)
    assert js.load_usage(MONTH_END) == (8, 100)
    assert js.load_usage(SATURDAY) == (0, 100)
    assert js.load_usage(NEXT_MONTH) == (0, 0)


def test_request_is_counted_before_it_is_sent(api, monkeypatch):
    seen = []
    monkeypatch.setattr(js.requests, "get",
                        lambda *a, **k: seen.append(_usage()) or _Resp(_payload()))
    js.JSearchSource().fetch(_Ctx(pages_per_query=2))
    assert seen == [{"day": "2027-01-01", "day_count": 2,
                     "month": "2027-01", "month_count": 2}]


@pytest.mark.parametrize("text", [
    "", "{", "[]", "{}",
    '{"day": "2027-01-01", "day_count": -5, "month": "2027-01", "month_count": 0}'])
def test_unreadable_usage_file_sends_nothing(api, text):
    js.USAGE_PATH.write_text(text, encoding="utf-8")
    res = js.JSearchSource().fetch(_Ctx())
    assert api.calls == []
    assert len(res.errors) == 1
    assert js.USAGE_PATH.read_text(encoding="utf-8") == text


def test_unwritable_usage_file_sends_nothing(api, monkeypatch):
    def fail(*a):
        raise PermissionError("read-only")
    monkeypatch.setattr(js.os, "replace", fail)
    res = js.JSearchSource().fetch(_Ctx())
    assert api.calls == []
    assert "cannot write" in res.errors[0]
