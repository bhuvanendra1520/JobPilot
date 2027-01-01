import threading
import time

import pytest
import pandas as pd
from pathlib import Path
import json

from src.discovery.orchestrator import main
from src.discovery import inbox, orchestrator
from src.discovery.schema import make_row
from src.discovery.sources.base import SourceResult

def test_resume_skips_existing_shard(tmp_path, monkeypatch):
    monkeypatch.setattr(orchestrator, "REPO_ROOT", tmp_path)
    monkeypatch.setattr(orchestrator, "JOBS_RAW", tmp_path / "jobs" / "raw")
    monkeypatch.setattr(orchestrator, "JOBS_RUNS", tmp_path / "jobs" / "runs")
    monkeypatch.setattr(orchestrator, "JOBS_ROOT", tmp_path / "jobs")
    monkeypatch.setattr(orchestrator, "PIPELINE", tmp_path / "pipeline")

    (tmp_path / "jobs" / "raw").mkdir(parents=True)
    today_str = pd.Timestamp.today().strftime("%Y-%m-%d_0000")
    # mock a shard for 'manual'
    pd.DataFrame([{"site": "manual"}]).to_parquet(tmp_path / "jobs" / "raw" / f"{today_str}_manual.parquet")

    class MockConfig:
        deadline_hours = 6.0
        sources = {}
        location_allowlist = None
        raw_retention_days = 30

    monkeypatch.setattr("src.discovery.orchestrator.load_config", lambda: MockConfig())

    # Run with resume
    main(["--resume", today_str])

    # Assert manual shard wasn't overwritten
    df = pd.read_parquet(tmp_path / "jobs" / "raw" / f"{today_str}_manual.parquet")
    assert len(df) == 1
    assert "ingested_run_id" not in df.columns # Mock was untouched

def test_deadline_hours_zero_no_fetch(tmp_path, monkeypatch):
    monkeypatch.setattr(orchestrator, "REPO_ROOT", tmp_path)
    monkeypatch.setattr(orchestrator, "JOBS_RAW", tmp_path / "jobs" / "raw")
    monkeypatch.setattr(orchestrator, "JOBS_RUNS", tmp_path / "jobs" / "runs")
    monkeypatch.setattr(orchestrator, "JOBS_ROOT", tmp_path / "jobs")
    monkeypatch.setattr(orchestrator, "PIPELINE", tmp_path / "pipeline")

    class MockConfig:
        deadline_hours = 0.0
        sources = {}
        location_allowlist = None
        raw_retention_days = 30

    monkeypatch.setattr("src.discovery.orchestrator.load_config", lambda: MockConfig())

    main([])

    raw_dir = tmp_path / "jobs" / "raw"
    assert len(list(raw_dir.glob("*.parquet"))) == 0 # no shard generated

class _CrashingSource:
    name = "manual"
    def fetch(self, ctx):
        raise ValueError("Expecting value: line 1 column 1 (char 0)")

class _WorkingSource:
    name = "linkedin"
    def fetch(self, ctx):
        row = make_row(site="linkedin", company="Acme AI", title="Widget Assembly Consultant",
                       job_url="https://x/1", description="a" * 250)
        row["vertical"] = "example_primary"
        return SourceResult([row], [], [])

def test_crashing_source_does_not_stop_later_sources(tmp_path, monkeypatch):
    monkeypatch.setattr(orchestrator, "REPO_ROOT", tmp_path)
    monkeypatch.setattr(orchestrator, "JOBS_RAW", tmp_path / "jobs" / "raw")
    monkeypatch.setattr(orchestrator, "JOBS_RUNS", tmp_path / "jobs" / "runs")
    monkeypatch.setattr(orchestrator, "JOBS_ROOT", tmp_path / "jobs")
    monkeypatch.setattr(orchestrator, "PIPELINE", tmp_path / "pipeline")

    class MockSourceConfig:
        enabled = True
        pacing_seconds = 0

    class MockConfig:
        deadline_hours = 6.0
        sources = {"linkedin": MockSourceConfig()}
        location_allowlist = None
        raw_retention_days = 30

    monkeypatch.setattr("src.discovery.orchestrator.load_config", lambda: MockConfig())
    monkeypatch.setattr(orchestrator, "get_sources",
                        lambda: [_CrashingSource(), _WorkingSource()])

    main([])

    raw_dir = tmp_path / "jobs" / "raw"
    # No shard for the crashed source, so --resume retries it.
    assert list(raw_dir.glob("*_manual.parquet")) == []
    linkedin_shards = list(raw_dir.glob("*_linkedin.parquet"))
    assert len(linkedin_shards) == 1
    assert len(pd.read_parquet(linkedin_shards[0])) == 1

    report = next((tmp_path / "jobs" / "runs").glob("*.md")).read_text(encoding="utf-8")
    assert "**CRASHED**" in report
    assert "ValueError" in report          # full traceback, not just the message
    assert "in fetch" in report
    # The finally still rebuilt clean.parquet from the surviving shards.
    assert (tmp_path / "jobs" / "clean.parquet").exists()

def test_inbox_clip_reaches_clean_with_its_chosen_lane(tmp_path, monkeypatch):
    """The real inbox source against the real frame check: reading a clip moves
    it out of inbox/, so a rejected frame would lose it."""
    for name, path in {"REPO_ROOT": tmp_path, "JOBS_RAW": tmp_path / "jobs" / "raw",
                       "JOBS_RUNS": tmp_path / "jobs" / "runs",
                       "JOBS_ROOT": tmp_path / "jobs",
                       "PIPELINE": tmp_path / "pipeline"}.items():
        monkeypatch.setattr(orchestrator, name, path)
    monkeypatch.setattr(inbox, "INBOX", tmp_path / "inbox")
    (tmp_path / "inbox").mkdir()
    (tmp_path / "inbox" / "clip.md").write_text(
        "---\ncompany: Acme AI\ntitle: Widget Engineer\nurl: https://x/1\n"
        "vertical: example_secondary\n---\n" + "duties " * 60, encoding="utf-8")

    class MockConfig:
        deadline_hours = 6.0
        sources = {}
        location_allowlist = None
        raw_retention_days = 30

    monkeypatch.setattr("src.discovery.orchestrator.load_config", lambda: MockConfig())
    monkeypatch.setattr(orchestrator, "get_sources", lambda: [inbox.InboxSource()])

    main([])

    clean = pd.read_parquet(tmp_path / "jobs" / "clean.parquet")
    assert clean["vertical"].tolist() == ["example_secondary"]


def test_zero_rows_writes_audit_parquet(tmp_path, monkeypatch):
    monkeypatch.setattr(orchestrator, "REPO_ROOT", tmp_path)
    monkeypatch.setattr(orchestrator, "JOBS_RAW", tmp_path / "jobs" / "raw")
    monkeypatch.setattr(orchestrator, "JOBS_RUNS", tmp_path / "jobs" / "runs")
    monkeypatch.setattr(orchestrator, "JOBS_ROOT", tmp_path / "jobs")
    monkeypatch.setattr(orchestrator, "PIPELINE", tmp_path / "pipeline")

    # Empty inbox, will return 0 rows for manual
    monkeypatch.setattr("src.discovery.inbox.INBOX", tmp_path / "inbox")

    class MockConfig:
        deadline_hours = 6.0
        sources = {}
        location_allowlist = None
        raw_retention_days = 30

    monkeypatch.setattr("src.discovery.orchestrator.load_config", lambda: MockConfig())

    main([])

    raw_dir = tmp_path / "jobs" / "raw"
    shards = list(raw_dir.glob("*_manual.parquet"))
    assert len(shards) == 1
    df = pd.read_parquet(shards[0])
    assert len(df) == 0
    assert "site" in df.columns
    assert "title" in df.columns
    assert "scraped_date" in df.columns

# ---------------------------------------------------------------------
# The finally-block cleaning guarantee + the mid-loop deadline break
# ---------------------------------------------------------------------

@pytest.fixture
def paths(tmp_path, monkeypatch):
    """Redirect every path the orchestrator writes to."""
    monkeypatch.setattr(orchestrator, "REPO_ROOT", tmp_path)
    monkeypatch.setattr(orchestrator, "JOBS_RAW", tmp_path / "jobs" / "raw")
    monkeypatch.setattr(orchestrator, "JOBS_RUNS", tmp_path / "jobs" / "runs")
    monkeypatch.setattr(orchestrator, "JOBS_ROOT", tmp_path / "jobs")
    monkeypatch.setattr(orchestrator, "PIPELINE", tmp_path / "pipeline")
    return tmp_path


def _mock_config(deadline_hours=6.0, **sources):
    class MockSourceConfig:
        enabled = True
        pacing_seconds = 0

    class MockConfig:
        location_allowlist = None
        raw_retention_days = 30

    MockConfig.deadline_hours = deadline_hours
    MockConfig.sources = {name: MockSourceConfig() for name in sources or {"linkedin": 1}}
    return MockConfig()


class _NamedSource:
    """A source that records its calls, with a configurable name/behaviour."""

    def __init__(self, name, rows=1, raises=None):
        self.name = name
        self.rows = rows
        self.raises = raises
        self.calls = 0

    def fetch(self, ctx):
        self.calls += 1
        if self.raises:
            raise self.raises
        out = []
        for i in range(self.rows):
            row = make_row(site=self.name, company=f"Acme {i}",
                           title="Widget Assembly Consultant", job_url=f"https://x/{i}",
                           description="a" * 250)
            row["vertical"] = "example_primary"
            out.append(row)
        return SourceResult(out, [f"{self.name}: ok"], [])


def _spy_cleaning(monkeypatch):
    calls = []
    monkeypatch.setattr(orchestrator.cleaning, "run",
                        lambda **kw: calls.append(kw))
    return calls


def test_cleaning_runs_even_when_the_loop_raises(paths, monkeypatch):
    """The try/finally guarantee: an exception outside the per-source
    except Exception (validate_frame, to_parquet) must still leave a run
    report and a rebuilt clean.parquet behind, and must propagate."""
    monkeypatch.setattr("src.discovery.orchestrator.load_config", _mock_config)
    monkeypatch.setattr(orchestrator, "get_sources",
                        lambda: [_NamedSource("manual")])
    monkeypatch.setattr(orchestrator, "validate_frame",
                        lambda df: (_ for _ in ()).throw(RuntimeError("boom")))
    calls = _spy_cleaning(monkeypatch)

    with pytest.raises(RuntimeError, match="boom"):
        main([])

    assert len(calls) == 1
    report = next((paths / "jobs" / "runs").glob("*.md")).read_text(encoding="utf-8")
    assert "# Run " in report


def test_cleaning_runs_when_to_parquet_raises(paths, monkeypatch):
    monkeypatch.setattr("src.discovery.orchestrator.load_config", _mock_config)
    monkeypatch.setattr(orchestrator, "get_sources",
                        lambda: [_NamedSource("manual")])
    monkeypatch.setattr(pd.DataFrame, "to_parquet",
                        lambda self, *a, **k: (_ for _ in ()).throw(OSError("disk full")))
    calls = _spy_cleaning(monkeypatch)

    with pytest.raises(OSError, match="disk full"):
        main([])

    assert len(calls) == 1


def test_cleaning_runs_when_no_source_is_enabled(paths, monkeypatch):
    """deadline_hours == 0 empties the source list; the finally must still
    rebuild clean.parquet from whatever is already in the window."""
    monkeypatch.setattr("src.discovery.orchestrator.load_config",
                        lambda: _mock_config(deadline_hours=0.0))
    src = _NamedSource("manual")
    monkeypatch.setattr(orchestrator, "get_sources", lambda: [src])
    calls = _spy_cleaning(monkeypatch)

    assert main([]) == 0
    assert src.calls == 0
    assert len(calls) == 1


def test_cleaning_receives_the_run_id_and_redirected_dirs(paths, monkeypatch):
    monkeypatch.setattr("src.discovery.orchestrator.load_config", _mock_config)
    monkeypatch.setattr(orchestrator, "get_sources",
                        lambda: [_NamedSource("manual")])
    calls = _spy_cleaning(monkeypatch)

    main(["--resume", "2026-01-01_0000"])

    assert calls[0]["run_id"] == "2026-01-01_0000"
    assert calls[0]["raw_dir"] == paths / "jobs" / "raw"
    assert calls[0]["clean_dir"] == paths / "jobs"
    assert calls[0]["runs_dir"] == paths / "jobs" / "runs"
    assert calls[0]["pipeline_dir"] == paths / "pipeline"


def test_a_raising_cleaning_run_propagates(paths, monkeypatch):
    """Cleaning is the last thing standing between a scrape and
    clean.parquet — a failure there must not be swallowed."""
    monkeypatch.setattr("src.discovery.orchestrator.load_config", _mock_config)
    monkeypatch.setattr(orchestrator, "get_sources",
                        lambda: [_NamedSource("manual")])
    monkeypatch.setattr(orchestrator.cleaning, "run",
                        lambda **kw: (_ for _ in ()).throw(ValueError("bad shard")))

    with pytest.raises(ValueError, match="bad shard"):
        main([])


def test_deadline_reached_breaks_before_the_next_source(paths, monkeypatch):
    """The mid-loop break: source 1 runs to completion, then the budget is
    spent, so source 2 is never fetched."""
    monkeypatch.setattr("src.discovery.orchestrator.load_config",
                        lambda: _mock_config(deadline_hours=1e-9, linkedin=1))
    first, second = _NamedSource("manual"), _NamedSource("linkedin")
    monkeypatch.setattr(orchestrator, "get_sources", lambda: [first, second])
    _spy_cleaning(monkeypatch)

    main([])

    assert first.calls == 1
    assert second.calls == 0
    report = next((paths / "jobs" / "runs").glob("*.md")).read_text(encoding="utf-8")
    assert "**DEADLINE REACHED** after manual." in report
    # source 1's shard is still banked
    assert len(list((paths / "jobs" / "raw").glob("*_manual.parquet"))) == 1
    assert list((paths / "jobs" / "raw").glob("*_linkedin.parquet")) == []


def test_deadline_reached_breaks_on_the_crash_path_too(paths, monkeypatch):
    """A crashing source must not outrun the budget: the deadline check is
    repeated inside the except handler."""
    monkeypatch.setattr("src.discovery.orchestrator.load_config",
                        lambda: _mock_config(deadline_hours=1e-9, linkedin=1))
    first = _NamedSource("manual", raises=ValueError("kaboom"))
    second = _NamedSource("linkedin")
    monkeypatch.setattr(orchestrator, "get_sources", lambda: [first, second])
    _spy_cleaning(monkeypatch)

    main([])

    assert first.calls == 1
    assert second.calls == 0
    report = next((paths / "jobs" / "runs").glob("*.md")).read_text(encoding="utf-8")
    assert "**CRASHED**" in report
    assert "**DEADLINE REACHED** after manual." in report


def test_no_deadline_line_when_the_budget_holds(paths, monkeypatch):
    monkeypatch.setattr("src.discovery.orchestrator.load_config",
                        lambda: _mock_config(deadline_hours=6.0, linkedin=1))
    first, second = _NamedSource("manual"), _NamedSource("linkedin")
    monkeypatch.setattr(orchestrator, "get_sources", lambda: [first, second])
    _spy_cleaning(monkeypatch)

    main([])

    assert (first.calls, second.calls) == (1, 1)
    report = next((paths / "jobs" / "runs").glob("*.md")).read_text(encoding="utf-8")
    assert "DEADLINE REACHED" not in report
    assert "manual: ok" in report and "linkedin: ok" in report


def test_resume_appends_to_an_existing_report(paths, monkeypatch):
    """The finally's resume branch appends rather than overwriting, so the
    first run's source lines survive a --resume."""
    monkeypatch.setattr("src.discovery.orchestrator.load_config", _mock_config)
    monkeypatch.setattr(orchestrator, "get_sources",
                        lambda: [_NamedSource("manual")])
    _spy_cleaning(monkeypatch)

    main([])
    run_id = next((paths / "jobs" / "runs").glob("*.md")).stem
    first_text = (paths / "jobs" / "runs" / f"{run_id}.md").read_text(encoding="utf-8")

    # Second pass: the manual shard exists, so resume skips it.
    main(["--resume", run_id])
    text = (paths / "jobs" / "runs" / f"{run_id}.md").read_text(encoding="utf-8")
    assert text.startswith(first_text)
    assert text.count("# Run ") == 1  # header not duplicated


# ---------------------------------------------------------------------
# Time limit across sleep, and company boards polled side by side
# ---------------------------------------------------------------------

BOARDS = ("greenhouse", "lever", "ashby")


def test_time_asleep_does_not_use_up_the_deadline(paths, monkeypatch):
    """A closed lid moves the wall clock but not the monotonic one."""
    monkeypatch.setattr("src.discovery.orchestrator.load_config",
                        lambda: _mock_config(deadline_hours=6.0, linkedin=1))
    real_time, skew = time.time, [0.0]
    monkeypatch.setattr(orchestrator.time, "time", lambda: real_time() + skew[0])

    class _SleptThrough(_NamedSource):
        def fetch(self, ctx):
            skew[0] += 8 * 3600
            return super().fetch(ctx)

    first, second = _SleptThrough("manual"), _NamedSource("linkedin")
    monkeypatch.setattr(orchestrator, "get_sources", lambda: [first, second])
    _spy_cleaning(monkeypatch)

    main([])

    assert second.calls == 1
    report = next((paths / "jobs" / "runs").glob("*.md")).read_text(encoding="utf-8")
    assert "DEADLINE REACHED" not in report
    assert report.count("Computer asleep for a further 480 min") == 1


def test_company_boards_run_side_by_side_after_the_scrapers(paths, monkeypatch):
    """Each board waits for the other two, so a serial run breaks the barrier."""
    monkeypatch.setattr("src.discovery.orchestrator.load_config",
                        lambda: _mock_config(indeed=1, greenhouse=1, lever=1, ashby=1))
    barrier = threading.Barrier(3, timeout=5)
    started = []

    class _Board(_NamedSource):
        def fetch(self, ctx):
            started.append(self.name)
            barrier.wait()
            return super().fetch(ctx)

    class _Scraper(_NamedSource):
        def fetch(self, ctx):
            started.append(self.name)
            return super().fetch(ctx)

    monkeypatch.setattr(orchestrator, "get_sources",
                        lambda: [_Scraper("indeed"), *(_Board(n) for n in BOARDS)])
    _spy_cleaning(monkeypatch)

    main([])

    assert started[0] == "indeed"
    for name in BOARDS:
        assert len(list((paths / "jobs" / "raw").glob(f"*_{name}.parquet"))) == 1
    report = next((paths / "jobs" / "runs").glob("*.md")).read_text(encoding="utf-8")
    assert "CRASHED" not in report
    positions = [report.index(f"### Source: {n}") for n in BOARDS]
    assert positions == sorted(positions)


def test_one_crashing_board_keeps_the_others(paths, monkeypatch):
    monkeypatch.setattr("src.discovery.orchestrator.load_config",
                        lambda: _mock_config(greenhouse=1, lever=1, ashby=1))
    monkeypatch.setattr(orchestrator, "get_sources", lambda: [
        _NamedSource("greenhouse", raises=ValueError("kaboom")),
        _NamedSource("lever"), _NamedSource("ashby")])
    _spy_cleaning(monkeypatch)

    main([])

    raw = paths / "jobs" / "raw"
    assert sorted(p.stem.rsplit("_", 1)[1] for p in raw.glob("*.parquet")) == ["ashby", "lever"]
    report = next((paths / "jobs" / "runs").glob("*.md")).read_text(encoding="utf-8")
    assert report.count("**CRASHED**") == 1


def test_a_shard_write_failure_in_one_board_propagates(paths, monkeypatch):
    """Same contract as a single source, and the other boards are still banked."""
    monkeypatch.setattr("src.discovery.orchestrator.load_config",
                        lambda: _mock_config(greenhouse=1, lever=1))
    monkeypatch.setattr(orchestrator, "get_sources",
                        lambda: [_NamedSource("greenhouse"), _NamedSource("lever")])
    real_write = orchestrator.write_parquet

    def write(df, path, **kw):
        if "greenhouse" in path.name:
            raise OSError("disk full")
        real_write(df, path, **kw)

    monkeypatch.setattr(orchestrator, "write_parquet", write)
    calls = _spy_cleaning(monkeypatch)

    with pytest.raises(OSError, match="disk full"):
        main([])

    assert len(calls) == 1
    assert len(list((paths / "jobs" / "raw").glob("*_lever.parquet"))) == 1


def test_an_interrupted_source_writes_no_shard(paths, monkeypatch):
    """Otherwise --resume would skip a board that was only partly polled."""
    ctx = orchestrator.Context(config=_mock_config(), deadline_ts=0.0)
    (paths / "jobs" / "raw").mkdir(parents=True)

    class _Interrupted(_NamedSource):
        def fetch(self, ctx):
            ctx.stop()
            assert ctx.deadline_reached()
            return super().fetch(ctx)

    lines = orchestrator._run_source(_Interrupted("lever"), ctx, "2026-01-01_0000",
                                     pd.Timestamp("2026-01-01"))

    assert any("INTERRUPTED" in line for line in lines)
    assert list((paths / "jobs" / "raw").glob("*.parquet")) == []


def test_ctrl_c_stops_the_boards_instead_of_waiting_for_them(paths, monkeypatch):
    ctx = orchestrator.Context(config=_mock_config(), deadline_ts=0.0)

    class _Slow(_NamedSource):
        def fetch(self, ctx):
            give_up = time.monotonic() + 5
            while not ctx.deadline_reached():
                assert time.monotonic() < give_up, "never told to stop"
                time.sleep(0.01)
            return super().fetch(ctx)

    class _InterruptedFuture:
        def result(self):
            raise KeyboardInterrupt

    class _Pool(orchestrator.ThreadPoolExecutor):
        def submit(self, *a, **k):
            super().submit(*a, **k)
            return _InterruptedFuture()

    monkeypatch.setattr(orchestrator, "ThreadPoolExecutor", _Pool)
    (paths / "jobs" / "raw").mkdir(parents=True)

    with pytest.raises(KeyboardInterrupt):
        orchestrator._run_batch([_Slow("greenhouse"), _Slow("lever")], ctx,
                                "2026-01-01_0000", pd.Timestamp("2026-01-01"), [])

    assert ctx.stopped
    assert list((paths / "jobs" / "raw").glob("*.parquet")) == []


def test_jsearch_is_registered_and_runs_right_after_manual(paths, monkeypatch):
    assert "jsearch" in {s.name for s in orchestrator.get_sources()}
    monkeypatch.setattr("src.discovery.orchestrator.load_config",
                        lambda: _mock_config(jsearch=1, linkedin=1, indeed=1))
    monkeypatch.setattr(orchestrator, "get_sources", lambda: [
        _NamedSource(n) for n in ("indeed", "linkedin", "jsearch", "manual")])
    _spy_cleaning(monkeypatch)

    main([])

    report = next((paths / "jobs" / "runs").glob("*.md")).read_text(encoding="utf-8")
    order = [line.removeprefix("### Source: ") for line in report.splitlines()
             if line.startswith("### Source: ")]
    assert order == ["manual", "jsearch", "linkedin", "indeed"]
