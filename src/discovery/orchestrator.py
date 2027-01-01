from __future__ import annotations

import logging
import argparse
import re
import sys
import threading
import time
import traceback
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
import pandas as pd

from src.discovery.config import load_config
from src.discovery import cleaning
from src.discovery.inbox import InboxSource
from src.discovery.sources.jobspy_source import LinkedinSource, IndeedSource
from src.discovery.sources.jsearch_source import JSearchSource
from src.discovery.sources.ats.greenhouse import GreenhouseSource
from src.discovery.sources.ats.lever import LeverSource
from src.discovery.sources.ats.ashby import AshbySource
from src.discovery.sources.ats.registry import ATS_SOURCE_NAMES
from src.discovery.schema import validate_frame, COLUMNS
from src import verticals
from src.parquet_io import write_parquet
from src import paths

log = logging.getLogger(__name__)

REPO_ROOT = paths.REPO_ROOT
JOBS_RAW = paths.JOBS_RAW
JOBS_RUNS = paths.JOBS_RUNS
JOBS_ROOT = paths.JOBS
PIPELINE = paths.PIPELINE

RUN_ID_FMT = "%Y-%m-%d_%H%M"
# Shards are named "<run_id>_<source>.parquet" and cleaning only reads back the
# ones whose name parses as this shape, so a malformed --resume id scrapes into
# files nothing will ever load.
_RUN_ID_RE = re.compile(r"^\d{4}-\d{2}-\d{2}_\d{4}$")


def current_run_id(now: datetime | None = None) -> str:
    return (now or datetime.now()).strftime(RUN_ID_FMT)

class Context:
    def __init__(self, config, deadline_ts: float):
        self.config = config
        self.deadline_ts = deadline_ts
        self.verticals = verticals.get_config()
        self._stop = threading.Event()

    def stop(self) -> None:
        """Make every running source return at its next deadline check."""
        self._stop.set()

    @property
    def stopped(self) -> bool:
        return self._stop.is_set()

    def deadline_reached(self) -> bool:
        if self.stopped:
            return True
        if self.deadline_ts == 0.0:
            return False
        return time.monotonic() > self.deadline_ts

def get_sources():
    return [InboxSource(), JSearchSource(), LinkedinSource(), IndeedSource(),
            GreenhouseSource(), LeverSource(), AshbySource()]

def _shard_path(run_id: str, source_name: str):
    return JOBS_RAW / f"{run_id}_{source_name}.parquet"

def _batches(sources: list) -> list[list]:
    """One source at a time, except the company boards: each is a different
    host with its own pacing, so they run side by side."""
    boards = [s for s in sources if s.name in ATS_SOURCE_NAMES]
    batches = [[s] for s in sources if s.name not in ATS_SOURCE_NAMES]
    return batches + [boards] if boards else batches

def _run_source(source, ctx: Context, run_id: str, scraped_date) -> list[str]:
    """Fetch one source, write its shard, return its report lines."""
    t0, wall0 = time.monotonic(), time.time()
    try:
        res = source.fetch(ctx)
    except Exception:  # noqa: BLE001 — deliberate per-source containment
        # Broad on purpose: one source's crash must not cost the other
        # five their shards. No shard is written, so --resume retries it.
        log.exception("Source %s crashed; continuing.", source.name)
        return [
            f"### Source: {source.name}",
            f"Time: {time.monotonic() - t0:.1f}s",
            "**CRASHED** — no shard written, source skipped this run",
            "```",
            traceback.format_exc().rstrip(),
            "```",
            "",
        ]
    dur = time.monotonic() - t0
    asleep = time.time() - wall0 - dur

    if ctx.stopped:
        # Cut short by an interrupt: no shard, so --resume polls it in full.
        return [f"### Source: {source.name}", "**INTERRUPTED** — no shard written", ""]

    if res.rows:
        df = pd.DataFrame(res.rows)
        df["ingested_run_id"] = run_id
        df["scraped_date"] = scraped_date
    else:
        df = pd.DataFrame(columns=COLUMNS + ["ingested_run_id", "scraped_date"])
    df = validate_frame(df)
    write_parquet(df, _shard_path(run_id, source.name))

    lines = [f"### Source: {source.name}", f"Time: {dur:.1f}s"]
    if asleep > 60:
        lines.append(f"Computer asleep for a further {asleep / 60:.0f} min")
    if df.empty:
        if source.name == "manual":
            lines.append("ZERO rows (inbox empty)")
        else:
            lines.append("ZERO rows (likely rate-limited or no results)")
    else:
        lines.append(f"Rows: {len(df)}")
    if res.errors:
        lines.append("Errors:")
        lines.extend(f"- {e}" for e in res.errors)
    lines.extend(res.report_lines or [])
    lines.append("")
    return lines

def _run_batch(batch: list, ctx: Context, run_id: str, scraped_date,
               report_lines: list[str]) -> None:
    """Run a batch, appending report lines in batch order. A failure outside
    fetch() propagates, after the other sources in the batch have finished."""
    if len(batch) == 1:
        report_lines.extend(_run_source(batch[0], ctx, run_id, scraped_date))
        return
    with ThreadPoolExecutor(max_workers=len(batch)) as pool:
        futures = [pool.submit(_run_source, s, ctx, run_id, scraped_date) for s in batch]
        try:
            failure = None
            for future in futures:
                try:
                    report_lines.extend(future.result())
                except Exception as e:  # noqa: BLE001 — re-raised below
                    failure = failure or e
            if failure:
                raise failure
        except KeyboardInterrupt:
            # Leaving the pool waits for its threads, which could be hours.
            ctx.stop()
            raise

def main(args=None):
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    parser = argparse.ArgumentParser()
    parser.add_argument("--resume", type=str, metavar="YYYY-MM-DD_HHMM",
                        help="Resume run ID")
    parsed = parser.parse_args(args)

    if parsed.resume is not None and not _RUN_ID_RE.match(parsed.resume):
        sys.exit(f"ERROR: --resume {parsed.resume!r} is not a run id. "
                 "Expected YYYY-MM-DD_HHMM, as printed by the run being resumed.")

    try:
        config = load_config()
    except (FileNotFoundError, ValueError) as e:
        # load_config is a library function that raises; the CLI is where a bad
        # config becomes a one-line message and a nonzero exit.
        sys.exit(f"ERROR: {e}")

    start_time = datetime.now()
    run_id = parsed.resume or current_run_id(start_time)
    scraped_date = pd.Timestamp(start_time).normalize()

    # deadline_hours == 0 is the scrape-nothing kill switch: no source runs, and
    # the finally below still rebuilds clean.parquet from the existing window.
    # deadline_ts is only meaningful when it is positive, and deadline_reached()
    # reads 0.0 as "no deadline set" for exactly the case that never scrapes.
    scrape_enabled = config.deadline_hours > 0
    # Monotonic, not wall clock: on macOS and Linux it pauses while the computer
    # sleeps, so a closed lid does not use up the scrape.
    deadline_ts = time.monotonic() + config.deadline_hours * 3600 if scrape_enabled else 0.0

    ctx = Context(config=config, deadline_ts=deadline_ts)

    JOBS_RAW.mkdir(parents=True, exist_ok=True)
    JOBS_RUNS.mkdir(parents=True, exist_ok=True)

    report_lines = [
        f"# Run {run_id}",
        "",
        "## Discovery",
        "",
        f"Raw archive: `{JOBS_RAW.relative_to(REPO_ROOT) if JOBS_RAW.is_relative_to(REPO_ROOT) else JOBS_RAW}`",
        "",
    ]

    health_path = JOBS_ROOT / "universe_health.parquet"
    if health_path.exists():
        try:
            health_df = pd.read_parquet(health_path)
            pruned_count = health_df["pruned_at"].notna().sum()
            report_lines.append(f"Universe Health: {pruned_count} companies pruned (3x dead board)")
            report_lines.append("")
        except (OSError, ValueError, KeyError) as e:
            log.warning("Could not read universe health for report: %s", e)

    # Everything above is the run preamble; a resume appends only what follows.
    preamble_len = len(report_lines)

    sources = get_sources()
    fixed_order = ["manual", "jsearch", "linkedin", "indeed", "greenhouse", "lever", "ashby"]

    enabled_sources = []
    source_map = {s.name: s for s in sources}
    for name in fixed_order:
        if name == "manual":
            if name in source_map:
                enabled_sources.append(source_map[name])
        else:
            if name in config.sources and config.sources[name].enabled:
                if name in source_map:
                    enabled_sources.append(source_map[name])

    if not scrape_enabled:
        log.info("deadline_hours == 0 — skipping every source, cleaning only.")
        report_lines.append("**deadline_hours == 0** — no source polled this run.")
        enabled_sources = []

    try:
        for batch in _batches(enabled_sources):
            pending = []
            for source in batch:
                if parsed.resume and _shard_path(run_id, source.name).exists():
                    log.info("Skipping %s, shard exists.", source.name)
                else:
                    pending.append(source)
            if not pending:
                continue

            _run_batch(pending, ctx, run_id, scraped_date, report_lines)

            if ctx.deadline_reached():
                names = ", ".join(s.name for s in pending)
                report_lines.append(f"**DEADLINE REACHED** after {names}.")
                break

    finally:
        report_path = JOBS_RUNS / f"{run_id}.md"

        if parsed.resume and report_path.exists():
            report_path.write_text(
                report_path.read_text(encoding="utf-8") + "\n" + "\n".join(report_lines[preamble_len:]) + "\n",
                encoding="utf-8",
            )
        else:
            report_path.write_text("\n".join(report_lines) + "\n", encoding="utf-8")

        cleaning.run(
            run_id=run_id,
            raw_dir=JOBS_RAW,
            clean_dir=JOBS_ROOT,
            runs_dir=JOBS_RUNS,
            pipeline_dir=PIPELINE,
        )

    return 0
