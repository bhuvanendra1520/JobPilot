"""List jobs/clean.parquet rows posted within a recent window, freshest first.

    uv run python scripts/recent_jobs.py [--hours N] [--vertical NAME]
        [--min-fit N] [--tailor-only]

Deterministic (R7): a parquet read, a date filter, a merge against
jobs/scored.parquet where a judgment exists, and a print. No LLM calls, no
writes -- this never touches clean.parquet, scored.parquet, or state.yaml.

`posted_date` is set by the source at scrape time; JobSpy (LinkedIn/Indeed)
rows carry a real date, but many ATS-board rows (Greenhouse/Lever/Ashby) have
no explicit posted_date and are cleaning-exempt from staleness for that
reason (see src/discovery/cleaning.py STALENESS_EXEMPT_SOURCES). Those rows
are always EXCLUDED here, not included as a false "recent" -- there is no way
to tell whether an undated board row is a minute old or a month old.

`posted_date` is day-granularity (midnight timestamps) for every source, so
the window is measured back from today's midnight, not the exact wall clock
-- "--hours 24" means "today or yesterday," not "the last 24 wall-clock
hours," since the data cannot resolve anything finer than a day anyway.
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src import paths  # noqa: E402


def recent_jobs(
    hours: float,
    vertical: str | None = None,
    min_fit: float | None = None,
    tailor_only: bool = False,
    clean_path: Path = paths.CLEAN,
    scored_path: Path = paths.SCORED,
    now: pd.Timestamp | None = None,
) -> pd.DataFrame:
    if not clean_path.exists():
        raise FileNotFoundError(f"{clean_path} missing -- run discovery first.")
    clean = pd.read_parquet(clean_path)
    now = pd.Timestamp.now() if now is None else pd.Timestamp(now)
    # posted_date is day-granularity (midnight timestamps) for every source,
    # so the cutoff is measured from today's midnight, not the exact wall
    # clock -- otherwise "past 24h" silently loses yesterday's postings the
    # moment it's afternoon, even though nothing more recent exists yet.
    cutoff = now.normalize() - pd.Timedelta(hours=hours)

    df = clean[~clean["posted_date_missing"] & (clean["posted_date"] >= cutoff)].copy()
    # clean.parquet carries its own placeholder fit_score/sponsorship_label
    # (NaN/"unknown", set by init_claude_columns and never updated in place);
    # scored.parquet is the authoritative post-/score version. Drop the
    # placeholders so the merge below doesn't suffix both into *_x/*_y.
    df = df.drop(columns=["fit_score", "sponsorship_label"])

    if scored_path.exists():
        scored_cols = [
            "job_id", "fit_score", "suggested_action", "sponsorship_label",
        ]
        scored = pd.read_parquet(scored_path)[scored_cols]
        df = df.merge(scored, on="job_id", how="left")
    else:
        for c in ("fit_score", "suggested_action", "sponsorship_label"):
            df[c] = pd.NA

    if vertical:
        df = df[df["vertical"] == vertical]
    if min_fit is not None:
        df = df[df["fit_score"].fillna(-1) >= min_fit]
    if tailor_only:
        df = df[
            (df["suggested_action"] == "tailor")
            & (df["sponsorship_label"] != "ineligible")
        ]

    return df.sort_values(
        by=["posted_date", "fit_score"], ascending=[False, False], na_position="last",
    )


def _fmt_fit(v) -> str:
    return "unscored" if pd.isna(v) else f"{v:.0f}"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--hours", type=float, default=24.0,
                        help="lookback window in hours (default: %(default)s)")
    parser.add_argument("--vertical", default=None,
                        help="restrict to one configured vertical")
    parser.add_argument("--min-fit", type=float, default=None,
                        help="only rows with fit_score >= this (unscored rows excluded if set)")
    parser.add_argument("--tailor-only", action="store_true",
                        help="only suggested_action=tailor and not sponsorship-ineligible")
    args = parser.parse_args(argv)

    try:
        df = recent_jobs(
            hours=args.hours, vertical=args.vertical, min_fit=args.min_fit,
            tailor_only=args.tailor_only,
        )
    except FileNotFoundError as e:
        print(f"ERROR: {e}")
        return 1

    if df.empty:
        print(f"No rows posted in the last {args.hours:g}h match the filters.")
        return 0

    print(f"{len(df)} row(s) posted in the last {args.hours:g}h:\n")
    for _, r in df.iterrows():
        print(f"{r['job_id']}  fit={_fmt_fit(r['fit_score'])}  "
              f"[{r.get('suggested_action') or 'unscored'}]  "
              f"{r['company']} — {r['title']}")
        print(f"    posted={r['posted_date']}  vertical={r['vertical']}  "
              f"source={r['source']}  sponsorship={r.get('sponsorship_label') or 'unknown'}")
        print(f"    {r['url']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
