# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

A personal, human-gated job-search pipeline, sponsorship-aware throughout (the
scoring pre-screen and the outreach disclosure rules both know about it). It scrapes
jobs, scores them against a profile, and generates tailored application material.
Every outward action (applying, sending outreach) is gated on the user; the code
never submits anything.

## Instructions

1. No dated references if not needed, no extra verbose paragraphs explaining why the decision was made. If absolutely needed (in case of A/B tests and similar), a concise one liner is enough.

## The one rule that shapes everything: the determinism boundary (R7)

**No module under `src/` ever calls an LLM.** `src/` is deterministic plumbing:
parquet I/O, config loading, cleaning, linting, docx rendering, state transitions.
All *judgment* (scoring a job, tailoring a resume, writing a cover letter/outreach)
happens inside a slash-command session in `.claude/commands/*.md`, which calls the
`src/` helpers via Bash for the deterministic parts. When editing, keep judging out
of `src/` and keep parquet/state mutation out of the command prose.

A corollary: `src/` is **vertical-agnostic and company-agnostic**. Never
hardcode a vertical name, search term, or company. Those come only from
`profile/*.yaml` and `data/universe/*.csv`.

**R7 and R10 are the only rule codes in this repo.** Every other rule is stated
inline where it applies, by name (`NO-FAB`, `NO-DRIFT`) or in plain words.

## Pipeline

Discovery → cleaning → scoring → application material → tracking. Stage by
stage: the Pipeline section of `README.md`.

### `job_id` is a content hash — treat it as load-bearing

`job_id = sha1(company_normalized + "|" + title_normalized)[:8]`. URL and
`jd_text` are deliberately **excluded** so the id is stable across re-scrapes.
Changing the hash inputs would silently orphan `pipeline/<job_id>/state.yaml` and
`applications/<dir>` keys. Do not add url/jd_text to the hash.

## Verticals: the config spine

A "vertical" is a job lane. `src/verticals.py`
is the single source of truth loader.

- Config lives in `profile/verticals.yaml` (gitignored user data) with a matching
  `profile/verticals/<name>/{rubric.md, tailoring.md}` dir per vertical, plus the
  resume each block's required `resume_file` points at (judges score against it,
  per `score-judge.md`). `verticals-check` fails loud if any of the three is missing.
- The loader is **strict**: every vertical block must have all current required
  keys or it raises `ValueError`. Because `tests/conftest.py` injects the config
  via an autouse fixture, a malformed block errors the *entire* test suite.
- **Two fixture mirrors must stay byte-identical to each other** for tests to
  pass: `tests/fixtures/verticals.yaml` and `tests/discovery/fixtures/verticals.yaml`.
  Any schema change must be mirrored into both in the same change.
  `TestFixtureMirrors` enforces it.
- Consumers must call `verticals.get_config()` **inside function bodies**, never at
  module level, so test injection via `set_config()` always wins.
- Templates for onboarding a new vertical: `profile/*.example.yaml` and
  `profile/verticals/example_*/` (three: primary, secondary, tertiary — the
  fixtures' `default_vertical` is tertiary). Use `/new-vertical`.

> The two `tests/**/fixtures/verticals.yaml` files are **synthetic** — three
> fictional verticals (`example_primary/secondary/tertiary`), no real search
> terms or skill weights. The real config is covered separately by
> `tests/test_real_config_drift.py`, which skips when `profile/verticals.yaml`
> is absent. Keep real strategy out of the fixtures; add real-config assertions
> to the drift test instead, structurally (never pin a real term — it is committed).

## State machine (`/track`)

11 states: `saved, skip, tailored, applied, recruiter_contact, screen, interview,
offer, rejected, withdrawn, ghosted`. Terminal (`offer, rejected, withdrawn,
ghosted`) reject all out-transitions. `/track` is the **sole writer of state
transitions** (R10). `/tailor`, `/cover-letter`, `/outreach` may only append to
side lists (`tailored_dirs[]`, `cover_letters[]`, `outreach[]`); `/standup` is
read-only and is the sole regenerator of `pipeline.md`.

## Linting (`src/lint.py`)

Two tiers: Tier 1 mechanical fixes (dashes, smart quotes, ellipsis, NBSP,
zero-width) auto-applied to everything; Tier 2 banned-phrase violations
(`profile/de_ai_rules.yaml`) are flagged only — the command session loops the LLM
to rewrite until the linter returns empty. Verbatim canonical `bullets.md` text is
exempt from Tier 2 only when `bullets_diction_pass_completed: true`; outreach is
never exempt.

## Commands

```bash
# Tests — must be fully green. Run this after any src/ or fixture change.
uv run pytest tests -q
uv run pytest tests/test_verticals.py -q          # single test file
uv run pytest tests/test_verticals.py::<name>     # single test

# Deterministic CLIs (entry points in pyproject [project.scripts]).
uv run discover [--resume <run_id>]   # overnight scrape -> jobs/clean.parquet
uv run verticals-check                # validate config + rubric/tailoring dirs
uv run ingest-url <url> [--dry-run]   # one JD -> jobs/raw + clean rebuild (--dry-run: print text only)
uv run score <subcommand>             # score_cli plumbing (dump/split/merge/...)
uv run track <job_id> <state> [--note ...]   # state transition
uv run tailor-prep <job_id>           # /tailor front-matter: prereqs, row load, out dir
uv run profile-extract <file>         # dump a .docx/.md resume's text (/onboarding ingest)
./scripts/pii_scan.sh                 # PII gate: denylisted strings in tracked files
uv run python scripts/scrub_example_templates.py  # strip Word metadata from the two .example.docx
```

The user-facing workflow is the slash commands (`/onboarding`, `/score`,
`/tailor`, `/cover-letter`, `/outreach`, `/track`, `/standup`, `/new-vertical`,
`/suggest-synonyms`, `/rescore`, `/no_ai_slop`, `/ingest`), defined in
`.claude/commands/*.md`. `score-judge.md` also lives there but is spawned by `/score`,
`/rescore` and `/ingest`, never invoked directly. `/ingest <url> <vertical> [resume]
[cover-letter]` is the single-URL fast path: it chains `ingest-url` → a
one-row `score dump --job-id --no-prescreen` + one judge → `/tailor` →
`/cover-letter`, spawning the existing commands rather than reimplementing
them, and stops at `saved` because `/track` alone writes transitions. `.claude/shared/` holds the includes several
commands read: `no_fab.md` (defines `NO-FAB`, `NO-DRIFT`, `REPHRASE-LICENSE`,
`SKILLS-SOURCE`), `lint_loop.md` (the rewrite-loop attempt cap), and
`render_pdf.md` (the docx->pdf block). There is
no LLM *judging* in `src/` — but the deterministic
plumbing each command leans on does live there (e.g. `src/tailor_cli.py` for
`/tailor`'s prereqs/row-load/output-dir and jd_snapshot; the tailoring itself
stays in the command session).

## The PII gate

The repo is public.
`scripts/pii_scan.sh` fails on any denylisted string in a tracked file, reading
patterns from gitignored `profile/pii_denylist.txt`. `.githooks/pre-push` runs it
(`git config core.hooksPath .githooks`, once per clone). It reads the git
**index**, so it only sees tracked files: run it *after* staging, and never put a
real pattern in a committed file. `LICENSE` and `data/universe/*.csv` are
allowlisted in-script.

The hook also scans what `pii_scan.sh` structurally cannot: the pushed commits'
**messages, author and committer fields**, plus `user.email` itself. That
metadata lives in no file, so the index scan is blind to it — and GitHub renders
an author email on every commit page.

## Gotchas

- Python is pinned `>=3.12,<3.13`; use `uv run` for everything (deps + venv).
- Read the relevant command `.md` before running its slash command — the real
  orchestration logic lives there, not in `src/`.
- `HANDOFF.md` (live breakage/fixes) and `publish.md` (live backlog) are
  gitignored working notes. Read them if they exist locally; on a fresh clone
  they won't.
