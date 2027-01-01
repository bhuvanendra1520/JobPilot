"""Shell embedded in .claude/commands/*.md, where a mistake fails silently."""
from __future__ import annotations

import re
import subprocess
from pathlib import Path

import pytest

COMMANDS = Path(__file__).resolve().parent.parent / ".claude" / "commands"


def _blocks(name: str) -> list[str]:
    text = (COMMANDS / name).read_text(encoding="utf-8")
    return re.findall(r"```bash\n(.*?)```", text, re.S)


def test_cover_letter_persists_every_variable_later_blocks_use():
    blocks = _blocks("cover-letter.md")
    persisted = set(re.findall(r"printf '([A-Z_]+)=%q", blocks[0]))
    later = [b for b in blocks[1:] if "/tmp/cover_letter_$1_env.sh" in b]
    assert persisted and later
    for block in later:
        used = set(re.findall(r"\$\{?([A-Z][A-Z_]+)", block))
        local = set(re.findall(r"^([A-Z_]+)=", block, re.M))
        assert used - local <= persisted, f"unset in a later block: {used - local - persisted}"


@pytest.mark.parametrize("files, in_flight", [
    (None, False),
    ({}, False),
    ({"unscored.jsonl": "", "auto_skip.jsonl": "{}\n"}, False),
    ({"unscored.jsonl": "{}\n"}, True),
    ({"batch_example_primary_001.json": ""}, True),
])
def test_ingest_staging_guard(tmp_path, files, in_flight):
    guard = [line for line in _blocks("ingest.md")[0].splitlines()
             if line.startswith("test -z") and "scored.staging" in line]
    assert len(guard) == 1
    if files is not None:
        staging = tmp_path / "jobs" / "scored.staging"
        staging.mkdir(parents=True)
        for name, content in files.items():
            (staging / name).write_text(content, encoding="utf-8")
    result = subprocess.run(["bash", "-c", guard[0]], cwd=tmp_path, capture_output=True, text=True,
                            encoding="utf-8")
    assert result.returncode == int(in_flight), result.stdout + result.stderr


@pytest.mark.parametrize("needed_by", ["/tailor needs it", "/cover-letter needs it"])
def test_ingest_profile_guards_release_the_lock_only_on_failure(tmp_path, needed_by):
    block = [b for b in _blocks("ingest.md") if needed_by in b]
    assert len(block) == 1
    subprocess.run(["git", "init", "-q"], cwd=tmp_path, check=True)
    lock = tmp_path / "jobs" / ".ingest.lock"
    lock.mkdir(parents=True)

    def run():
        return subprocess.run(["bash", "-c", block[0]], cwd=tmp_path, capture_output=True,
                              text=True, encoding="utf-8")

    paths = set(re.findall(r"profile/[\w.]+\.(?:md|yaml|docx)", block[0]))
    assert paths
    (tmp_path / "profile").mkdir()
    for path in paths:
        (tmp_path / path).touch()
    result = run()
    assert result.returncode == 0, result.stdout + result.stderr
    assert lock.is_dir()

    (tmp_path / sorted(paths)[-1]).unlink()
    result = run()
    assert result.returncode == 1
    assert "missing" in result.stdout
    assert not lock.exists()


@pytest.mark.parametrize("running", [False, True])
def test_ingest_discovery_guard_exit_code(tmp_path, running):
    block = _blocks("ingest.md")[0]
    guard = block[re.search(r"^.*\bpgrep -f", block, re.M).start():]
    lock = tmp_path / "jobs" / ".ingest.lock"
    lock.mkdir(parents=True)
    stub = f"pgrep() {{ return {0 if running else 1}; }}\n"
    result = subprocess.run(["bash", "-c", stub + guard], cwd=tmp_path, capture_output=True,
                            text=True, encoding="utf-8")
    assert result.returncode == int(running), result.stdout + result.stderr
    assert ("discovery run is in flight" in result.stdout) == running
    assert lock.exists() != running
