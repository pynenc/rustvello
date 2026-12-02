"""``scripts/changelog_section.py`` cuts one version's text out of the changelog."""

import importlib.util
from pathlib import Path

_PATH = Path(__file__).resolve().parents[2] / "scripts" / "changelog_section.py"
_SPEC = importlib.util.spec_from_file_location("changelog_section", _PATH)
assert _SPEC and _SPEC.loader
_MODULE = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(_MODULE)

CHANGELOG = """# Changelog

## Unreleased

## 0.2.0 - 2026-01-02

Second.

### Changes

- two

## 0.1.0 - 2026-01-01

First.
"""


def test_a_section_stops_at_the_next_version() -> None:
    body = _MODULE.section(CHANGELOG, "0.2.0")
    assert body == "Second.\n\n### Changes\n\n- two\n"


def test_the_last_section_runs_to_the_end() -> None:
    assert _MODULE.section(CHANGELOG, "0.1.0") == "First.\n"


def test_a_version_is_not_a_prefix_match() -> None:
    assert _MODULE.section(CHANGELOG, "0.2") is None
    assert _MODULE.section(CHANGELOG, "0.10.0") is None


def test_the_real_changelog_has_the_current_version() -> None:
    root = _PATH.parents[1]
    version = next(
        line.split('"')[1] for line in (root / "Cargo.toml").read_text().splitlines() if line.startswith("version = ")
    )
    text = (root / "docs" / "changelog.md").read_text(encoding="utf-8")
    assert _MODULE.section(text, version), f"no changelog section for {version}"
