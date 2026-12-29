#!/usr/bin/env python3
"""Check that install lines in the documentation name the current version.

``rustvello = "0.16"`` in a page installs 0.16, not the release the page
describes, and nothing else notices when a release forgets it. Runs as a
pre-commit hook and in ``make links``; exits 1 listing every old version.
"""

from __future__ import annotations

import re
import sys

from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SNIPPET = re.compile(
    r'^(rustvello[\w-]*)\s*=\s*(?:\{\s*version\s*=\s*)?"=?(\d+\.\d+)[^"]*"'
)
# The two lines of the skill page: its metadata and its pip requirement.
SKILL_LINE = re.compile(r'(rustvello-version: "|rustvello>=)(\d+\.\d+)')
WORKSPACE = re.compile(
    r'\[workspace\.package\][^\[]*?^version\s*=\s*"(\d+\.\d+)', re.DOTALL | re.MULTILINE
)
# History keeps the versions it talks about.
SKIP = {"changelog.md", "migration-0.2.md"}


def old_versions(text: str, current: str) -> list[tuple[int, str, str]]:
    """Return ``(line, crate, version)`` for each snippet that is not ``current``."""
    found = []
    for number, line in enumerate(text.splitlines(), start=1):
        match = SNIPPET.match(line.strip())
        if match and match[2] != current:
            found.append((number, match[1], match[2]))
        skill = SKILL_LINE.search(line)
        if skill and skill[2] != current:
            found.append((number, skill[1].rstrip(': ">='), skill[2]))
    return found


def main() -> int:
    """Check every page and README; return the exit code."""
    manifest = WORKSPACE.search((ROOT / "Cargo.toml").read_text())
    if manifest is None:
        print("Cargo.toml: no version in [workspace.package]")
        return 1
    current = manifest[1]
    pages = [ROOT / "README.md", ROOT / "py-rustvello/README.md", ROOT / "llms.txt"]
    pages += sorted((ROOT / "crates").glob("*/README.md"))
    pages += sorted((ROOT / "skills").rglob("*.md"))
    pages += [
        p
        for p in sorted((ROOT / "docs").rglob("*.md"))
        if p.name not in SKIP and "_build" not in p.parts
    ]
    failed = False
    for page in pages:
        for line, crate, version in old_versions(page.read_text(), current):
            where = f"{page.relative_to(ROOT)}:{line}"
            print(f"{where}: {crate} {version}, the current version is {current}")
            failed = True
    return int(failed)


if __name__ == "__main__":
    sys.exit(main())
