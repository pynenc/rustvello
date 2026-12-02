#!/usr/bin/env python3
"""Print the changelog section of one version (the text of its GitHub release).

    python scripts/changelog_section.py 0.10.0 [docs/changelog.md]

A section starts at ``## <version>`` (a date may follow) and ends at the next
``## `` heading. Exits with 1 when the version has no section.
"""

from __future__ import annotations

import re
import sys

from pathlib import Path


def section(text: str, version: str) -> str | None:
    """Return the body of ``version``'s section (no heading), or ``None``."""
    heading = re.compile(rf"^## {re.escape(version)}(\s|$)")
    lines: list[str] = []
    found = False
    for line in text.splitlines():
        if line.startswith("## "):
            if found:
                break
            found = bool(heading.match(line))
            continue
        if found:
            lines.append(line)
    return "\n".join(lines).strip() + "\n" if found else None


def main(argv: list[str]) -> int:
    """Print the section named by ``argv[1]``; return the exit code."""
    if len(argv) not in (2, 3):
        print(__doc__, file=sys.stderr)
        return 2
    path = Path(argv[2] if len(argv) == 3 else "docs/changelog.md")
    body = section(path.read_text(encoding="utf-8"), argv[1])
    if body is None:
        print(f"no section for {argv[1]} in {path}", file=sys.stderr)
        return 1
    sys.stdout.write(body)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
