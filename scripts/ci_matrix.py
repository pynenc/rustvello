"""Choose the systems and Python versions of a Main CI run.

Linux tests every Python version. macOS runners are scarce, so they test the oldest
and newest, and none for a pull request that changes only text.
"""

from __future__ import annotations

import argparse
import json

from pathlib import Path

from python_compatibility import supported_versions

LINUX, MACOS = "ubuntu-24.04", "macos-latest"
LISTED_FILES_LIMIT = 3000
"""GitHub lists no more files of a pull request than this."""


def is_text_only(changed: list[str]) -> bool:
    """Return whether every changed file is documentation; an unknown list is not."""
    if not 0 < len(changed) < LISTED_FILES_LIMIT:
        return False
    return all(path.endswith(".md") or path.startswith("docs/") for path in changed)


def outputs(versions: list[str], *, changed: list[str]) -> dict[str, str]:
    """Return ``systems`` (Rust tests) and ``matrix`` (Python tests) as JSON.

    ``changed`` is the files of a pull request; empty on main, or when unknown.
    """
    macos = list(dict.fromkeys([versions[0], versions[-1]]))
    if is_text_only(changed):
        macos = []
    cells = [{"os": LINUX, "python-version": version} for version in versions]
    cells += [{"os": MACOS, "python-version": version} for version in macos]
    return {
        "systems": json.dumps([LINUX, MACOS] if macos else [LINUX]),
        "matrix": json.dumps({"include": cells}),
    }


def main() -> None:
    """Print the job outputs, one ``name=value`` per line."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--changed", type=Path, help="file with one path per line")
    args = parser.parse_args()
    changed: list[str] = []
    if args.changed and args.changed.exists():
        changed = args.changed.read_text().splitlines()
    chosen = outputs(supported_versions(), changed=changed)
    for name, value in chosen.items():
        print(f"{name}={value}")


if __name__ == "__main__":
    main()
