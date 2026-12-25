"""Choose the platforms a Release Python run builds wheels for.

A push to main and a manual run build every wheel, so every published version
has all of them. A pull request leaves macOS out: those machines are scarce, and
Main CI already builds the extension and runs the tests there. The label
``all-wheels`` brings them back; when the labels cannot be read, all are built.

The wheel for Intel Macs is optional: it is tried every time, on its own, and a
release does not wait for it. Without it, pip builds from source on those machines.
"""

from __future__ import annotations

import argparse
import json

from pathlib import Path

LABEL = "all-wheels"
WHEELS = [
    {"os": "ubuntu-latest", "target": "x86_64", "manylinux": "auto"},
    {"os": "ubuntu-latest", "target": "aarch64", "manylinux": "2_28"},
    {"os": "macos-latest", "target": "aarch64-apple-darwin", "manylinux": "off"},
    {"os": "windows-latest", "target": "x86_64", "manylinux": "off"},
]
OPTIONAL_WHEELS = [
    {"os": "macos-latest", "target": "x86_64-apple-darwin", "manylinux": "off"},
]


def wheels(
    labels: list[str] | None, choices: list[dict[str, str]] = WHEELS
) -> list[dict[str, str]]:
    """Return the wheels to build; ``None`` means not a pull request, or unknown."""
    if labels is None or LABEL in labels:
        return choices
    return [wheel for wheel in choices if not wheel["os"].startswith("macos")]


def main() -> None:
    """Print the job outputs ``wheels`` and ``optional_wheels`` as JSON."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--labels", type=Path, help="file with one label per line")
    args = parser.parse_args()
    labels: list[str] | None = None
    if args.labels and args.labels.exists():
        labels = args.labels.read_text(encoding="utf-8").splitlines()
    print(f"wheels={json.dumps(wheels(labels))}")
    print(f"optional_wheels={json.dumps(wheels(labels, OPTIONAL_WHEELS))}")


if __name__ == "__main__":
    main()
