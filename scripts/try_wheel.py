"""Run tasks with an installed wheel: what every platform has to do before a release.

On Windows nothing else runs the Python package. Two stores are tried, SQLite and a
Celler folder, each by two processes one after the other: the second one reads the
result of the first and runs one more task. Then the same with a Celler store that the
processes share, whose keeper starts by itself.

Usage: ``python scripts/try_wheel.py``, in an environment with the wheel. It writes only
into a temporary folder.
"""

from __future__ import annotations

import subprocess
import sys
import tempfile

from pathlib import Path

PROCESS = """
import pathlib
from rustvello import App

app = App(app_id="shop", **{arguments})

@app.task
def add(x: int, y: int) -> int:
    with open("ran.txt", "a") as ran:
        ran.write("once\\n")
    return x + y

app.run(block=False)
try:
    # The second process gets the first result from the store and does not run it again.
    for x in range({process}):
        assert add.submit_with_key(f"run-{{x}}", x=x, y=1).result(timeout=60) == x + 1
finally:
    app.stop()
print(len(pathlib.Path("ran.txt").read_text().splitlines()))
"""


def run(folder: Path, name: str, arguments: dict[str, object]) -> None:
    """Two processes, one after the other, on the store of these arguments."""
    for process in (1, 2):
        code = PROCESS.format(arguments=arguments, process=process)
        done = subprocess.run(
            [sys.executable, "-c", code],
            cwd=folder,
            capture_output=True,
            text=True,
            timeout=180,
            check=False,
        )
        said = done.stdout.strip()
        if done.returncode or said != str(process):
            sys.exit(f"{name}, process {process}: {said}\n{done.stderr}")
    print(f"{name}: works")


def main() -> None:
    """Try each store in a folder of its own."""
    stores: dict[str, dict[str, object]] = {
        "SQLite": {"backend": "sqlite", "db_path": "tasks.db"},
        "Celler in a folder": {"backend": "celler", "celler_url": "tasks.celler"},
        "Celler with a keeper of its own": {
            "backend": "celler",
            "celler_url": "auto:./tasks.celler",
            "celler_settings": {"linger_seconds": 1},
        },
    }
    for name, arguments in stores.items():
        # The keeper of the last one may still end: Windows keeps its files until then.
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as folder:
            run(Path(folder), name, arguments)


if __name__ == "__main__":
    main()
