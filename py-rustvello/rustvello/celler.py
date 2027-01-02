"""``python -m rustvello.celler serve --config keeper.toml``: run a keeper, the process that holds a Celler store.

``App(backend="celler", celler_url="auto:<folder>")`` starts it by itself: nobody has
to call this. By hand it is the same as ``rustvello celler serve --config`` of the
command-line program, without installing that program.
"""

from __future__ import annotations

import argparse
import sys
from collections.abc import Sequence


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m rustvello.celler", description="Run a keeper of a Celler store")
    commands = parser.add_subparsers(dest="command", required=True)
    serve = commands.add_parser("serve", help="run a keeper until SIGTERM or Ctrl-C")
    serve.add_argument("--config", required=True, help="TOML file with the settings of the keeper")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    from rustvello.rustvello import run_celler_keeper

    try:
        run_celler_keeper(args.config)
    except Exception as exc:  # noqa: BLE001 - why the keeper stopped is its output, not a traceback
        print(f"Error: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
