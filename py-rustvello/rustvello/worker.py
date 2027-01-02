"""Worker command line and worker-process protocol for :meth:`rustvello.App.run`.

Two entry points share this module:

* ``python -m rustvello.worker package.module:app [--processes N] [--queues q1 q2]``
  imports the application and starts a persistent runner. This replaces
  ``pynenc runner`` / ``celery worker`` style launchers.
* ``python -m rustvello.worker --child --app package.module:app`` is what the Rust
  process pool starts for every worker slot. The child speaks a JSON-lines protocol on
  stdin/stdout (see ``crates/rustvello/src/runner/executor/subprocess.rs``): it prints a
  ready line after importing the app, then answers one request per line. Anything the
  task prints goes to stderr so the protocol stream stays clean. A body that waits for
  other runs is announced in lines before its answer; see :class:`WaitLines`. A workflow
  saves its steps from here, through the app's own backend. When it sleeps or waits for
  a signal, the answer says so, and the runner puts it back in its queue.

A request's ``deadline_ms`` arms ``SIGALRM`` for the attempt's deadline. Its handler
raises ``rustvello.TaskTimeoutError`` inside a running synchronous body (interrupting
``time.sleep`` and blocking reads) or cancels a running coroutine; it does nothing
once the body has returned. Task code must not use ``signal.alarm`` or
``ITIMER_REAL`` itself. A body still running after ``timeout_grace`` is killed with
its process by the runner.
"""

from __future__ import annotations

import argparse
import importlib
import json
import logging
import os
import signal
import sys
import threading
import traceback
from collections.abc import Callable, Sequence
from itertools import chain
from time import monotonic
from typing import IO, TYPE_CHECKING, Any

if TYPE_CHECKING:
    from rustvello.app import App

logger = logging.getLogger(__name__)

PROTOCOL_VERSION = 1

_RESUME: dict[str, Any] = {"event": "resume"}
_WAIT_LINE_SECONDS = 0.2


class _ReportedWait:
    """One open wait of the running body; see ``rustvello.app._OpenWait``."""

    def __init__(self, lines: WaitLines, invocation_ids: list[str]) -> None:
        self._lines = lines
        self.invocation_ids = invocation_ids

    def narrow(self, invocation_ids: list[str]) -> None:
        self.invocation_ids = invocation_ids

    def check(self) -> None:
        # The runner kills this process to end an abandoned attempt, so there is
        # nothing to raise: only tell what changed since the last line.
        self._lines.keep(self)

    def end(self) -> None:
        self._lines.drop(self)


class WaitLines:
    """Tells the runner what the body of one request waits for, so that it lends a slot.

    ``{"event": "wait", "on": [invocation ids]}``. Each line replaces the one before,
    because a body can have several waits open (``asyncio.gather``, threads).
    ``{"event": "resume"}`` says that none is left.

    The first wait and the resume are written at once, changes in between at most
    every 0.2 seconds, with the next ``check()`` of any open wait.
    """

    def __init__(self, write: Callable[[str], None]) -> None:
        self._write = write
        self._lock = threading.Lock()
        self._open: dict[_ReportedWait, None] = {}  # in the order they began
        self._told = _RESUME
        self._told_at = 0.0
        self._closed = False

    def begin(self, invocation_ids: list[str]) -> _ReportedWait:
        wait = _ReportedWait(self, invocation_ids)
        try:
            self.keep(wait)
        except BaseException:  # the timeout of the body can be raised here
            self.drop(wait)
            raise
        return wait

    def keep(self, wait: _ReportedWait) -> None:
        self._update(lambda: self._open.setdefault(wait))

    def drop(self, wait: _ReportedWait) -> None:
        self._update(lambda: self._open.pop(wait, None))

    def close(self) -> None:
        """The body ended: a thread it left behind must not write between later answers."""
        with self._lock:
            self._closed = True

    def _update(self, change: Callable[[], object]) -> None:
        from rustvello.app import _hold_deadline

        with _hold_deadline(), self._lock:
            change()
            if self._closed:
                return
            waited = monotonic() - self._told_at
            if self._open and self._told is not _RESUME and waited < _WAIT_LINE_SECONDS:
                return
            line = self._line()
            if line != self._told:
                self._write(json.dumps(line))
                self._told, self._told_at = line, monotonic()

    def _line(self) -> dict[str, Any]:
        if not self._open:
            return _RESUME
        runs = list(dict.fromkeys(chain.from_iterable(wait.invocation_ids for wait in self._open)))
        return {"event": "wait", "on": runs}


def load_app(import_path: str) -> App:
    """Import ``module:attribute`` (or ``module.attribute``) and return the :class:`App`."""
    from rustvello.app import App

    module_name, _, attribute = import_path.partition(":")
    if not attribute:
        module_name, _, attribute = import_path.rpartition(".")
        if not module_name:
            raise ValueError(f"import path {import_path!r} must look like 'package.module:app'")
    module = importlib.import_module(module_name)
    app = getattr(module, attribute, None)
    if not isinstance(app, App):
        raise TypeError(f"{import_path!r} is {type(app).__name__}, expected rustvello.App")
    if app._import_path is None:
        app._import_path = f"{module_name}:{attribute}"
    return app


def _error_response(exc: BaseException) -> dict[str, Any]:
    from rustvello.retry import task_error_report

    return {"ok": False, **json.loads(task_error_report(exc))}


def _arm_deadline(deadline_ms: Any) -> bool:
    """Start the deadline timer of one request; ``False`` when there is none to arm.

    Only armed when the deadline handler is installed (``run_child``): the default
    ``SIGALRM`` action would end the process.
    """
    from rustvello.app import _deliver_deadline_signal

    if deadline_ms is None or not hasattr(signal, "setitimer"):
        return False
    if signal.getsignal(signal.SIGALRM) is not _deliver_deadline_signal:
        return False
    signal.setitimer(signal.ITIMER_REAL, max(float(deadline_ms), 1.0) / 1000.0)
    return True


def _disarm_deadline(armed: bool) -> None:
    if armed:
        signal.setitimer(signal.ITIMER_REAL, 0)


def _workflow_of(request: dict[str, Any]) -> tuple[str, str, str | None, int] | None:
    workflow = request.get("workflow")
    if workflow is None:
        return None
    return (
        workflow["workflow_id"],
        workflow["workflow_type"],
        workflow.get("parent_id"),
        int(workflow.get("depth") or 0),
    )


def _shared_state_backend(app: App) -> Any:
    """The state backend this process shares with the runner; ``None`` for memory.

    Steps saved in this process's own memory would be lost without a word, so
    ``workflow_root()`` refuses to work without a shared one.
    """
    in_memory = app.backend == "memory" or (app.backend == "celler" and app._celler_url.startswith("memory:"))
    if in_memory or app._backend_objects is None:
        return None
    return app._backend_objects["state_backend"]


def execute_request(
    app: App, request: dict[str, Any], write_line: Callable[[str], None] | None = None
) -> dict[str, Any]:
    """Run one task request from the Rust executor and build the response line.

    ``write_line`` sends the lines that come before the response (:class:`WaitLines`).
    """
    from rustvello.app import _report_wait, _run_python_task
    from rustvello.rustvello import (
        clear_current_invocation_context,
        get_current_suspension,
        set_current_invocation_context,
    )

    if request.get("protocol") != PROTOCOL_VERSION:
        return _error_response(ValueError(f"unsupported worker protocol {request.get('protocol')!r}"))
    suspension: str | None = None
    try:
        handle = app.get_task(f"{request.get('language', 'python')}::{request['module']}.{request['name']}")
        set_current_invocation_context(
            request["invocation_id"],
            request["module"],
            request["name"],
            num_retries=int(request.get("num_retries") or 0),
            language=request.get("language") or "python",
            parent_invocation_id=request.get("parent_invocation_id"),
            traceparent=request.get("traceparent"),
            tracestate=request.get("tracestate"),
            workflow=_workflow_of(request),
            is_workflow_defining=bool(request.get("is_workflow_defining")),
            state_backend=_shared_state_backend(app),
        )
        waits = WaitLines(write_line) if write_line is not None else None
        reporting = _report_wait.set(waits.begin if waits is not None else None)
        armed = _arm_deadline(request.get("deadline_ms"))
        try:
            result = _run_python_task(handle._func, json.dumps(request.get("args") or {}))
        finally:
            _disarm_deadline(armed)
            _report_wait.reset(reporting)
            if waits is not None:
                waits.close()
            suspension = get_current_suspension()
            clear_current_invocation_context()
    except BaseException as exc:  # noqa: BLE001 - every failure must reach the executor as a response
        if isinstance(exc, (KeyboardInterrupt, SystemExit)):
            raise
        response = _error_response(exc)
    else:
        response = {"ok": True, "result": result}
    if suspension is not None:
        # The workflow waits, whatever its body returned or raised.
        return {"ok": False, "suspended": json.loads(suspension)}
    return response


def serve(app: App, requests: IO[str], responses: IO[str]) -> None:
    """Answer requests line by line until stdin closes.

    The ready line lists the tasks this process registered, so the runner can
    refuse to start when the worker's ``import_path`` loads fewer tasks than
    the runner knows (a module that forgot to import the task modules).
    """
    ready = {
        "ready": True,
        "pid": os.getpid(),
        "protocol": PROTOCOL_VERSION,
        "app": app._import_path,
        "tasks": sorted(app.tasks),
    }

    def write_line(text: str) -> None:
        responses.write(text + "\n")
        responses.flush()

    write_line(json.dumps(ready))
    for line in requests:
        line = line.strip()
        if not line:
            continue
        try:
            request = json.loads(line)
        except json.JSONDecodeError as exc:
            response = _error_response(exc)
        else:
            response = execute_request(app, request, write_line)
        write_line(json.dumps(response))


def run_child(import_path: str) -> int:
    """Body of a pool worker: import the app, then serve requests from stdin."""
    # Keep the protocol stream private: task code printing to stdout must not corrupt it.
    protocol_out = os.fdopen(os.dup(sys.stdout.fileno()), "w", buffering=1)
    sys.stdout = sys.stderr
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))
    if hasattr(signal, "SIGALRM"):
        from rustvello.app import _deliver_deadline_signal

        signal.signal(signal.SIGALRM, _deliver_deadline_signal)
    try:
        app = load_app(import_path)
    except Exception:  # noqa: BLE001 - the executor reports a missing ready line as a configuration error
        traceback.print_exc(file=sys.stderr)
        return 1
    serve(app, sys.stdin, protocol_out)
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m rustvello.worker", description="Run a rustvello worker")
    parser.add_argument("app", nargs="?", help="import path of the App, e.g. package.module:app")
    parser.add_argument("--processes", type=int, default=None, help="worker processes (one interpreter each)")
    parser.add_argument("--workers", type=int, default=4, help="in-process worker slots when --processes is not set")
    parser.add_argument("--queues", nargs="*", default=None, help="broker queues this runner consumes")
    parser.add_argument(
        "--idle-sleep-ms", type=int, default=50, help="pause of an idle worker, if the queue cannot tell of new work"
    )
    parser.add_argument("--no-triggers", action="store_true", help="do not evaluate trigger conditions here")
    parser.add_argument(
        "--loglevel",
        choices=["debug", "info", "warning", "error", "critical"],
        default=None,
        help="Python and runner log level",
    )
    parser.add_argument("--child", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--app", dest="child_app", help=argparse.SUPPRESS)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.child:
        return run_child(args.child_app or args.app)
    if not args.app:
        build_parser().error("the app import path is required")
    if args.loglevel:
        logging.basicConfig(level=args.loglevel.upper())
    app = load_app(args.app)
    if args.loglevel:
        app._config.logging_level = args.loglevel
    logger.info("starting rustvello runner for %s (%s)", args.app, "processes" if args.processes else "threads")
    app.run(
        num_workers=args.workers,
        num_processes=args.processes,
        queues=args.queues,
        idle_sleep_ms=args.idle_sleep_ms,
        evaluate_triggers=not args.no_triggers,
        import_path=args.app,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
