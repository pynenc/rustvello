"""The :class:`Retry` exception and the error report a failed attempt sends to the runner.

Raise :class:`Retry` from a task body to ask for another attempt::

    @app.task(max_retries=5)
    def sync_page(account: str) -> int:
        cursor = (app.current_invocation().carry or {}).get("cursor", 0)
        try:
            cursor = fetch_from(account, cursor)
        except RateLimited as exc:
            raise Retry(delay=exc.retry_after, carry={"cursor": cursor}, exc=exc) from exc
        return cursor

The runner reads :func:`task_error_report` for every exception a task raises,
in the worker thread and in worker processes alike.
"""

from __future__ import annotations

import json
import traceback
from typing import Any

__all__ = ["Retry", "task_error_report"]


class Retry(Exception):
    """Ask the runner to run this invocation again.

    Raising it always asks for a retry, whatever ``retry_for`` says. The
    arguments of the invocation never change: they are its identity.

    Args:
        delay: Seconds before the next attempt, instead of the task's backoff.
        max_retries: Retry budget for this decision, compared with the retries
            already made, instead of the task's ``max_retries``.
        carry: A JSON-serialisable value the next attempt reads as
            ``app.current_invocation().carry``. Each ``Retry`` replaces it
            (``None`` clears it). It is stored in the backend, so it survives
            a crash of the next attempt's worker.
        exc: The error the invocation fails with when the budget is used up.
            Without it the failure is ``RetryBudgetExhausted``.
    """

    def __init__(
        self,
        delay: float | None = None,
        max_retries: int | None = None,
        carry: Any = None,
        exc: BaseException | None = None,
    ) -> None:
        if delay is not None and not delay >= 0:
            raise ValueError("Retry delay must be a number of seconds >= 0")
        if max_retries is not None and max_retries < 0:
            raise ValueError("Retry max_retries must be >= 0")
        self.delay = delay
        self.max_retries = max_retries
        self.carry = carry
        self.exc = exc
        # Fail at the raise, in the task's own traceback, when carry is not JSON.
        self._carry_json = None if carry is None else json.dumps(carry)
        super().__init__(f"retry requested (delay={delay}, max_retries={max_retries})")


def _type_names(exc: BaseException) -> list[str]:
    """``__qualname__`` of the exception's class and of every parent class (what ``retry_for`` stores)."""
    return [cls.__qualname__ for cls in type(exc).__mro__ if cls is not object]


def _error_fields(exc: BaseException) -> dict[str, Any]:
    return {
        "error_type": type(exc).__name__,
        "message": str(exc),
        "traceback": "".join(traceback.format_exception(type(exc), exc, exc.__traceback__)),
    }


def task_error_report(exc: BaseException) -> str:
    """JSON report of a task exception, read by the runner to decide on a retry."""
    report: dict[str, Any] = {**_error_fields(exc), "error_types": _type_names(exc), "retry": None}
    if isinstance(exc, Retry):
        report["retry"] = {
            "delay": exc.delay,
            "max_retries": exc.max_retries,
            "carry": exc._carry_json,
            "failure": None if exc.exc is None else _error_fields(exc.exc),
        }
    return json.dumps(report)
