"""``then`` and ``when_all``: run a task when other runs have ended, with no worker waiting for them.

::

    price = fetch_price(1)
    receipt = price.then(add_tax).then(send_receipt, email="a@example.org")
    receipt.result(timeout=30)

    runs = [fetch_price(n) for n in range(10)]
    total = app.when_all(runs).then(add_up)       # add_up([price 0, price 1, ...])

    price.then(add_tax, round_up, send_receipt)   # three steps, stored in one write

The next step is stored in the database and starts when the runs before it have
succeeded. It is an :class:`~rustvello.Invocation` at once: until it starts it is
``PENDING``, and it can be waited for, cancelled, and continued with ``then``.

A run that does not succeed stops everything after it: those steps never run, and
their ``result()`` raises the first error. With ``when_all(runs, on_failure="call")``
the task is called anyway and gets, in the place of that run's result,
``{"rustvello_error": {"invocation_id", "status", "error_type", "message"}}``
(see :func:`is_run_error`).
"""

from __future__ import annotations

import inspect
import json
from collections.abc import Callable, Iterable
from typing import TYPE_CHECKING, Any

from rustvello.mock import FinishedRun
from rustvello.rustvello import InvocationId

if TYPE_CHECKING:
    from rustvello.app import App, ForeignTaskHandle, Invocation, TaskHandle

    type Handle = TaskHandle | ForeignTaskHandle
    type Step = Handle | tuple[Handle, dict[str, Any]]

__all__ = ["WhenAll", "is_run_error"]

_RUN_ERROR_KEY = "rustvello_error"
_EARLIER_RUN_FAILED = "EarlierRunFailed"
_POLICIES = ("fail", "call")
_BY_NAME = (inspect.Parameter.POSITIONAL_OR_KEYWORD, inspect.Parameter.KEYWORD_ONLY)
_VARIABLE = (inspect.Parameter.VAR_POSITIONAL, inspect.Parameter.VAR_KEYWORD)


def is_run_error(value: Any) -> bool:
    """Whether a value received after ``when_all(..., on_failure="call")`` tells of a run that did not succeed."""
    return isinstance(value, dict) and set(value) == {_RUN_ERROR_KEY}


class WhenAll:
    """Submitted runs whose results go, as a list, to one task; from :meth:`rustvello.App.when_all`."""

    def __init__(self, app: App, runs: Iterable[Invocation], on_failure: str) -> None:
        if on_failure not in _POLICIES:
            raise ValueError(f'on_failure must be "fail" or "call", not {on_failure!r}')
        self._app = app
        self._runs = list(runs)
        self._on_failure = on_failure
        if not self._runs:
            raise ValueError("when_all needs at least one run")

    def then(self, *steps: Step, into: str | None = None, **arguments: Any) -> Invocation:
        """Run a task with the list of results, in the order of the runs. See :meth:`rustvello.Invocation.then`."""
        return start_after(self._app, self._runs, steps, into, arguments, as_list=True, on_failure=self._on_failure)


def start_after(
    app: App,
    runs: list[Invocation],
    steps: tuple[Step, ...],
    into: str | None,
    arguments: dict[str, Any],
    *,
    as_list: bool,
    on_failure: str = "fail",
) -> Invocation:
    """Store ``steps`` to run one after the other once ``runs`` have ended; returns the last one."""
    from rustvello.app import Invocation

    for run in runs:
        if not isinstance(run, Invocation):
            raise TypeError(f"expected a submitted run (what calling a task returns), not {type(run).__name__}")
    planned = [_plan(step, into, arguments, alone=len(steps) == 1) for step in steps]
    if not planned:
        raise TypeError("then() needs at least one task")
    if app._dev_mode_force_sync:
        return _run_inline(app, runs, planned, as_list=as_list, call_anyway=on_failure == "call")
    specs = [
        (handle._language, handle._module, handle._name, {k: json.dumps(v) for k, v in others.items()}, name)
        for handle, name, others in planned
    ]
    return Invocation(app, app._engine.create_join([str(run.id) for run in runs], specs, as_list, on_failure))


def _run_inline(
    app: App,
    runs: list[Invocation],
    planned: list[tuple[Handle, str, dict[str, Any]]],
    *,
    as_list: bool,
    call_anyway: bool,
) -> Invocation:
    """The steps in synchronous dev mode: called now, one after the other."""

    results: list[Any] = []
    for run in runs:
        ended = run._finished
        if ended is None:
            raise ValueError(f"run {run.id} was submitted before synchronous dev mode was on")
        if ended.error is None:
            results.append(ended.result)
        elif call_anyway:
            error_type, message = ended.error
            error = {"invocation_id": str(run.id), "status": str(run.status), "error_type": error_type}
            results.append({_RUN_ERROR_KEY: {**error, "message": message}})
        else:
            return _never_ran(app, run, planned[-1][0])
    result: Any = results if as_list else results[0]
    for index, (handle, name, others) in enumerate(planned, start=1):
        last: Invocation = handle(**{name: result}, **others)
        ended = last._finished
        assert ended is not None  # every run of synchronous dev mode has ended
        if ended.error is not None and index < len(planned):
            return _never_ran(app, last, planned[-1][0])
        result = ended.result
    return last


def _never_ran(app: App, failed: Invocation, step: Handle) -> Invocation:
    """The last step after a run that failed, with the first error, as the engine stores it."""
    from rustvello.app import Invocation

    ended = failed._finished
    assert ended is not None and ended.error is not None
    error_type, message = ended.error
    if error_type != _EARLIER_RUN_FAILED:
        why = message if message.startswith(f"{error_type}:") else f"{error_type}: {message}"
        message = f"this step never ran, because {ended.task} (run {failed.id}) failed with {why}"
    finished = FinishedRun(f"{step._module}.{step._name}", error=(_EARLIER_RUN_FAILED, message))
    return Invocation(app, InvocationId(), finished=finished)


def _plan(
    step: Step, into: str | None, arguments: dict[str, Any], *, alone: bool
) -> tuple[Handle, str, dict[str, Any]]:
    """The task of a step, the parameter that gets the result, and the other arguments."""
    from rustvello.app import ForeignTaskHandle, TaskHandle

    handle, own = step if isinstance(step, tuple) else (step, {})
    if not isinstance(handle, (TaskHandle, ForeignTaskHandle)):
        raise TypeError(f"then() needs a task, not {type(handle).__name__}")
    if not alone and (into is not None or arguments):
        raise TypeError("with several steps, give each its own arguments: then(a, (b, {'rate': 0.2}))")
    others = {**own, **arguments}
    signature = inspect.signature(handle.__wrapped__)
    name = into if into is not None else _first_free(handle.__wrapped__, signature, others)
    if name in others:
        raise TypeError(f"{handle.__name__}(): {name!r} receives the result; do not give it a value too")
    # The same check, and the same defaults, as calling the task.
    try:
        bound = signature.bind(**{name: None}, **others)
    except TypeError as error:
        raise TypeError(f"{handle.__name__}(): {error}") from None
    bound.apply_defaults()
    values = dict(bound.arguments)
    for parameter in signature.parameters.values():
        if parameter.kind in _VARIABLE:
            extra = values.pop(parameter.name)
            if parameter.kind is inspect.Parameter.VAR_KEYWORD:
                values.update(extra)
    del values[name]
    return handle, name, values


def _first_free(function: Callable[..., Any], signature: inspect.Signature, others: dict[str, Any]) -> str:
    for parameter in signature.parameters.values():
        if parameter.kind in _BY_NAME and parameter.name not in others:
            return parameter.name
    raise TypeError(f'{function.__name__}{signature} has no free parameter for the result; name one with into="..."')
