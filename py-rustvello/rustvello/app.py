"""Rustvello standalone application — lightweight task queue with a clean DX layer.

Usage::

    from rustvello import App

    app = App()

    @app.task
    def add(x: int, y: int) -> int:
        return x + y

    inv = add(1, 2)
    result = inv.result(timeout=30)   # blocks, returns 3

Backend selection::

    app = App(backend="sqlite", db_path="./tasks.db")
    app = App(backend="redis", redis_url="redis://localhost:6379")
    app = App(backend="mongo3", mongo_host="mongo", mongo_username="u", mongo_password="p",
              mongo_auth_source="admin", mongo_db="pynenc", broker="rabbitmq",
              rabbitmq_url="amqp://rabbitmq-service/")

Running a persistent worker::

    app.run()                      # in-process workers (I/O-bound Python)
    app.run(num_processes=8)       # one interpreter per worker (CPU-bound Python)

Async tasks::

    @app.task
    async def fetch(url: str) -> int:
        reader, writer = await asyncio.open_connection(...)
        ...

An ``async def`` task runs on an event loop owned by the worker that executes
it: one loop per worker thread (``app.run()``) or per worker process
(``app.run(num_processes=...)``), created on first use and reused. The loop
runs on the worker's own thread, so the invocation context
(:meth:`App.current_invocation`, child submissions, ``workflow_root()``) and
the OpenTelemetry context are the same as for a synchronous task. While the
loop waits on I/O it releases the GIL, so other workers keep running; CPU-bound
code inside a coroutine still holds the GIL and stalls that worker's loop.
Tasks a coroutine leaves running when it returns are cancelled before the
worker takes its next invocation. When the attempt reaches its ``timeout`` or
its invocation is cancelled, the coroutine is cancelled on its loop
(``asyncio.CancelledError`` at the next ``await``, as with ``asyncio.timeout``).
A timed-out coroutine that lets the cancellation propagate fails with
``TaskTimeoutError``; one that catches it and returns within ``timeout_grace``
keeps its result.
"""

from __future__ import annotations

import asyncio
import atexit
import contextvars
import dataclasses
import inspect
import json
import math
import os
import random
import sys
import threading
import time
import warnings
from collections.abc import Callable, Generator, Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager, suppress
from enum import Enum
from functools import partial
from typing import TYPE_CHECKING, Any, Literal, NamedTuple, Protocol, TypeVar

from rustvello.backends import create_backends as _create_backends
from rustvello.mock import _NOT_GIVEN, FinishedRun, TaskMock
from rustvello.rustvello import (
    AppConfig,
    InvocationCancelledError,
    InvocationId,
    InvocationStatus,
    MonitorServer,
    RustTaskRunnerBuilder,
    Rustvello,
    TaskConfig,
    TaskTimeoutError,
    call_task_body,
    carry_running_invocation,
    get_current_invocation_id,
    get_current_num_retries,
    get_current_trace_context,
    init_logging_from_config,
    on_attempt_abandoned,
    on_attempt_timeout,
    task_body_armed,
    wait_runner_python_calls,
)

if TYPE_CHECKING:
    from rustvello.then import Step, WhenAll

F = TypeVar("F", bound=Callable[..., Any])

__all__ = [
    "App",
    "CurrentInvocation",
    "ForeignTaskHandle",
    "Invocation",
    "TaskHandle",
    "TaskLanguage",
    "TaskTimeoutError",
]


def _current_trace_carrier() -> tuple[str | None, str | None]:
    """Inject the active Python OTel context without requiring the SDK."""
    try:
        from opentelemetry.propagate import inject
    except ImportError:
        return None, None
    carrier: dict[str, str] = {}
    inject(carrier)
    return carrier.get("traceparent"), carrier.get("tracestate")


@contextmanager
def _invocation_trace_context() -> Any:
    """Attach Rustvello's execution span identity while executing a Python task."""
    carrier = get_current_trace_context()
    if carrier is None or carrier[0] is None:
        yield
        return
    try:
        from opentelemetry.context import attach, detach
        from opentelemetry.propagate import extract
    except ImportError:
        yield
        return
    values = {"traceparent": carrier[0]}
    if carrier[1] is not None:
        values["tracestate"] = carrier[1]
    token = attach(extract(values))
    try:
        yield
    finally:
        detach(token)


def _mongo_url_from_parts(
    host: str | None,
    port: int | None,
    username: str | None,
    password: str | None,
    auth_source: str | None,
) -> str:
    """Assemble a Mongo URI from host/port/credential fields."""
    from urllib.parse import quote

    credentials = ""
    if username:
        credentials = quote(username, safe="")
        if password:
            credentials += ":" + quote(password, safe="")
        credentials += "@"
    query = f"/?authSource={quote(auth_source, safe='')}" if auth_source else ""
    return f"mongodb://{credentials}{host or 'localhost'}:{port or 27017}{query}"


class _WorkerLoop:
    """The event loop of one worker thread; closed when the thread goes away."""

    def __init__(self) -> None:
        self.loop = asyncio.new_event_loop()

    def __del__(self) -> None:
        loop = self.loop
        if not loop.is_closed() and not loop.is_running():
            loop.close()


_worker_loops = threading.local()


# Runner threads may still be in Python after a timeout or cancellation abandoned
# their attempt; the interpreter must not finalize under them (see
# ``wait_runner_python_calls``). ``App.stop()`` and this exit hook wait, bounded.
_BODY_DRAIN_SECONDS = 10.0


def _drain_runner_python_calls_at_exit() -> None:
    wait_runner_python_calls(_BODY_DRAIN_SECONDS)


atexit.register(_drain_runner_python_calls_at_exit)


def _worker_event_loop() -> asyncio.AbstractEventLoop:
    """This thread's reusable worker event loop (one per worker thread or process)."""
    holder: _WorkerLoop | None = getattr(_worker_loops, "holder", None)
    if holder is None or holder.loop.is_closed():
        holder = _WorkerLoop()
        _worker_loops.holder = holder
    return holder.loop


def _cancel_leftover_tasks(loop: asyncio.AbstractEventLoop) -> None:
    """Cancel tasks a finished coroutine left behind, as ``asyncio.run`` does."""
    leftovers = [task for task in asyncio.all_tasks(loop) if not task.done()]
    if not leftovers:
        return
    for task in leftovers:
        task.cancel()
    loop.run_until_complete(asyncio.gather(*leftovers, return_exceptions=True))


def _cancel_from_runner(loop: asyncio.AbstractEventLoop, task: asyncio.Task[Any]) -> None:
    """Cancel a task body from a runner thread (its attempt timed out or was cancelled)."""
    try:
        loop.call_soon_threadsafe(task.cancel)
    except RuntimeError:
        pass  # the worker loop is already closed: nothing left to stop


_COROUTINE_TIMEOUT_MESSAGE = "the task's execution deadline passed (timeout); its coroutine was cancelled"
_SIGNAL_TIMEOUT_MESSAGE = "the task's execution deadline passed (timeout); clean up and return within timeout_grace"


class _CoroutineAttempt:
    """The coroutine of the attempt running on this thread's worker loop."""

    def __init__(self, loop: asyncio.AbstractEventLoop, task: asyncio.Task[Any]) -> None:
        self.loop = loop
        self.task = task
        self.timed_out = False

    def time_out(self) -> None:
        """The deadline passed: cancel the coroutine; its ``CancelledError`` becomes ``TaskTimeoutError``."""
        self.timed_out = True
        _cancel_from_runner(self.loop, self.task)


def _deliver_deadline_signal(signum: int, frame: Any) -> None:
    """``SIGALRM`` handler of a worker process: the running attempt reached its deadline.

    Raises ``TaskTimeoutError`` inside a synchronous body (only while one runs, so a
    late signal never hits the worker's own code) or cancels the running coroutine.
    """
    del signum, frame
    if getattr(_worker_loops, "deadline_held", False):
        _worker_loops.deadline_due = True
        return
    if task_body_armed():
        raise TaskTimeoutError(_SIGNAL_TIMEOUT_MESSAGE)
    attempt: _CoroutineAttempt | None = getattr(_worker_loops, "attempt", None)
    if attempt is not None:
        attempt.time_out()


@contextmanager
def _hold_deadline() -> Iterator[None]:
    """Deliver this thread's deadline signal after the block instead of inside it.

    For a protocol line written from a task body: half a line would break the
    connection to the runner.
    """
    _worker_loops.deadline_due = False
    _worker_loops.deadline_held = True
    try:
        yield
    finally:
        _worker_loops.deadline_held = False
        if _worker_loops.deadline_due:
            _worker_loops.deadline_due = False
            _deliver_deadline_signal(0, None)


def _run_coroutine(coro: Any) -> Any:
    """Drive a task coroutine to completion from synchronous worker code.

    Runs on this thread's worker loop, keeping the thread's invocation context. If a
    loop is already running here (a dev-mode call made from async code), the
    coroutine runs to completion on a helper thread with its own loop instead.

    At the attempt's deadline, and again when the runner abandons the attempt (end
    of the grace period, cancellation), the coroutine's task is cancelled on its loop:
    the body sees ``asyncio.CancelledError`` at its next ``await``. After a deadline,
    a cancellation that propagates out of the body is reported as ``TaskTimeoutError``.
    """
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        loop = _worker_event_loop()
        task = loop.create_task(coro)
        attempt = _CoroutineAttempt(loop, task)

        on_attempt_abandoned(lambda: _cancel_from_runner(loop, task))
        on_attempt_timeout(attempt.time_out)
        _worker_loops.attempt = attempt  # a worker process's deadline signal finds it here
        try:
            return loop.run_until_complete(task)
        except asyncio.CancelledError as error:
            if attempt.timed_out:
                raise TaskTimeoutError(_COROUTINE_TIMEOUT_MESSAGE) from error
            raise
        finally:
            _worker_loops.attempt = None
            _cancel_leftover_tasks(loop)

    outcome: dict[str, Any] = {}
    context = contextvars.copy_context()

    def _in_helper_thread() -> None:
        try:
            outcome["value"] = context.run(asyncio.run, coro)
        except BaseException as error:  # noqa: BLE001 - re-raised in the caller
            outcome["error"] = error

    helper = threading.Thread(target=_in_helper_thread, name="rustvello-async-dev")
    helper.start()
    helper.join()
    if "error" in outcome:
        raise outcome["error"]
    return outcome["value"]


def _call_task_function(fn: Callable[..., Any], kwargs: dict[str, Any]) -> Any:
    """Call a task body; an ``async def`` body is awaited on the worker's event loop.

    ``call_task_body`` arms the timeout delivery only while ``fn`` itself runs, so
    ``TaskTimeoutError`` is raised inside the body and never in this wrapper.
    """
    result = call_task_body(fn, kwargs)
    if inspect.iscoroutine(result):
        return _run_coroutine(result)
    return result


def _run_python_task(fn: Callable[..., Any], args_json: str) -> str:
    args_dict: dict[str, str] = json.loads(args_json)
    deserialized = {key: json.loads(value) for key, value in args_dict.items()}
    carried = carry_running_invocation()
    try:
        with _invocation_trace_context():
            return json.dumps(_call_task_function(fn, deserialized))
    finally:
        if carried is not None:
            carried.var.reset(carried)


def _bind(fn: Callable[..., Any], args: tuple[Any, ...], kwargs: Mapping[str, Any]) -> dict[str, str]:
    """All arguments of a call by name, defaults included, each as JSON."""
    signature = inspect.signature(fn)
    bound = signature.bind(*args, **kwargs)
    bound.apply_defaults()
    values = dict(bound.arguments)
    for parameter in signature.parameters.values():
        if parameter.kind is inspect.Parameter.VAR_KEYWORD:
            values.update(values.pop(parameter.name))
    return {name: json.dumps(value) for name, value in values.items()}


def _check_key_arguments(fn: Callable[..., Any], key_arguments: list[str]) -> None:
    """Refuse a misspelled name: its runs would all share one key, without a word."""
    parameters = inspect.signature(fn).parameters
    if any(parameter.kind is inspect.Parameter.VAR_KEYWORD for parameter in parameters.values()):
        return
    for key in key_arguments:
        if key not in parameters:
            raise ValueError(
                f"key_arguments entry `{key}` does not match any function parameter. "
                f"Valid parameters: {', '.join(parameters)}"
            )


class TaskLanguage(str, Enum):
    Rust = "rust"
    Python = "python"


def _split_task_name(name: str, language: TaskLanguage | str = TaskLanguage.Python) -> tuple[str, str, str]:
    """``module.name`` or ``language::module.name`` as ``(language, module, name)``."""
    if "::" in name:
        language, _, name = name.partition("::")
    module, _, task_name = name.rpartition(".")
    if not module or not task_name:
        raise ValueError(f"task name {name!r} must look like 'package.module.task'")
    return TaskLanguage(language).value, module, task_name


@dataclasses.dataclass(frozen=True)
class CurrentInvocation:
    """What :meth:`App.current_invocation` knows about the task attempt running right now."""

    invocation_id: str
    task_key: str
    num_retries: int
    arguments: dict[str, Any]
    carry: Any = None
    """What the last :class:`rustvello.Retry` handed to this attempt (``None`` when never set)."""


class _OpenWait(Protocol):
    """A task body waits for other runs, and its worker knows; until ``end()``."""

    def narrow(self, invocation_ids: list[str]) -> None:
        """Wait only for these runs from now on."""

    def check(self) -> None:
        """Called often; raises when the worker gave up this attempt."""

    def end(self) -> None: ...


# How the body of this context tells the runner in another process that it waits;
# set by ``rustvello.worker``.
_report_wait: contextvars.ContextVar[Callable[[list[str]], _OpenWait] | None] = contextvars.ContextVar(
    "rustvello_report_wait", default=None
)


_CHECK_SECONDS = 0.1
"""How long a wait may keep Python from seeing Ctrl-C, or that the worker gave up the attempt."""

_FIRST_PAUSE_SECONDS = 0.05

# Not the shared one: a task that seeds ``random`` gets the same numbers whether it waits or not.
_random = random.Random()


class _Pause(NamedTuple):
    """What to do until the next look at the statuses."""

    runs: list[str]
    """An end of one of these ends the pause; the store knows them all."""
    at_least: float
    at_most: float
    check: Callable[[], None] | None
    """To call every ``_CHECK_SECONDS``."""


# Yields pauses and calls to the store; each call is answered with what it returned.
_Looks = Generator[_Pause | Callable[[], Any], Any, list[Any]]


def _look_until_ended(
    app: App,
    invocations: Sequence[Invocation],
    timeout: float,
    longest_pause: float,
    late: Callable[[list[InvocationStatus]], str],
) -> _Looks:
    """Look at the runs until all have ended, and return their results; yields a pause before each further look.

    Every wait for other runs goes through here. Inside a task body, the worker is told what the
    body waits for, and lends these runs a slot while this lasts. ``late`` says what is wrong at the
    timeout. Drive it with :func:`_wait` or :func:`_wait_async`.

    It never calls the store itself: a store may take seconds to answer, and only the driver
    knows whether its thread may block. So it yields the call and is sent the answer.
    """
    results: list[Any] = [None if run._finished is None else run._finished.outcome() for run in invocations]
    still = {index: run for index, run in enumerate(invocations) if run._finished is None}
    seen: dict[int, InvocationStatus] = {}
    unstarted: set[int] = set()  # steps of then(): the store has no status of them yet
    began = time.monotonic()
    waiting: list[str] = []
    wait: _OpenWait | None = None
    try:
        while still:
            statuses = yield partial(app._engine.get_statuses, [str(run.id) for run in still.values()])
            for index, run in list(still.items()):
                status = statuses.get(str(run.id))
                if status is not None:
                    unstarted.discard(index)
                elif index in unstarted:
                    continue  # not asked again one by one
                else:
                    status = yield partial(app._engine.get_status, run.id)  # raises when nobody knows this id
                    unstarted.add(index)
                seen[index] = status
                if status.is_terminal():
                    results[index] = yield partial(run._outcome, status)
                    del still[index]
            if not still:
                break
            waited = time.monotonic() - began
            if waited >= timeout:
                raise TimeoutError(late([seen[index] for index in still]))

            first, before = not waiting, len(waiting)
            waiting = [str(run.id) for run in still.values()]
            if first:
                wait = yield partial(app._engine.begin_wait, waiting)
                if wait is None and (report := _report_wait.get()) is not None:
                    wait = report(waiting)
            elif wait is not None and len(waiting) < before:
                wait.narrow(waiting)

            pause = longest_pause
            if not unstarted.isdisjoint(still):
                # The store cannot tell of these, so look often, but less often the longer it takes.
                pause = min(pause, max(_FIRST_PAUSE_SECONDS, waited / 10))
            yield _Pause(
                runs=[str(run.id) for index, run in still.items() if index not in unstarted],
                # Many short runs that end one by one share a look, and so do wrong hints.
                at_least=0.0 if first else _FIRST_PAUSE_SECONDS,
                at_most=min(pause * _random.uniform(0.75, 1.0), max(0.0, began + timeout - time.monotonic())),
                check=None if wait is None else wait.check,
            )
            if wait is not None:
                wait.check()
        return results
    finally:
        if wait is not None:
            wait.end()


def _wait(app: App, looks: _Looks) -> list[Any]:
    answer: Any = None
    try:
        while True:
            pause = looks.send(answer)
            if not isinstance(pause, _Pause):  # a call to the store
                answer = pause()
                continue
            answer = None
            until = time.monotonic() + pause.at_most
            end = app._engine.wait_for_end(pause.runs, pause.at_least, pause.at_most)
            try:
                while (left := until - time.monotonic()) > 0 and not end.wait(min(left, _CHECK_SECONDS)):
                    if pause.check is not None:
                        pause.check()
            finally:
                end.stop()
    except StopIteration as done:
        results: list[Any] = done.value
        return results
    finally:
        looks.close()  # ends the wait now, not when the traceback is dropped


async def _wait_async(app: App, looks: _Looks) -> list[Any]:
    """:func:`_wait` for an event loop: no thread is held during a pause, the loop is told of the end.

    Each call to the store runs in a thread of the loop's default executor, because it blocks.
    ``to_thread`` takes the context variables along, and with them the running invocation.
    """
    loop = asyncio.get_running_loop()
    answer: Any = None
    try:
        while True:
            pause = looks.send(answer)
            if not isinstance(pause, _Pause):  # a call to the store
                answer = await asyncio.to_thread(pause)
                continue
            answer = None
            until = loop.time() + pause.at_most
            news = asyncio.Event()
            end = app._engine.wait_for_end(pause.runs, pause.at_least, pause.at_most, partial(_tell, loop, news))
            try:
                while not news.is_set() and (left := until - loop.time()) > 0:
                    with suppress(TimeoutError):
                        await asyncio.wait_for(news.wait(), left if pause.check is None else min(left, _CHECK_SECONDS))
                    if pause.check is not None:
                        pause.check()
            finally:
                end.stop()
    except StopIteration as done:
        results: list[Any] = done.value
        return results
    finally:
        looks.close()


def _tell(loop: asyncio.AbstractEventLoop, news: asyncio.Event) -> None:
    with suppress(RuntimeError):  # the loop was closed: nobody waits
        loop.call_soon_threadsafe(news.set)


class Invocation:
    """Handle to a submitted task invocation.

    Obtain one by calling a :class:`TaskHandle`::

        inv = my_task(arg1, arg2)
        result = inv.result(timeout=30)

    In ``dev_mode_force_sync`` mode the result is computed immediately and
    stored on the object, so ``.result()`` returns without polling.
    """

    def __init__(
        self,
        app: "App",
        invocation_id: InvocationId,
        *,
        finished: FinishedRun | None = None,
    ) -> None:
        self._app = app
        self._invocation_id = invocation_id
        self._finished = finished  # how it ended, in synchronous dev mode

    @property
    def id(self) -> InvocationId:
        return self._invocation_id

    @property
    def status(self) -> InvocationStatus:
        """The status now. A step of :meth:`then` is ``PENDING`` until the runs before it have ended."""
        if self._finished is not None:
            return self._finished.status
        return self._app._engine.get_status(self._invocation_id)

    @property
    def saved_on(self) -> Literal["disk", "memory"] | None:
        """What the store had this run on when it answered: ``"disk"``, ``"memory"`` or ``None``.

        Celler goes on while a disk is slow or away, and says ``"memory"`` then: the run
        outlives a crash of the process, not the loss of the machine. It does not change
        later on this object; ``rustvello celler status`` and the store page of the monitor
        say what is true now.

        ``None``: the backend does not tell, or this object does not come from a submit, as
        a step of :meth:`then`.
        """
        if self._finished is not None:
            return None  # dev mode: no store has it
        return self._invocation_id.saved_on

    def then(self, *steps: "Step", into: str | None = None, **arguments: Any) -> "Invocation":
        """Run a task with the result of this run, once it has succeeded. No worker waits.

        ``price.then(add_tax, rate=0.2)`` gives the result to the first parameter of
        ``add_tax`` that has no value here; ``into="price"`` names another one.
        Returns the new run at once: wait for it, cancel it, or go on with ``then``.
        If this run does not succeed, the next one never runs, and its
        ``result()`` raises the first error.

        Several steps in one call run one after the other and are stored in one
        write, so a crash of this process leaves all of them or none:
        ``price.then(add_tax, (send_receipt, {"email": "a@example.org"}))``.
        Returns the last one.
        """
        from rustvello.then import start_after

        return start_after(self._app, [self], steps, into, arguments, as_list=False)

    def cancel(self) -> bool:
        """Cancel this invocation if it has not finished.

        A step of :meth:`then` that has not started never runs, and neither do the
        steps after it; the runs before it go on.

        Returns ``True`` when this call cancelled it, ``False`` when it had
        already finished. Queued or backing-off invocations never run; a
        running attempt is abandoned by its worker (an ``async def`` body is
        cancelled at its next ``await``; a synchronous function keeps running in
        its thread but its result is discarded). Side effects already performed are not undone.
        """
        if self._finished is not None:
            return False  # dev mode: already executed inline
        return bool(self._app._engine.cancel(self._invocation_id))

    def send_signal(self, name: str, value: Any = None) -> bool:
        """Send a signal to this workflow; see :meth:`App.send_signal`."""
        if self._finished is not None:
            return False  # dev mode: already executed inline
        return self._app.send_signal(self._invocation_id, name, value)

    def result(self, timeout: float = 60.0, poll_interval: float = 1.0) -> Any:
        """Block until the result is available or *timeout* seconds have elapsed.

        Returns the deserialized result (parsed from JSON). Inside a task, the
        worker lends an extra slot to the run waited for, so it can start although
        this task keeps its own slot; see ``AppConfig.max_lent_slots``.

        The store says when the run has ended. *poll_interval* is the longest time
        between two looks at its status, in seconds, for when no word comes.

        Raises:
            RuntimeError: if the invocation reached a FAILED terminal state
                (a task that exceeded its ``timeout`` fails with
                ``TaskTimeoutError`` in the message).
            InvocationCancelledError: if the invocation was cancelled, or the
                waiting task itself.
            CycleDetectedError: if a task waits for its own result.
            TimeoutError: if the timeout is reached before a terminal state.
        """
        return _wait(self._app, self._looks(timeout, poll_interval))[0]

    async def result_async(self, timeout: float = 60.0, poll_interval: float = 1.0) -> Any:
        """Await the result without blocking the event loop (for ``async def`` tasks).

        Same contract as :meth:`result`. The short looks at the store run in the loop's
        default executor; between them no thread waits.
        """
        return (await _wait_async(self._app, self._looks(timeout, poll_interval)))[0]

    def _looks(self, timeout: float, longest_pause: float) -> _Looks:
        def late(statuses: list[InvocationStatus]) -> str:
            return f"Invocation {self._invocation_id} still {statuses[0]} after {timeout}s"

        return _look_until_ended(self._app, [self], timeout, longest_pause, late)

    def _outcome(self, status: InvocationStatus) -> Any:
        """The result of this run, which ended with ``status``; raises when it failed or was cancelled."""
        str_status = str(status)
        if str_status == "FAILED":
            raise RuntimeError(f"Task failed: {self._app._failure_message(self._invocation_id)}")
        if str_status == "CANCELLED":
            raise InvocationCancelledError(f"invocation {self._invocation_id} was cancelled")
        raw = self._app._engine.get_result(self._invocation_id)
        return None if raw is None else json.loads(raw)


class TaskHandle:
    """A registered task. Calling the handle submits the task and returns an :class:`Invocation`."""

    def __init__(
        self,
        app: "App",
        func: Callable[..., Any],
        language: str,
        module: str,
        name: str,
    ) -> None:
        self._app = app
        self._func = func
        self._language = language
        self._module = module
        self._name = name
        self._key = f"{self._language}::{module}.{name}"
        self.__name__ = func.__name__
        self.__doc__ = func.__doc__
        self.__wrapped__ = func

    def __call__(self, *args: Any, **kwargs: Any) -> Invocation:
        """Submit the task. Positional and keyword args are both accepted."""
        return self._dispatch(_bind(self._func, args, kwargs))

    def submit(self, **kwargs: Any) -> Invocation:
        """Explicit keyword-only submission (alternative to calling the handle)."""
        return self(**kwargs)

    def submit_many(self, calls: Iterable[Mapping[str, Any]]) -> list[Invocation]:
        """Submit the task once per item of ``calls`` (its keyword arguments), in order.

        ``add.submit_many([{"x": 1, "y": 2}, {"x": 3, "y": 4}])``. Much faster than
        a loop on SQLite and PostgreSQL, which save each block of up to 500 tasks
        in one transaction: 500 tasks or fewer are all submitted or none. In a
        longer list a failure can leave the earlier blocks submitted; the error
        then says how many, so submit only the others again. Other backends
        submit one task after another. Combine with
        :meth:`App.wait_results` or :meth:`App.when_all`.
        """
        serialized = [_bind(self._func, (), kwargs) for kwargs in calls]
        if self._app._dev_mode_force_sync:
            return [self._dispatch(arguments) for arguments in serialized]
        traceparent, tracestate = _current_trace_carrier()
        ids = self._app._engine.submit_many(
            self._language, self._module, self._name, serialized, traceparent, tracestate
        )
        return [Invocation(self._app, inv_id) for inv_id in ids]

    def submit_with_id(self, invocation_id: InvocationId, **kwargs: Any) -> Invocation:
        """Retry an ambiguous durable submission with the same ID and content.

        Requires the co-located SQLite runtime; synchronous dev mode is not durable.
        Keep the same parent/workflow/W3C context when replaying a submission.
        """
        if self._app._dev_mode_force_sync and self._key not in self._app._mocks:
            raise ValueError("durable submission is unavailable in synchronous dev mode")
        return self._dispatch(_bind(self._func, (), kwargs), invocation_id)

    def submit_with_key(self, key: str, **kwargs: Any) -> Invocation:
        """Submit at most once per idempotency ``key`` (a request id, an order id).

        The invocation id is ``InvocationId.from_key(task key, key)``, submitted
        through :meth:`submit_with_id`: repeating the call with the same key and
        arguments returns the same invocation, the same key with other arguments
        raises. Needs SQLite or PostgreSQL. The key deduplicates submissions only;
        the task body still runs at least once, so keep its side effects idempotent.
        """
        invocation_id = InvocationId.from_key(self._key, key)
        return self.submit_with_id(invocation_id, **kwargs)

    @property
    def is_workflow_task(self) -> bool:
        """Whether this handle was registered as an explicit workflow root."""
        return bool(self._app._task_configs.get(self._key, {}).get("is_workflow_task", False))

    def _make_rust_wrapper(self) -> Callable[[str], str]:
        """Return a fresh wrapper callable suitable for ``register_task``."""
        fn = self._func

        def _wrapper(args_json: str) -> str:
            return _run_python_task(fn, args_json)

        return _wrapper

    def _dispatch(self, serialized: dict[str, str], invocation_id: InvocationId | None = None) -> Invocation:
        """Route to call_sync or submit depending on the app mode."""
        if (mock := self._app._mocks.get(self._key)) is not None:
            return mock.run(serialized, invocation_id)
        if self._app._dev_mode_force_sync:
            from rustvello.steps import _inline_body

            inline_id = InvocationId()  # synthetic — not stored in the broker
            deserialized = {key: json.loads(value) for key, value in serialized.items()}
            with _inline_body(str(inline_id), self.is_workflow_task):
                result = _call_task_function(self._func, deserialized)
            raw = json.dumps(result)
            value = json.loads(raw)
            return Invocation(
                self._app,
                inline_id,
                finished=FinishedRun(f"{self._module}.{self._name}", result=value),
            )
        traceparent, tracestate = _current_trace_carrier()
        inv_id = self._app._engine.submit_task(
            self._language,
            self._module,
            self._name,
            serialized,
            traceparent,
            tracestate,
            invocation_id,
        )
        return Invocation(self._app, inv_id)


class ForeignTaskHandle:
    """A task implemented by another language runtime."""

    def __init__(
        self,
        app: "App",
        func: Callable[..., Any],
        language: TaskLanguage,
        module: str,
        name: str,
        queue: str = "default",
        priority: float = 0.0,
    ) -> None:
        self._app = app
        self._func = func
        self._language = language.value
        self._queue = queue
        self._priority = priority
        self._module = module
        self._name = name
        self._key = f"{self._language}::{module}.{name}"
        self.__name__ = func.__name__
        self.__doc__ = func.__doc__
        self.__wrapped__ = func

    def __call__(self, *args: Any, **kwargs: Any) -> Invocation:
        serialized = _bind(self._func, args, kwargs)
        if (mock := self._app._mocks.get(self._key)) is not None:
            return mock.run(serialized)
        if self._app._dev_mode_force_sync:
            raise RuntimeError(
                f"{self._module}.{self._name} is a {self._language} task: there is no code here to run it in "
                "synchronous dev mode (dev_mode_force_sync). Replace it with app.mock(), or test with a worker"
            )
        traceparent, tracestate = _current_trace_carrier()
        inv_id = self._app._engine.submit_task(
            self._language,
            self._module,
            self._name,
            serialized,
            traceparent,
            tracestate,
        )
        return Invocation(self._app, inv_id)

    def submit(self, **kwargs: Any) -> Invocation:
        return self(**kwargs)


class App:
    """Rustvello standalone application.

    Provides a minimal, ergonomic task-queue interface on top of the compiled
    ``Rustvello`` PyO3 class.  All task arguments and results are JSON.

    Args:
        app_id: Unique identifier for this application instance.
        dev_mode_force_sync: When ``True``, tasks execute synchronously in the
            calling thread — useful for testing without a separate worker.
            Left unset it follows the resolved configuration, so
            ``RUSTVELLO__DEV_MODE_FORCE_SYNC=true`` switches a whole test suite to
            inline execution without touching any code.
        backend: Backend type — ``"memory"`` (default), ``"sqlite"``,
            ``"redis"``, ``"postgres"``, ``"mongo"``, ``"mongo3"`` or ``"celler"``.
            ``broker="rabbitmq"`` puts the queue in RabbitMQ and works with
            ``"mongo"``, ``"mongo3"``, ``"celler"`` and ``"memory"`` only.
        db_path: SQLite database file path (for ``backend="sqlite"``).
        redis_url: Redis connection URL (for ``backend="redis"``).
        postgres_url: PostgreSQL connection string (for ``backend="postgres"``).
        mongo_url: MongoDB connection URI (``backend="mongo"`` or ``"mongo3"``).
            ``"mongo"`` connects here, so the app fails at start when MongoDB is down.
        mongo_db: MongoDB database name *prefix* (``backend="mongo"`` or
            ``"mongo3"``): the data lives in ``<mongo_db>_<app_id>``, so the
            default ``"rustvello"`` and ``app_id="shop"`` use ``rustvello_shop``.
            The credentials need ``readWrite`` on that database. Pass
            ``mongo_db_verbatim=True`` to use ``mongo_db`` exactly, for a
            database provisioned ahead of time (see the storage and permissions
            documentation page).
        mongo_db_verbatim: Use ``mongo_db`` as the database name with no
            ``_<app_id>`` suffix. Every process of the app must then pass the
            same name.
        celler_url: Where the Celler store is (``backend="celler"``, new and not yet
            used in production): a folder that one process holds at a time;
            ``"auto:<folder>"`` for all processes of this machine, where the first one
            starts a process for the store (a keeper); keepers that you run, as
            ``"celler://host:port[,host:port]"``; or ``"memory:"``.
        celler_secret: Secret of the keepers, when they have one. It can also stand
            in the URL, before an ``@``.
        celler_settings: Settings of a store in this process, for example
            ``{"memory_bytes": 512 * 1024 * 1024}``, or of the connection to keepers,
            for example ``{"deadline_ms": 60_000}``; see the Celler documentation page.
        otlp_endpoint: OTLP/HTTP endpoint for lifecycle telemetry.
        otlp_bearer_token: Bearer token paired with ``otlp_endpoint``.
        payload_inline_threshold: Arguments and results of this many bytes
            (serialized) or more are compressed and kept in the backend's payload
            store; records hold a reference. ``None``: 64 KiB.
        max_payload_size: Largest argument or result accepted, in bytes. A larger
            argument fails the submit with ``PayloadTooLargeError`` before anything
            is written. ``None``: 1 GiB.

    Example::

        app = App(dev_mode_force_sync=True)

        @app.task
        def add(x: int, y: int) -> int:
            return x + y

        inv = add(1, 2)
        assert inv.result(timeout=5) == 3

    Backend selection::

        app = App(backend="sqlite", db_path="./tasks.db")
        app = App(backend="redis", redis_url="redis://localhost:6379")
    """

    def __init__(
        self,
        app_id: str = "rustvello",
        dev_mode_force_sync: bool | None = None,
        *,
        backend: str = "memory",
        db_path: str = "./rustvello.db",
        sqlite_synchronous: str = "FULL",
        sqlite_busy_timeout_ms: int = 5000,
        config: AppConfig | None = None,
        redis_url: str = "redis://127.0.0.1:6379",
        postgres_url: str = "postgresql://localhost/rustvello",
        mongo_url: str | None = None,
        mongo_db: str = "rustvello",
        mongo_db_verbatim: bool = False,
        mongo_host: str | None = None,
        mongo_port: int | None = None,
        mongo_username: str | None = None,
        mongo_password: str | None = None,
        mongo_auth_source: str | None = None,
        celler_url: str = "./rustvello.celler",
        celler_secret: str | None = None,
        celler_settings: dict[str, Any] | None = None,
        broker: str | None = None,
        rabbitmq_url: str = "amqp://guest:guest@127.0.0.1:5672",
        rabbitmq_prefix: str | None = None,
        import_path: str | None = None,
        otlp_endpoint: str | None = None,
        otlp_bearer_token: str | None = None,
        payload_inline_threshold: int | None = None,
        max_payload_size: int | None = None,
    ) -> None:
        if (otlp_endpoint is None) != (otlp_bearer_token is None):
            raise ValueError("otlp_endpoint and otlp_bearer_token must be provided together")
        self._app_id = app_id
        self._backend_name = backend.lower()
        self._broker_name = broker.lower() if broker else None
        self._celler_url = celler_url
        self._import_path = import_path
        self._tasks: dict[str, TaskHandle] = {}
        self._foreign_tasks: dict[str, ForeignTaskHandle] = {}
        self._task_configs: dict[str, dict[str, Any]] = {}
        self._backend_objects: dict[str, Any] | None = None
        self._runner = None
        self._runner_thread: threading.Thread | None = None
        self._triggers: list[_TriggerDef] = []
        self._otlp_endpoint = otlp_endpoint
        self._otlp_bearer_token = otlp_bearer_token
        self._telemetry_stopped = False
        self._last_runner_telemetry: dict[str, int] | None = None

        if config is None:
            # RUSTVELLO__* env vars, ./pyproject.toml [tool.rustvello.app] and defaults,
            # like the Rust builder; explicit constructor arguments win.
            config = AppConfig.from_env(app_id=app_id)
        elif config.app_id != app_id:
            raise ValueError(f"AppConfig app_id {config.app_id!r} must match App app_id {app_id!r}")
        if dev_mode_force_sync is None:
            # unset: follow the resolved configuration, so RUSTVELLO__DEV_MODE_FORCE_SYNC reaches
            # an App built with an explicit AppConfig; passing the argument still wins
            dev_mode_force_sync = config.dev_mode_force_sync
        config.dev_mode_force_sync = dev_mode_force_sync
        self._dev_mode_force_sync = dev_mode_force_sync
        self._mocks: dict[str, TaskMock] = {}
        self._config = config

        if mongo_url is None:
            mongo_url = (
                _mongo_url_from_parts(mongo_host, mongo_port, mongo_username, mongo_password, mongo_auth_source)
                if any(
                    v is not None for v in (mongo_host, mongo_port, mongo_username, mongo_password, mongo_auth_source)
                )
                else "mongodb://localhost:27017"
            )
        backends = _create_backends(
            self._backend_name,
            app_id,
            db_path=db_path,
            sqlite_synchronous=sqlite_synchronous,
            sqlite_busy_timeout_ms=sqlite_busy_timeout_ms,
            redis_url=redis_url,
            postgres_url=postgres_url,
            mongo_url=mongo_url,
            mongo_db=mongo_db,
            mongo_db_verbatim=mongo_db_verbatim,
            celler_url=celler_url,
            celler_secret=celler_secret,
            celler_settings=celler_settings,
            broker=self._broker_name,
            rabbitmq_url=rabbitmq_url,
            rabbitmq_prefix=rabbitmq_prefix or app_id,
            payload_inline_threshold=payload_inline_threshold,
            max_payload_size=max_payload_size,
        )
        self._backend_objects = backends
        self._engine = Rustvello.from_backends(
            backends["orchestrator"],
            backends["state_backend"],
            backends["broker"],
            backends["trigger"],
            backends["client_data_store"],
            config,
        )
        if otlp_endpoint is not None and otlp_bearer_token is not None:
            self._engine.enable_otlp(otlp_endpoint, otlp_bearer_token)

    def task(
        self,
        func: Callable[..., Any] | None = None,
        *,
        max_retries: int = 0,
        running_concurrency: int | None = None,
        concurrency: str = "unlimited",
        key_arguments: list[str] | None = None,
        blocking: bool = False,
        queue: str = "default",
        priority: float = 0.0,
        retry_for: tuple[type[BaseException], ...] = (),
        replace: bool = False,
        retry_delay: float = 0.0,
        retry_max_delay: float = 300.0,
        retry_backoff: float = 2.0,
        retry_jitter: str = "equal",
        timeout: float | None = None,
        retry_on_timeout: bool = True,
        timeout_grace: float = 10.0,
        max_recoveries: int | None = None,
        _is_workflow_task: bool = False,
        on_concurrency_limit: str = "skip",
        rate_limit: str | None = None,
        rate_limit_by: str = "task",
        rate_limit_burst: int | None = None,
    ) -> Any:
        """Register a function as a distributed task.

        Can be used as a bare decorator or with keyword arguments::

            @app.task
            def simple(x: int) -> int: ...

            @app.task
            async def fetch(url: str) -> str: ...  # awaited on the worker's event loop

            @app.task(max_retries=3)
            def resilient(x: int) -> int: ...

            @app.task(concurrency="keys", key_arguments=["user_id"])
            def per_user(user_id: str, data: str) -> str: ...

            @app.task(rate_limit="10/m", rate_limit_by="keys", key_arguments=["customer_id"])
            def call_partner(customer_id: str) -> None: ...

        Args:
            max_retries: How many times to retry on failure (default 0).
            running_concurrency: Maximum simultaneous executions (``None`` = unlimited).
            concurrency: Concurrency control mode — ``"unlimited"``, ``"task"``,
                ``"arguments"``, or ``"keys"``.
            key_arguments: Argument names for ``concurrency="keys"`` and
                ``rate_limit_by="keys"``.
            blocking: If ``True``, the task will block a runner slot while
                waiting for sub-task results.
            queue: Broker queue shared by initial submission, recovery and retries.
            priority: Larger values are claimed first within a queue.
            retry_for: Exception classes that trigger a retry. An exception matches
                when its class or one of its parent classes is listed (exact
                ``__qualname__``, stored as ``retry_for_errors``). Empty means every
                exception retries while ``max_retries`` allows. Raising
                :class:`rustvello.Retry` always asks for a retry.
            replace: Re-register a task already known under the same ``module.name``
                (module reloads, tests redefining a task) instead of raising.
            retry_delay: Seconds before the first retry (default 0: retry at once).
                Retry ``n`` waits ``min(retry_max_delay, retry_delay * retry_backoff**n)``
                with jitter. The wait is stored in the backend, not slept in a worker.
            retry_max_delay: Upper bound of the retry delay before jitter (seconds).
            retry_backoff: Growth factor of the delay per retry (>= 1.0).
            retry_jitter: ``"equal"`` (default: half the delay plus a random half),
                ``"full"`` (random in ``[0, delay]``) or ``"none"``.
            timeout: Execution deadline of one attempt in seconds (``None`` = none).
                At the deadline ``rustvello.TaskTimeoutError`` is raised inside the body, so ``finally``
                blocks and ``except`` handlers run. In a worker process
                (``num_processes``) it interrupts ``time.sleep`` and blocking reads;
                in a worker thread it lands between Python bytecodes, so not inside
                a blocking C call (only when that call returns); an ``async def``
                body gets ``asyncio.CancelledError`` at its next ``await``. A body
                that catches it and returns keeps its result; one that raises fails
                with that error.
            retry_on_timeout: Whether a timed-out attempt may be retried.
            timeout_grace: Seconds a body may keep running after the timeout was
                raised inside it (default 10). Then the attempt fails with
                ``TaskTimeoutError``: the worker process is killed, a coroutine is
                dropped, a thread is abandoned (it keeps running; its result is
                discarded). ``0`` does this right at the deadline.
            max_recoveries: Times an invocation may be recovered after its worker
                died, instead of ``AppConfig.max_invocation_recoveries``. ``0`` never
                recovers: the run fails with ``RecoveryLimitExceeded``, so the body
                runs at most once. ``None`` uses the app value.
            on_concurrency_limit: What a run refused by ``running_concurrency``
                does. ``"skip"`` (default) drops it as
                ``CONCURRENCY_CONTROLLED_FINAL``. ``"wait"`` parks it once
                (``CONCURRENCY_CONTROLLED``) and queues it again, in arrival
                order, when a run of the same key frees its place.
            rate_limit: Most starts per period, counted over all workers:
                ``"10/s"``, ``"10/m"``, ``"10/h"`` or ``"10/d"`` (at most 1000 per
                second). A run over the limit waits in the queue and holds no
                worker. Every start counts, also a retry, a recovery and a workflow
                that goes on after a wait. No effect with ``dev_mode_force_sync``.
            rate_limit_by: ``"task"`` (default): one limit for the whole task.
                ``"keys"``: one limit per value of ``key_arguments``; not together
                with ``concurrency="task"``.
            rate_limit_burst: Starts allowed at once after a quiet time, 1 to 1000.
                ``None``: one second's worth, at least 1, so ``"10/m"`` starts one
                run every 6 seconds.

        Returns:
            A :class:`TaskHandle` that submits the task when called.
        """
        if on_concurrency_limit not in ("skip", "wait"):
            raise ValueError(f"on_concurrency_limit must be 'skip' or 'wait', not {on_concurrency_limit!r}")
        extra_config = {
            "max_retries": max_retries,
            "running_concurrency": running_concurrency,
            "concurrency": concurrency,
            "key_arguments": key_arguments or [],
            "blocking": blocking,
            "is_workflow_task": _is_workflow_task,
            "queue": queue,
            "priority": priority,
            "retry_for_errors": [cls.__qualname__ for cls in retry_for],
            "retry_delay": retry_delay,
            "retry_max_delay": retry_max_delay,
            "retry_backoff": retry_backoff,
            "retry_jitter": retry_jitter,
            "timeout": timeout,
            "retry_on_timeout": retry_on_timeout,
            "timeout_grace": timeout_grace,
            "max_recoveries": max_recoveries,
            "on_concurrency_limit": on_concurrency_limit,
            "rate_limit": rate_limit,
            "rate_limit_by": rate_limit_by,
            "rate_limit_burst": rate_limit_burst,
        }

        def decorator(fn: Callable[..., Any]) -> TaskHandle:
            if inspect.isasyncgenfunction(fn):
                raise TypeError("Rustvello tasks must be a function or an async function, not an async generator")

            module = fn.__module__
            name = fn.__name__
            if rate_limit is not None and rate_limit_by.lower() == "keys":
                _check_key_arguments(fn, key_arguments or [])

            task_config = TaskConfig(
                max_retries=max_retries,
                running_concurrency=running_concurrency,
                is_workflow_task=_is_workflow_task,
                queue=queue,
                priority=priority,
                retry_for_errors=[cls.__qualname__ for cls in retry_for],
                max_recoveries=max_recoveries,
            ).with_retry_policy(
                retry_delay=retry_delay,
                retry_max_delay=retry_max_delay,
                retry_backoff=retry_backoff,
                retry_jitter=retry_jitter,
                timeout=timeout,
                retry_on_timeout=retry_on_timeout,
                timeout_grace=timeout_grace,
            )
            # Not only for the runner: the process that submits a run puts it in line.
            task_config = task_config.with_rate_limit(
                rate_limit=rate_limit,
                rate_limit_by=rate_limit_by,
                rate_limit_burst=rate_limit_burst,
                key_arguments=key_arguments,
                concurrency_control=concurrency,
                on_concurrency_limit=on_concurrency_limit,
            )

            def _rust_wrapper(args_json: str) -> str:
                return _run_python_task(fn, args_json)

            key = f"python::{module}.{name}"
            if replace and key in self._tasks:
                self._engine.unregister_task(module, name)
            self._engine.register_task(module, name, _rust_wrapper, task_config)
            handle = TaskHandle(self, fn, "python", module, name)
            self._tasks[key] = handle
            self._task_configs[key] = extra_config
            return handle

        if func is not None:
            return decorator(func)
        return decorator

    def workflow(
        self,
        func: Callable[..., Any] | None = None,
        *,
        max_retries: int = 0,
        running_concurrency: int | None = None,
        concurrency: str = "unlimited",
        key_arguments: list[str] | None = None,
        queue: str = "default",
        priority: float = 0.0,
        retry_for: tuple[type[BaseException], ...] = (),
        replace: bool = False,
        retry_delay: float = 0.0,
        retry_max_delay: float = 300.0,
        retry_backoff: float = 2.0,
        retry_jitter: str = "equal",
        timeout: float | None = None,
        retry_on_timeout: bool = True,
        timeout_grace: float = 10.0,
        max_recoveries: int | None = None,
        on_concurrency_limit: str = "skip",
        rate_limit: str | None = None,
        rate_limit_by: str = "task",
        rate_limit_burst: int | None = None,
    ) -> Any:
        """Register a function as an explicit workflow root.

        Workflows are submitted like tasks, but their root invocation records a
        workflow run and child task submissions inherit its workflow identity.
        Use ``rustvello.workflow_root()`` inside the workflow body for
        saved steps, sleeps, signals, and deterministic ``random()``,
        ``utc_now()``, and ``uuid()`` operations.
        """
        return self.task(
            func,
            max_retries=max_retries,
            running_concurrency=running_concurrency,
            concurrency=concurrency,
            key_arguments=key_arguments,
            blocking=True,
            queue=queue,
            priority=priority,
            retry_for=retry_for,
            replace=replace,
            retry_delay=retry_delay,
            retry_max_delay=retry_max_delay,
            retry_backoff=retry_backoff,
            retry_jitter=retry_jitter,
            timeout=timeout,
            retry_on_timeout=retry_on_timeout,
            timeout_grace=timeout_grace,
            max_recoveries=max_recoveries,
            _is_workflow_task=True,
            on_concurrency_limit=on_concurrency_limit,
            rate_limit=rate_limit,
            rate_limit_by=rate_limit_by,
            rate_limit_burst=rate_limit_burst,
        )

    def foreign_task(
        self,
        language: TaskLanguage,
        func: Callable[..., Any] | None = None,
        *,
        module: str | None = None,
        name: str | None = None,
        queue: str = "default",
        priority: float = 0.0,
    ) -> Any:
        """Declare a typed task implemented by another language runtime.

        ``queue`` and ``priority`` say where the submitted task goes. Everything else,
        such as retries and timeouts, belongs to the function with the code: set it there.
        """
        language = TaskLanguage(language)
        config = TaskConfig(queue=queue, priority=priority)

        def decorator(fn: Callable[..., Any]) -> ForeignTaskHandle:
            foreign_module = module or fn.__module__
            foreign_name = name or fn.__name__
            self._engine.register_foreign_task(language.value, foreign_module, foreign_name, config)
            handle = ForeignTaskHandle(self, fn, language, foreign_module, foreign_name, queue, priority)
            self._foreign_tasks[f"{language.value}::{foreign_module}.{foreign_name}"] = handle
            return handle

        if func is not None:
            return decorator(func)
        return decorator

    # --- Runner ----------------------------------------------------------

    def run(
        self,
        *,
        num_workers: int = 4,
        idle_sleep_ms: int = 50,
        evaluate_triggers: bool = True,
        block: bool = True,
        num_processes: int | None = None,
        queues: Sequence[str] | None = None,
        import_path: str | None = None,
        worker_env: dict[str, str] | None = None,
    ) -> None:
        """Start a persistent task runner.

        Processes invocations from the broker, executes registered tasks,
        manages heartbeats and recovery.

        Args:
            num_workers: How many tasks run at once (in-process threads). Tasks that
                wait for other runs come on top: the worker lends each of them one
                extra slot, up to ``AppConfig.max_lent_slots``.
            idle_sleep_ms: How long a worker without work waits before it asks the queue
                again (ms), once for all its idle slots; only for a queue that cannot
                tell of new work.
            evaluate_triggers: Whether this runner should evaluate trigger conditions.
            block: If ``True`` (default), blocks until :meth:`stop` is
                called. If ``False``, starts the runner in a background thread.
            num_processes: Run task code in this many worker processes instead of
                threads. Each worker is its own interpreter (own GIL), so CPU-bound
                Python tasks run in parallel; the control plane stays here. The
                workers import the app through :attr:`import_path`. A slot lent to a
                waiting task is one more process.
            queues: Restrict this runner to these broker queues (overrides
                ``runner_queues`` from the configuration).
            import_path: ``"module:attribute"`` of this app for the worker
                processes; defaults to the constructor's ``import_path`` or to
                auto-discovery through ``sys.modules``. A worker process imports
                **only** this module, so it must import every module that
                registers tasks (Celery's ``include``). A worker that registers
                fewer tasks than this runner is refused at start-up, with the
                missing tasks named.
            worker_env: Extra environment variables for the worker processes.
        """
        if queues is not None:
            self._config.runner_queues = list(queues)
        # Runner warnings and errors (refused heartbeats, recovery problems)
        # are Rust log lines: start the logger from logging_level
        # (RUSTVELLO__LOGGING_LEVEL). An earlier init_logging() call wins.
        init_logging_from_config(self._config)
        runner = self._build_runner(
            num_workers=num_workers,
            idle_sleep_ms=idle_sleep_ms,
            evaluate_triggers=evaluate_triggers,
            num_processes=num_processes,
            import_path=import_path,
            worker_env=worker_env,
        )
        self._runner = runner

        if block:
            try:
                runner.run()
            finally:
                self.stop()
        else:
            self._runner_thread = threading.Thread(target=runner.run, daemon=True, name="rustvello-runner")
            self._runner_thread.start()

    def stop(self) -> None:
        """Shut down the runner gracefully."""
        if self._runner is not None:
            self._runner.shutdown()
        if self._runner_thread is not None:
            self._runner_thread.join(timeout=30)
            if self._runner_thread.is_alive():
                raise TimeoutError("runner shutdown timed out; task execution is still draining")
            self._runner_thread = None
        # Abandoned (timed-out or cancelled) bodies are not part of the runner's
        # drain; a cancelled coroutine stops at its next await.
        if not wait_runner_python_calls(_BODY_DRAIN_SECONDS):
            warnings.warn(
                "rustvello: a timed-out or cancelled synchronous task body is still "
                "running after stop(); it keeps its thread until it returns",
                RuntimeWarning,
                stacklevel=2,
            )
        if self._runner is not None:
            if self._runner.is_running():
                return
            if self._otlp_endpoint is not None:
                self._last_runner_telemetry = dict(self._runner.telemetry_stats())
            self._runner = None
        if self._otlp_endpoint is not None and not self._telemetry_stopped:
            self._engine.shutdown_telemetry()
            self._telemetry_stopped = True

    def flush_telemetry(self, timeout_ms: int = 5_000) -> dict[str, dict[str, int]]:
        """Flush enabled lifecycle exporters and return bounded delivery counters."""
        if self._otlp_endpoint is None:
            raise RuntimeError("OTLP telemetry is not enabled")
        exporters = {"submission": dict(self._engine.flush_telemetry(timeout_ms))}
        if self._runner is not None:
            exporters["runner"] = dict(self._runner.flush_telemetry(timeout_ms))
        return exporters

    def telemetry_stats(self) -> dict[str, dict[str, int]]:
        """Read queue and OTLP acknowledgement/loss counters without waiting."""
        if self._otlp_endpoint is None:
            raise RuntimeError("OTLP telemetry is not enabled")
        exporters = {"submission": dict(self._engine.telemetry_stats())}
        if self._runner is not None:
            exporters["runner"] = dict(self._runner.telemetry_stats())
        elif self._last_runner_telemetry is not None:
            exporters["runner"] = self._last_runner_telemetry.copy()
        return exporters

    def _build_runner(
        self,
        *,
        num_workers: int = 4,
        idle_sleep_ms: int = 50,
        evaluate_triggers: bool = True,
        num_processes: int | None = None,
        import_path: str | None = None,
        worker_env: dict[str, str] | None = None,
    ) -> Any:
        builder = RustTaskRunnerBuilder(self._app_id)
        builder.with_config(self._config)
        if num_processes is not None:
            if num_processes < 1:
                raise ValueError("num_processes must be at least 1")
            if self._backend_name == "celler" and not self._celler_url.startswith(("auto:", "celler://", "memory:")):
                raise ValueError(
                    "worker processes cannot open the Celler folder that this process holds. "
                    f"Use threads (num_workers), or celler_url='auto:{self._celler_url.removeprefix('file:')}', "
                    "or start a keeper with "
                    f"'rustvello celler serve --folder {self._celler_url.removeprefix('file:')}' "
                    "and use its address, celler_url='celler://host:port'"
                )
            num_workers = num_processes
            builder.with_process_pool(
                self._worker_command(import_path),
                list(self._worker_env(worker_env).items()),
            )

        if self._backend_objects is not None:
            builder.with_backends(
                self._backend_objects["broker"],
                self._backend_objects["orchestrator"],
                self._backend_objects["state_backend"],
                self._backend_objects.get("trigger") if evaluate_triggers else None,
                self._backend_objects.get("client_data_store"),
            )
        else:
            builder.memory()

        builder.with_num_workers(num_workers)
        builder.with_idle_sleep(idle_sleep_ms)
        if self._otlp_endpoint is not None and self._otlp_bearer_token is not None:
            builder.enable_otlp(self._otlp_endpoint, self._otlp_bearer_token)

        for key, handle in self._tasks.items():
            extra = self._task_configs.get(key, {})
            builder.register_task(
                handle._module,
                handle._name,
                handle._make_rust_wrapper(),
                concurrency_control=extra.get("concurrency", "unlimited"),
                key_arguments=extra.get("key_arguments", []),
                running_concurrency=extra.get("running_concurrency"),
                max_retries=extra.get("max_retries", 0),
                retry_for_errors=extra.get("retry_for_errors", []),
                is_workflow_task=extra.get("is_workflow_task", False),
                queue=extra.get("queue", "default"),
                priority=extra.get("priority", 0.0),
                retry_delay=extra.get("retry_delay", 0.0),
                retry_max_delay=extra.get("retry_max_delay", 300.0),
                retry_backoff=extra.get("retry_backoff", 2.0),
                retry_jitter=extra.get("retry_jitter", "equal"),
                timeout=extra.get("timeout"),
                retry_on_timeout=extra.get("retry_on_timeout", True),
                timeout_grace=extra.get("timeout_grace", 10.0),
                max_recoveries=extra.get("max_recoveries"),
                on_concurrency_limit=extra.get("on_concurrency_limit", "skip"),
                rate_limit=extra.get("rate_limit"),
                rate_limit_by=extra.get("rate_limit_by", "task"),
                rate_limit_burst=extra.get("rate_limit_burst"),
            )

        for handle in self._foreign_tasks.values():
            builder.register_foreign_task(
                handle._language,
                handle._module,
                handle._name,
                queue=handle._queue,
                priority=handle._priority,
            )

        return builder.build()

    @property
    def config(self) -> AppConfig:
        """The effective :class:`AppConfig`; queue and runner settings are settable on it."""
        return self._config

    # --- Worker processes ------------------------------------------------

    @property
    def import_path(self) -> str:
        """``module:attribute`` under which worker processes import this app."""
        if self._import_path is None:
            self._import_path = self._discover_import_path()
        return self._import_path

    def _discover_import_path(self) -> str:
        """Find the module attribute bound to this app; explicit ``import_path`` avoids the scan."""
        candidates: list[str] = []
        for module_name, module in list(sys.modules.items()):
            namespace = getattr(module, "__dict__", None)
            if not isinstance(namespace, dict):
                continue
            for attribute, value in list(namespace.items()):
                if value is self and not attribute.startswith("_"):
                    if module_name == "__main__":
                        spec = getattr(module, "__spec__", None)
                        module_name = getattr(spec, "name", None) or module_name
                    candidates.append(f"{module_name}:{attribute}")
        importable = [c for c in candidates if not c.startswith("__main__:")]
        if importable:
            return sorted(importable, key=len)[0]
        raise RuntimeError(
            "cannot determine how worker processes should import this App; pass "
            "App(..., import_path='package.module:app') or run(..., import_path=...)"
        )

    def _worker_command(self, import_path: str | None) -> list[str]:
        return [sys.executable, "-m", "rustvello.worker", "--child", "--app", import_path or self.import_path]

    def _worker_env(self, extra: dict[str, str] | None) -> dict[str, str]:
        env = {
            # the children must resolve the same modules as this interpreter
            "PYTHONPATH": os.pathsep.join(p for p in sys.path if p),
            "RUSTVELLO_WORKER_CHILD": "1",
        }
        if extra:
            env.update(extra)
        return env

    # --- Operations ------------------------------------------------------

    def require_crash_consistent_publication(self) -> None:
        """Raise ``ConfigurationError`` unless the backend saves a submission, and the end of a run, as a whole.

        Call it at start-up when a task must not get lost if a process is killed in
        the middle. SQLite, PostgreSQL, MongoDB as a replica set and Redis pass; a
        standalone MongoDB server, RabbitMQ and memory do not. Redis is not tested with
        killed processes: see the guarantee matrix in the documentation.
        """
        self._engine.require_crash_consistent_publication()

    def purge(self) -> None:
        """Delete every queued invocation, control record, stored state and trigger."""
        assert self._backend_objects is not None
        # Triggers first: what they have pending would become new runs in a store already purged.
        for name in ("trigger", "broker", "orchestrator", "state_backend", "client_data_store"):
            component = self._backend_objects.get(name)
            if component is not None and hasattr(component, "purge"):
                component.purge()

    def _failure_message(self, invocation_id: InvocationId) -> str:
        """Stored error of a failed invocation as ``ErrorType: message`` (falls back to the raw record)."""
        assert self._backend_objects is not None
        state_backend = self._backend_objects["state_backend"]
        try:
            raw = state_backend.get_error_json(str(invocation_id))
        except Exception:  # noqa: BLE001 - the error record is informative only
            raw = None
        if raw:
            try:
                error = json.loads(raw)
                if isinstance(error, dict):
                    kind = error.get("error_type") or error.get("type") or error.get("kind")
                    message = error.get("message") or error.get("error") or ""
                    if kind:
                        if not message:
                            return str(kind)
                        # a message that already starts with its type is not prefixed twice
                        return message if message.startswith(f"{kind}:") else f"{kind}: {message}"
            except ValueError:
                pass
            return str(raw)
        try:
            return str(state_backend.get_error(str(invocation_id)))
        except Exception:  # noqa: BLE001
            return str(self._engine.get_result(invocation_id))

    def cancel(self, invocation: "Invocation | InvocationId") -> bool:
        """Cancel an invocation that has not finished; see :meth:`Invocation.cancel`."""
        invocation_id = invocation.id if isinstance(invocation, Invocation) else invocation
        return bool(self._engine.cancel(invocation_id))

    def send_signal(self, workflow: "Invocation | InvocationId | str", name: str, value: Any = None) -> bool:
        """Send ``value`` to a workflow, which receives it with ``workflow_root().wait_signal(name)``.

        Works from any process that uses the same backend. ``value`` must be
        JSON serializable. A signal sent before the workflow waits is kept.

        Returns ``True`` when the signal was stored, ``False`` when one with
        this name was sent before (the first one counts) or the workflow has
        ended. Raises when the id is unknown or is not a workflow.
        """
        if isinstance(workflow, Invocation):
            workflow = workflow.id
        elif isinstance(workflow, str):
            workflow = InvocationId.from_string(workflow)
        return self._engine.send_signal(workflow, name, json.dumps(value))

    def queue_depth(self, queue: str = "default") -> int:
        """Number of queued Python invocations waiting in one logical queue."""
        assert self._backend_objects is not None
        return int(self._backend_objects["broker"].count_invocations_in_queues([queue]))

    def queue_depths(self) -> dict[str, int]:
        """Queued invocations per declared broker queue."""
        return {queue: self.queue_depth(queue) for queue in self._config.broker_queues}

    def rate_limits(
        self, task: "TaskHandle | ForeignTaskHandle | str | None" = None, *, limit: int = 50, offset: int = 0
    ) -> list[dict[str, Any]]:
        """The rate limits in use, counted over all workers: one per task, or per key of a task.

        Those with the most waiting runs come first, ``limit`` of them (at most 100)
        from ``offset`` on. ``task`` (a handle or ``module.name``) asks for one task only.
        The values are those of the monitor's ``/api/rate-limits``:

        - ``task_id``, ``partition_key`` and ``label``: the task, its key, and the key
          for people (both empty for a limit on the whole task);
        - ``limit`` (``"10/m"``), ``quota`` (10), ``window`` (60 seconds) and ``burst``;
        - ``used``: starts in this window; ``remaining``: starts allowed right now;
        - ``waiting``: runs in line; ``next_start`` and ``last_start``: when the first and
          the last of them can start (``None`` without a line);
        - ``reset``: when the whole burst is free again.

        Times are ISO 8601 texts in UTC. A limit shows up with its first run and goes
        away an hour or more after its last one. Backends without rate limits have none.
        """
        task_id = None
        if isinstance(task, str):
            task_id = _split_task_name(task)
        elif task is not None:
            task_id = (task._language, task._module, task._name)
        views: list[dict[str, Any]] = json.loads(self._engine.rate_limits(task_id, limit, offset))
        for view in views:
            del view["starts"]  # only filled for a single key, so always empty here
        return views

    def get_task(self, key: str) -> "TaskHandle":
        """Look up a task by ``module.name`` or ``python::module.name``.

        Only tasks registered in this process are found: import the module that
        defines the task first. A process that only triggers tasks can use
        :meth:`send_task` instead, which needs no import.
        """
        full = key if "::" in key else f"python::{key}"
        try:
            return self._tasks[full]
        except KeyError:
            raise KeyError(
                f"unknown task {key!r}; registered: {sorted(self._tasks)}. Import the module that defines it "
                f"before get_task(), or submit by name with app.send_task({key!r}, kwargs)"
            ) from None

    def send_task(
        self,
        name: str,
        kwargs: dict[str, Any] | None = None,
        *,
        queue: str | None = None,
        priority: float | None = None,
        language: TaskLanguage | str = TaskLanguage.Python,
    ) -> Invocation:
        """Submit a task by name without importing its code (Celery's ``send_task``).

        ``name`` is ``module.name`` or ``language::module.name``. When the task is
        registered in this process its handle and routing are used. Otherwise a
        proxy is registered under that name with the given ``queue`` and
        ``priority`` (defaults: ``"default"`` and ``0.0``), the invocation is
        queued, and a worker that imported the module runs it. Nothing checks
        that the name or the arguments exist: a typo stays ``Pending`` until a
        worker fails it. A worker that dequeues a task it has not imported fails
        it with a stored ``TaskNotRegistered`` error, so a process that runs
        workers must import the real task module.

        Routing comes from the caller because the shared backend stores no
        task configuration; pass the same ``queue`` the worker consumes.
        Not available in synchronous dev mode (there is no code to run).
        """
        language_value, module, task_name = _split_task_name(name, language)
        full = f"{language_value}::{module}.{task_name}"
        handle = self._tasks.get(full) if language_value == "python" else None
        if handle is not None:
            if queue is not None or priority is not None:
                warnings.warn(
                    f"send_task({name!r}): task is registered here; its own routing is used",
                    stacklevel=2,
                )
            return handle.submit(**(kwargs or {}))
        serialized = {key: json.dumps(value) for key, value in (kwargs or {}).items()}
        if (mock := self._mocks.get(full)) is not None:
            return mock.run(serialized)
        if self._dev_mode_force_sync:
            raise ValueError(
                f"send_task({name!r}) cannot run a task by name in synchronous dev mode; replace it with app.mock()"
            )
        if not self._engine.has_task(language_value, module, task_name):
            config = TaskConfig(queue=queue or "default", priority=priority if priority is not None else 0.0)
            self._engine.register_task_proxy(language_value, module, task_name, config)
        traceparent, tracestate = _current_trace_carrier()
        inv_id = self._engine.submit_task(language_value, module, task_name, serialized, traceparent, tracestate, None)
        return Invocation(self, inv_id)

    def current_invocation(self) -> CurrentInvocation | None:
        """Identity, retry count, arguments and retry carry of the running task attempt.

        Also in threads that got the attempt's context variables, such as those of
        ``asyncio.to_thread``. ``None`` outside a task attempt.
        """
        invocation_id = get_current_invocation_id()
        if invocation_id is None:
            return None
        num_retries = get_current_num_retries() or 0
        task_key = ""
        arguments: dict[str, Any] = {}
        carry: Any = None
        assert self._backend_objects is not None
        state_backend = self._backend_objects["state_backend"]
        # The carry is not best effort: a task that relies on it must not
        # silently start over, so a read error propagates.
        carry_json = state_backend.get_retry_carry(invocation_id)
        if carry_json is not None:
            carry = json.loads(carry_json)
        try:
            invocation = json.loads(state_backend.get_invocation(invocation_id))
            task = invocation["task_id"]
            task_key = f"{task.get('language', 'python')}::{task['module']}.{task['name']}"
            call_id = invocation["call_id"]
            call_key = f"{task_key}:{call_id['args_id']}"
            call = json.loads(state_backend.get_call(call_key))
            arguments = {k: json.loads(v) for k, v in call.get("serialized_arguments", {}).items()}
        except Exception:  # noqa: BLE001 - metadata is best effort; the id and retries are authoritative
            pass
        return CurrentInvocation(invocation_id, task_key, num_retries, arguments, carry)

    def wait_results(
        self, invocations: Sequence["Invocation"], timeout: float = 60.0, poll_interval: float = 1.0
    ) -> list[Any]:
        """Block until every invocation is terminal; results in the same order.

        Raises RuntimeError on the first failed invocation and TimeoutError when the
        deadline passes. Each look reads the status of all open invocations together,
        with one statement per 500 of them. The store says when one has ended;
        *poll_interval* is the longest time between two looks, in seconds, for when
        no word comes.
        """

        def late(statuses: list[InvocationStatus]) -> str:
            return f"{len(statuses)} invocation(s) still pending after {timeout}s"

        return _wait(self, _look_until_ended(self, invocations, timeout, poll_interval, late))

    def when_all(self, runs: Iterable[Invocation], *, on_failure: str = "fail") -> WhenAll:
        """Several submitted runs whose results go to one task: ``app.when_all(runs).then(add_up)``.

        The task gets the list of results in the order of ``runs``, once all have
        succeeded. No worker waits. With ``on_failure="call"`` it is called once all
        have ended, and gets a description of the error in the place of a missing
        result; see :mod:`rustvello.then`.
        """
        from rustvello.then import WhenAll

        return WhenAll(self, runs, on_failure)

    def mock(
        self,
        task: "TaskHandle | ForeignTaskHandle | str",
        function: Callable[..., Any] | None = None,
        *,
        returns: Any = _NOT_GIVEN,
        raises: BaseException | type[BaseException] | None = None,
    ) -> TaskMock:
        """Replace a task, of any language, in a test: ``with app.mock(price, returns=42) as calls:``.

        ``calls`` lists the arguments of each call, by name and with the defaults:
        ``[{"sku": "sku-1"}]``. Give one of:

        - ``returns=42``: every run succeeds with this result;
        - ``raises=ValueError("no price")``: every run fails, so ``result()`` raises
          ``RuntimeError``, as when a worker ran it;
        - a function, called with the arguments in place of the task.

        Wrong arguments still raise ``TypeError``. ``task`` can be a name, as for
        :meth:`send_task`. Needs synchronous dev mode
        (``RUSTVELLO__DEV_MODE_FORCE_SYNC=true``), so a mock cannot reach production.
        """
        return TaskMock(self, task, function, returns, raises)

    @property
    def dev_mode_force_sync(self) -> bool:
        """Whether task calls run inline in the caller; settable at runtime (tests)."""
        return self._dev_mode_force_sync

    @dev_mode_force_sync.setter
    def dev_mode_force_sync(self, enabled: bool) -> None:
        self._dev_mode_force_sync = bool(enabled)
        self._config.dev_mode_force_sync = bool(enabled)
        self._engine.set_dev_mode_force_sync(bool(enabled))

    def start_monitor(
        self,
        host: str = "127.0.0.1",
        port: int = 8000,
        log_level: str = "info",
        *,
        read_only: bool = False,
        check_backends: bool = True,
        block: bool = False,
    ) -> MonitorServer:
        """Serve the monitoring dashboard for this app's backends.

        Returns a :class:`MonitorServer` (``address``, ``url``, ``is_running()``,
        ``stop()``). The dashboard's CSS, JavaScript and logo are embedded in the
        extension, so no source checkout is needed.

        Args:
            read_only: Refuse purge and rerun and hide their buttons, so
                the monitor can be exposed to more people. Also enabled by
                ``RUSTVELLO_MONITORING_READ_ONLY=1``.
            check_backends: Probe every backend before serving and raise
                ``RuntimeError`` naming the backend and its error when one
                refuses the credentials, instead of serving an empty dashboard.
            block: Serve until SIGTERM or SIGINT (Ctrl-C), then stop and return.
                Use it as the body of a monitor process; the handlers installed
                are restored on return.
        """
        from rustvello.rustvello import start_monitor

        assert self._backend_objects is not None
        init_logging_from_config(self._config)
        server = start_monitor(
            self._app_id,
            self._backend_objects["broker"],
            self._backend_objects["orchestrator"],
            self._backend_objects["state_backend"],
            self._backend_objects["client_data_store"],
            trigger=self._backend_objects.get("trigger"),
            task_ids=[(handle._module, handle._name) for handle in self._tasks.values()],
            host=host,
            port=port,
            log_level=log_level,
            config=self._config,
            read_only=read_only,
            check_backends=check_backends,
            task_configs=self._monitor_task_configs(),
        )
        if block:
            _serve_until_signal(server)
        return server

    def _monitor_task_configs(self) -> list[tuple[str, str, str, TaskConfig]]:
        """The options the monitor shows, one entry per task declared in this process.

        Tasks known only from ``send_task`` are left out: their options here are
        defaults, not what the worker uses.
        """
        handles: list[TaskHandle | ForeignTaskHandle] = [*self._tasks.values(), *self._foreign_tasks.values()]
        found = []
        for handle in handles:
            config = self._engine.task_config(handle._language, handle._module, handle._name)
            if config is not None:
                found.append((handle._language, handle._module, handle._name, config))
        return found

    def health(self) -> dict[str, Any]:
        """Probe every backend once; the same report as the monitor's ``/health``.

        Keys: ``status`` (``"ok"`` when every backend answered, else ``"error"``),
        ``components`` (per backend: ``status``, ``implementation``, ``error``),
        ``runners.active``, ``queues`` (depth per declared queue), ``retention``
        (``purge_hours`` and ``purge``: ``"after 168 h"``, or ``"off"`` when finished
        invocations are kept forever) and ``problems``
        (component errors, then warnings such as "no active runners"). Used by
        ``python -m rustvello.doctor`` as a readiness check.
        """
        from rustvello.rustvello import backend_health

        assert self._backend_objects is not None
        report = backend_health(
            self._app_id,
            self._backend_objects["broker"],
            self._backend_objects["orchestrator"],
            self._backend_objects["state_backend"],
            self._backend_objects["client_data_store"],
            trigger=self._backend_objects.get("trigger"),
            config=self._config,
        )
        data: dict[str, Any] = json.loads(report)
        return data

    # --- Triggers --------------------------------------------------------

    def trigger(self, task_handle: "TaskHandle | ForeignTaskHandle") -> "_TriggerBuilder":
        """Create a trigger that fires the given task.

        Returns a :class:`_TriggerBuilder` for fluent configuration::

            app.trigger(cleanup).on_cron("0 */5 * * * *").register()
        """
        return _TriggerBuilder(self, task_handle)

    # --- Introspection ---------------------------------------------------

    @property
    def tasks(self) -> dict[str, "TaskHandle"]:
        """Registered tasks as ``{language::module.name: TaskHandle}``."""
        return dict(self._tasks)

    @property
    def backend(self) -> str:
        """The backend name (``"memory"``, ``"sqlite"``, etc.)."""
        return self._backend_name


def _serve_until_signal(server: MonitorServer) -> None:
    """Block until SIGTERM or SIGINT, then stop ``server``; previous handlers are restored."""
    import signal

    stop = threading.Event()
    previous = {}
    for signum in (signal.SIGTERM, signal.SIGINT):
        try:
            previous[signum] = signal.signal(signum, lambda *_: stop.set())
        except ValueError:  # not the main thread: only Ctrl-C style KeyboardInterrupt stops us
            pass
    try:
        while server.is_running() and not stop.wait(0.5):
            pass
    except KeyboardInterrupt:
        pass
    finally:
        server.stop()
        for signum, handler in previous.items():
            signal.signal(signum, handler)


# ── Helper types ────────────────────────────────────────────────────────


class _TriggerDef:
    """Internal representation of a registered trigger."""

    __slots__ = ("task_key", "kind", "schedule", "kwargs", "condition_id")

    def __init__(self, task_key: str, kind: str, schedule: str, kwargs: dict[str, Any] | None = None) -> None:
        self.task_key = task_key
        self.kind = kind
        self.schedule = schedule
        self.kwargs = dict(kwargs or {})  # task arguments; any name, including "kind"
        self.condition_id: str | None = None


class _TriggerBuilder:
    """Fluent builder for triggers.

    Usage::

        app.trigger(my_task).on_cron("0 */5 * * * *").with_args(x=1).register()

    ``register()`` stores the cron condition and the trigger definition in the
    app's trigger store, so every runner sharing the backend fires it (once per
    slot, whichever runner evaluates it). Registering the same trigger again is
    a no-op: condition and trigger ids are derived from their content.
    """

    def __init__(self, app: App, task_handle: TaskHandle | ForeignTaskHandle) -> None:
        self._app = app
        self._task_handle = task_handle
        self._kind: str | None = None
        self._schedule: str = ""
        self._cron: str = ""
        self._min_interval_seconds = 0
        self._kwargs: dict[str, Any] = {}
        self._skip_if_running = False

    def on_cron(
        self,
        expression: str,
        *,
        min_interval_seconds: int | None = None,
        skip_if_running: bool = False,
    ) -> "_TriggerBuilder":
        """Fire the task on a cron schedule.

        Args:
            expression: A cron expression: 5 fields (``min hour day month weekday``)
                or 6 fields with seconds first (``sec min hour day month weekday``).
            min_interval_seconds: Minimum time between two firings. Defaults to 50
                for a 5-field expression (as the Rust ``TriggerBuilder::on_cron``),
                so a minute slot fires once, and to 0 for a 6-field expression.
            skip_if_running: Skip a firing (publish nothing; the trigger run is
                recorded as skipped) while the last run is not over: it runs, or
                still waits in its queue. A task with a concurrency limit may have
                as many open runs as the limit allows.
        """
        if min_interval_seconds is None:
            min_interval_seconds = 50 if len(expression.split()) == 5 else 0
        if min_interval_seconds < 0:
            raise ValueError("min_interval_seconds must be >= 0")
        self._kind = "cron"
        self._schedule = expression
        self._cron = expression
        self._min_interval_seconds = min_interval_seconds
        self._skip_if_running = skip_if_running
        return self

    def on_interval(self, seconds: float, *, skip_if_running: bool = False) -> "_TriggerBuilder":
        """Fire the task at a fixed interval.

        The interval is enforced on whole seconds, and triggers are evaluated every
        few seconds by the runner, so a firing can come up to one evaluation period
        late; use ``on_cron`` for wall-clock schedules.

        Args:
            seconds: Interval in seconds between trigger firings (at least 1).
            skip_if_running: Skip a firing while the task is still running (see
                :meth:`on_cron`).
        """
        if seconds < 1:
            raise ValueError("on_interval needs at least 1 second")
        self._kind = "interval"
        self._schedule = str(seconds)
        self._cron = "* * * * * *"
        self._min_interval_seconds = math.ceil(seconds)
        self._skip_if_running = skip_if_running
        return self

    def with_args(self, **kwargs: Any) -> "_TriggerBuilder":
        """Set task arguments for each trigger firing (JSON-serializable values)."""
        self._kwargs = kwargs
        return self

    def register(self) -> _TriggerDef:
        """Store the trigger in the app's trigger store.

        Returns the :class:`_TriggerDef` for introspection.

        Raises:
            ValueError: no schedule was set, the cron expression is invalid, or the
                task is a foreign task (register those from their own runtime).
            RuntimeError: the app's backend has no trigger store.
        """
        if self._kind is None:
            raise ValueError("Must specify a trigger type (on_cron / on_interval) before calling register()")
        handle = self._task_handle
        if handle._language != "python":
            raise ValueError(
                f"cannot register a trigger for {handle._language} task {handle._module}.{handle._name} "
                "from Python; register it in the runtime that implements the task"
            )
        assert self._app._backend_objects is not None
        store = self._app._backend_objects.get("trigger")
        if store is None:
            raise RuntimeError(f"backend {self._app.backend!r} has no trigger store")
        arguments = json.dumps(self._kwargs) if self._kwargs else None
        condition_id = store.register_cron_condition(self._cron, self._min_interval_seconds)
        store.register_trigger_typed(
            handle._module,
            handle._name,
            [condition_id],
            "All",
            arguments,
            skip_if_running=self._skip_if_running,
        )
        key = f"{handle._language}::{handle._module}.{handle._name}"
        tdef = _TriggerDef(key, self._kind, self._schedule, self._kwargs)
        tdef.condition_id = condition_id
        self._app._triggers.append(tdef)
        return tdef
