"""``rustvello.Retry`` (delay, budget, carry), exact ``retry_for`` matching and ``max_recoveries``."""

import json
import time

import pytest

from rustvello import App, Retry, TaskConfig, get_current_num_retries
from rustvello.retry import task_error_report


def _drain(app: App, invocation, timeout: float = 10.0) -> None:
    """Run the invocation (and its retries) until it is final."""
    runner = app._build_runner(num_workers=1, idle_sleep_ms=1)
    deadline = time.monotonic() + timeout
    while not invocation.status.is_terminal():
        assert time.monotonic() < deadline, f"still {invocation.status}"
        if not runner.run_one():
            time.sleep(0.02)


class RateLimited(Exception):
    pass


class MyValueErrorish(Exception):
    """Unrelated to ValueError although its name contains it."""


class ParseError(ValueError):
    pass


class Outer:
    class Inner(Exception):
        pass


class TestRetryException:
    def test_fields_and_validation(self) -> None:
        cause = RateLimited("slow down")
        retry = Retry(delay=0.5, max_retries=4, carry={"page": 2}, exc=cause)
        assert (retry.delay, retry.max_retries, retry.carry, retry.exc) == (0.5, 4, {"page": 2}, cause)
        with pytest.raises(ValueError):
            Retry(delay=-1)
        with pytest.raises(ValueError):
            Retry(max_retries=-1)
        with pytest.raises(TypeError):
            Retry(carry=object())  # not JSON: fails where it is raised

    def test_report_of_a_retry(self) -> None:
        report = json.loads(task_error_report(Retry(delay=0.2, carry=[1, 2], exc=RateLimited("busy"))))
        assert report["retry"]["delay"] == 0.2
        assert report["retry"]["max_retries"] is None
        assert json.loads(report["retry"]["carry"]) == [1, 2]
        assert report["retry"]["failure"]["error_type"] == "RateLimited"
        assert report["retry"]["failure"]["message"] == "busy"

    def test_report_lists_the_class_and_its_parents(self) -> None:
        report = json.loads(task_error_report(ParseError("bad")))
        assert report["retry"] is None
        assert report["error_type"] == "ParseError"
        assert report["error_types"][:2] == ["ParseError", "ValueError"]
        assert "object" not in report["error_types"]


def test_retry_delay_overrides_the_backoff(tmp_path) -> None:
    app = App(app_id="retry_delay", backend="sqlite", db_path=str(tmp_path / "retry_delay.db"))
    attempts: list[float] = []

    @app.task(max_retries=1)  # retry_delay 0: without the Retry delay it would retry at once
    def flaky(delay: float) -> str:
        attempts.append(time.monotonic())
        if get_current_num_retries() == 0:
            raise Retry(delay=delay)
        return "ok"

    # An hour, so that a slow machine cannot make this retry due.
    waits = flaky(3600)
    runner = app._build_runner(num_workers=1, idle_sleep_ms=1)
    assert runner.run_one()
    assert str(waits.status) == "RETRY"
    assert not runner.run_one(), "the retry must wait for its delay"

    attempts.clear()
    invocation = flaky(0.2)
    _drain(app, invocation, timeout=60)
    assert invocation.result(timeout=1) == "ok"
    assert len(attempts) == 2
    assert attempts[1] - attempts[0] >= 0.18
    assert str(waits.status) == "RETRY"


def test_retry_ignores_retry_for() -> None:
    app = App(app_id="retry_ignores_retry_for")
    calls: list[int] = []

    @app.task(max_retries=1, retry_for=(KeyError,))
    def work() -> int:
        calls.append(1)
        if len(calls) == 1:
            raise Retry()
        return len(calls)

    invocation = work()
    _drain(app, invocation)
    assert invocation.result(timeout=1) == 2


def test_retry_max_retries_overrides_the_task_budget() -> None:
    app = App(app_id="retry_budget")
    calls: list[int] = []

    @app.task  # max_retries 0
    def work() -> int:
        calls.append(1)
        if len(calls) < 3:
            raise Retry(max_retries=2)
        return len(calls)

    invocation = work()
    _drain(app, invocation)
    assert invocation.result(timeout=1) == 3


def test_exhausted_budget_fails_with_exc() -> None:
    app = App(app_id="retry_exhausted_exc")
    calls: list[int] = []

    @app.task(max_retries=1)
    def work() -> None:
        calls.append(1)
        try:
            raise RateLimited("still limited")
        except RateLimited as exc:
            raise Retry(exc=exc) from exc

    invocation = work()
    _drain(app, invocation)
    assert len(calls) == 2
    with pytest.raises(RuntimeError, match="RateLimited: still limited"):
        invocation.result(timeout=1)


def test_exhausted_budget_without_exc_fails_clearly() -> None:
    app = App(app_id="retry_exhausted")

    @app.task
    def work() -> None:
        raise Retry()

    invocation = work()
    _drain(app, invocation)
    with pytest.raises(RuntimeError, match="RetryBudgetExhausted.*retry budget exhausted"):
        invocation.result(timeout=1)


def test_carry_reaches_the_next_attempt_and_is_replaced(tmp_path) -> None:
    app = App(app_id="retry_carry", backend="sqlite", db_path=str(tmp_path / "carry.db"))
    seen: list = []

    @app.task(max_retries=5)
    def paged(account: str) -> int:
        current = app.current_invocation()
        assert current is not None
        seen.append(current.carry)
        assert current.arguments == {"account": account}, "arguments never change"
        if current.num_retries == 0:
            raise Retry(carry={"cursor": 10})
        if current.num_retries == 1:
            raise Retry(carry={"cursor": 20})
        if current.num_retries == 2:
            raise ValueError("an ordinary retry keeps the carry")
        return current.carry["cursor"]

    invocation = paged("acme")
    _drain(app, invocation)
    assert invocation.result(timeout=1) == 20
    assert seen == [None, {"cursor": 10}, {"cursor": 20}, {"cursor": 20}]


def test_retry_without_carry_clears_it() -> None:
    app = App(app_id="retry_carry_cleared")
    seen: list = []

    @app.task(max_retries=3)
    def work() -> None:
        current = app.current_invocation()
        assert current is not None
        seen.append(current.carry)
        if current.num_retries == 0:
            raise Retry(carry="first")
        if current.num_retries == 1:
            raise Retry()

    _drain(app, work())
    assert seen == [None, "first", None]


class TestExactRetryFor:
    def test_lookalike_class_name_does_not_retry(self) -> None:
        app = App(app_id="exact_lookalike")
        calls: list[int] = []

        @app.task(max_retries=2, retry_for=(ValueError,))
        def work() -> None:
            calls.append(1)
            raise MyValueErrorish("not a ValueError")

        invocation = work()
        _drain(app, invocation)
        assert len(calls) == 1
        assert str(invocation.status) == "FAILED"

    def test_subclass_retries(self) -> None:
        app = App(app_id="exact_subclass")
        calls: list[int] = []

        @app.task(max_retries=2, retry_for=(ValueError,))
        def work() -> int:
            calls.append(1)
            if len(calls) == 1:
                raise ParseError("a ValueError subclass")
            return len(calls)

        invocation = work()
        _drain(app, invocation)
        assert invocation.result(timeout=1) == 2

    def test_retry_for_stores_qualified_names(self) -> None:
        app = App(app_id="exact_qualname", dev_mode_force_sync=True)

        @app.task(max_retries=1, retry_for=(Outer.Inner, ValueError))
        def work() -> None: ...

        key = f"python::{work._module}.{work._name}"
        assert app._task_configs[key]["retry_for_errors"] == ["Outer.Inner", "ValueError"]


def test_max_recoveries_round_trips() -> None:
    assert TaskConfig().max_recoveries is None
    assert TaskConfig(max_recoveries=0).max_recoveries == 0
    app = App(app_id="max_recoveries_cfg")

    @app.task(max_recoveries=0)
    def once() -> None: ...

    assert app._task_configs[f"python::{once._module}.{once._name}"]["max_recoveries"] == 0
    app._build_runner()  # the runner builder accepts it
