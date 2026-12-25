"""``then`` and ``when_all`` from the Python App: stored steps, no worker waiting."""

import asyncio
from collections.abc import Callable
from typing import Any

import pytest

from rustvello import App, Invocation, InvocationCancelledError, TaskLanguage, is_run_error


@pytest.fixture
def app(tmp_path) -> App:
    return App(app_id="then", backend="sqlite", db_path=str(tmp_path / "then.db"))


def drain(app: App, limit: int = 50) -> int:
    """Run queued runs, then the steps they release, until the queue is empty."""
    runner = app._build_runner(num_workers=1, idle_sleep_ms=1)
    ran = 0
    while runner.run_one():
        ran += 1
        assert ran < limit, "queue never drained"
    return ran


Price = Callable[[int], Invocation]


@pytest.fixture
def price(app: App) -> Price:
    @app.task
    def fetch_price(item: int) -> int:
        if item < 0:
            raise ValueError(f"no price for item {item}")
        return item * 10

    return fetch_price


def test_then_gives_the_result_to_the_first_free_parameter(app: App, price: Price) -> None:
    @app.task
    def add_tax(price: float, rate: float = 0.5) -> float:
        return price * (1 + rate)

    @app.task
    def send_receipt(email: str, amount: float) -> str:
        return f"{email}: {amount}"

    receipt = price(2).then(add_tax).then(send_receipt, email="a@example.org")
    assert str(receipt.status) == "PENDING", "the step has not started"
    with pytest.raises(TimeoutError):
        receipt.result(timeout=0.05)
    assert drain(app) == 3
    assert receipt.result(timeout=5) == "a@example.org: 30.0"
    assert str(receipt.status) == "SUCCESS"


def test_several_steps_in_one_call(app: App, price: Price) -> None:
    @app.task
    def double(amount: int) -> int:
        return amount * 2

    @app.task
    def subtract(discount: int, amount: int) -> int:
        return amount - discount

    end = price(1).then(double, (subtract, {"discount": 5}), double)
    assert drain(app) == 4
    assert end.result(timeout=5) == 30


def test_when_all_gives_the_results_in_the_order_of_the_runs(app: App, price: Price) -> None:
    @app.task
    def label(prices: list[int], currency: str) -> str:
        return f"{prices} {currency}"

    step = app.when_all(price(n) for n in (3, 1, 2)).then(label, currency="EUR")
    assert drain(app) == 4
    assert step.result(timeout=5) == "[30, 10, 20] EUR"


def test_into_names_another_parameter(app: App, price: Price) -> None:
    @app.task
    def subtract(amount: int, discount: int = 1) -> int:
        return amount - discount

    @app.task
    def anything(**values: int) -> dict[str, int]:
        return values

    run = price(1)
    less = run.then(subtract, into="discount", amount=100)
    named = run.then(anything, into="amount", tax=2)
    drain(app)
    assert less.result(timeout=5) == 90
    assert named.result(timeout=5) == {"amount": 10, "tax": 2}


def test_steps_work_like_runs_in_when_all_and_wait_results(app: App, price: Price) -> None:
    @app.task
    def double(amount: int) -> int:
        return amount * 2

    @app.task
    def total(amounts: list[int]) -> int:
        return sum(amounts)

    run = price(1)
    doubled = run.then(double)
    both = app.when_all([run, doubled, doubled.then(double)]).then(total)
    with pytest.raises(TimeoutError, match="2 invocation"):
        app.wait_results([both, doubled], timeout=0.05)
    drain(app)
    assert app.wait_results([both, doubled, run], timeout=5) == [70, 20, 10]
    assert asyncio.run(both.result_async(timeout=5)) == 70


def test_an_ended_run_can_still_be_continued(app: App, price: Price) -> None:
    @app.task
    def double(amount: int) -> int:
        return amount * 2

    run = price(1)
    assert drain(app) == 1
    step = run.then(double)
    assert drain(app) == 1
    assert step.result(timeout=5) == 20


def test_a_failure_stops_what_comes_after_it_and_result_raises_the_first_error(app: App, price: Price) -> None:
    called: list[str] = []

    @app.task
    def step(amount: int) -> int:
        called.append("step")
        return amount

    @app.task
    def total(amounts: list[int]) -> int:
        called.append("total")
        return sum(amounts)

    after = price(-1).then(step, step)
    end = app.when_all([after, price(1)]).then(total)
    assert drain(app) == 2, "only the two submitted runs"
    for run in (after, end):
        with pytest.raises(RuntimeError, match="fetch_price .* failed with ValueError: no price for item -1"):
            run.result(timeout=5)
        assert str(run.status) == "FAILED"
    assert called == []


def test_call_on_failure_describes_the_error(app: App, price: Price) -> None:
    @app.task
    def double(amount: int) -> int:
        return amount * 2

    @app.task
    def summarize(results: list[Any]) -> dict[str, Any]:
        return {
            "total": sum(r for r in results if not is_run_error(r)),
            "errors": [r["rustvello_error"]["error_type"] for r in results if is_run_error(r)],
        }

    broken = price(-1)
    step = app.when_all([price(1), broken, broken.then(double)], on_failure="call").then(summarize)
    drain(app)
    assert step.result(timeout=5) == {"total": 10, "errors": ["ValueError", "EarlierRunFailed"]}


def test_a_step_is_cancelled_before_it_starts(app: App, price: Price) -> None:
    @app.task
    def double(amount: int) -> int:
        return amount * 2

    run = price(1)
    step = run.then(double)
    after = step.then(double)
    assert step.cancel()
    assert not step.cancel(), "already cancelled"
    assert not app.cancel(after), "it failed with the step before it"
    with pytest.raises(InvocationCancelledError):
        step.result(timeout=5)
    with pytest.raises(RuntimeError, match="double .* was cancelled"):
        after.result(timeout=5)
    assert drain(app) == 1, "the run before the step goes on"
    assert run.result(timeout=5) == 10


def test_a_step_is_known_by_its_id_in_another_process(app: App, price: Price, tmp_path) -> None:
    @app.task
    def double(amount: int) -> int:
        return amount * 2

    step = price(1).then(double)
    other = App(app_id="then", backend="sqlite", db_path=str(tmp_path / "then.db"))
    seen = Invocation(other, step.id)
    assert str(seen.status) == "PENDING"
    drain(app)
    assert seen.result(timeout=5) == 20


def test_mistakes_are_errors_at_once(app: App, price: Price) -> None:
    @app.task
    def add_tax(amount: float, rate: float) -> float:
        return amount * (1 + rate)

    @app.task
    def nothing() -> None: ...

    run = price(1)
    for mistake, message in (
        (lambda: run.then(), "at least one task"),
        (lambda: run.then(add_tax), "missing a required argument: 'rate'"),
        (lambda: run.then(add_tax, rate=1, amount=2), "no free parameter"),
        (lambda: run.then(add_tax, into="rate", rate=1), "receives the result"),
        (lambda: run.then(add_tax, rate=1, wrong=2), "unexpected keyword argument 'wrong'"),
        (lambda: run.then(nothing), "no free parameter"),
        (lambda: run.then(nothing, into="x"), "unexpected keyword argument 'x'"),
        (lambda: run.then((add_tax, {"rate": 1}), price, rate=1), "with several steps"),
        (lambda: run.then(lambda amount: amount), "needs a task, not function"),
        (lambda: app.when_all([1]).then(price), "expected a submitted run"),  # type: ignore[list-item]
    ):
        with pytest.raises(TypeError, match=message):
            mistake()
    with pytest.raises(ValueError, match="at least one run"):
        app.when_all([])
    with pytest.raises(ValueError, match="on_failure must be"):
        app.when_all([run], on_failure="sometimes")
    assert drain(app) == 1, "no step was stored"


def test_a_task_of_another_language_can_be_a_step(app: App, price: Price) -> None:
    @app.foreign_task(TaskLanguage.Rust, module="shop", name="add_tax")
    def add_tax(amount: float, rate: float) -> float: ...

    step = price(1).then(add_tax, rate=0.2)
    assert drain(app) == 1, "no Rust worker here"
    assert str(step.status) == "REGISTERED", "submitted for a Rust worker"


# --- Synchronous dev mode ---------------------------------------------------------


def test_dev_mode_runs_the_steps_inline() -> None:
    app = App(app_id="then_sync", dev_mode_force_sync=True)

    @app.task
    def fetch_price(item: int) -> int:
        return item

    @app.task
    def total(prices: list[int]) -> int:
        return sum(prices)

    @app.task
    def multiply(amount: int, by: int = 2) -> int:
        return amount * by

    assert app.when_all([fetch_price(1), fetch_price(2)]).then(total).result() == 3
    assert fetch_price(4).then(multiply, (multiply, {"by": 3})).then(multiply).result() == 48


def test_dev_mode_refuses_a_task_of_another_language_at_once() -> None:
    app = App(app_id="foreign_sync", dev_mode_force_sync=True)

    @app.foreign_task(TaskLanguage.Rust, module="shop", name="add_tax")
    def add_tax(amount: float) -> float: ...

    @app.task
    def fetch_price() -> float:
        return 1.0

    for call in (lambda: add_tax(1.0), lambda: add_tax.submit(amount=1.0), lambda: fetch_price().then(add_tax)):
        with pytest.raises(RuntimeError, match="shop.add_tax is a rust task: there is no code here"):
            call()
