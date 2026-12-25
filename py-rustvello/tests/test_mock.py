"""``app.mock``: tests that replace a task, of any language, in synchronous dev mode."""

from typing import Any

import pytest

from rustvello import App, TaskLanguage, is_run_error


@pytest.fixture
def app() -> App:
    return App(app_id="mock", dev_mode_force_sync=True)


@pytest.fixture
def price(app: App) -> Any:
    @app.foreign_task(language=TaskLanguage.Rust, module="shop")
    def price(sku: str, currency: str = "EUR") -> int: ...

    return price


@pytest.fixture
def total(app: App) -> Any:
    @app.task
    def total(prices: list[Any]) -> Any:
        return [is_run_error(price) or price for price in prices]

    return total


def test_a_task_of_another_language_returns_the_value(app: App, price: Any) -> None:
    with app.mock(price, returns=42) as calls:
        run = price("sku-1")
        assert run.result() == 42
        assert str(run.status) == "SUCCESS"
        assert app.wait_results([price("a"), price("b", currency="USD")]) == [42, 42]
    assert calls == [
        {"sku": "sku-1", "currency": "EUR"},
        {"sku": "a", "currency": "EUR"},
        {"sku": "b", "currency": "USD"},
    ]
    with pytest.raises(RuntimeError, match=r"app\.mock\(\)"):
        price("sku-1")


def test_then_and_when_all_go_on_from_a_mocked_run(app: App, price: Any, total: Any) -> None:
    @app.task
    def double(amount: int) -> int:
        return amount * 2

    with app.mock(price, returns=4):
        assert price("a").then(double).result() == 8
        assert price("a").then(double, double).result() == 16
        assert app.when_all([price("a"), price("b")]).then(total).result() == [4, 4]
    with app.mock(price, lambda sku, currency: len(sku)), app.mock(double, returns=0) as doubled:
        assert price("abc").then(double).result() == 0
    assert doubled == [{"amount": 3}]


def test_a_failure_looks_like_one_from_a_worker(app: App, price: Any, total: Any) -> None:
    never = "EarlierRunFailed: this step never ran, because shop.price .* failed with ValueError: no price"
    with app.mock(price, raises=ValueError("no price")):
        run = price("a")
        assert str(run.status) == "FAILED"
        with pytest.raises(RuntimeError, match="^Task failed: ValueError: no price$"):
            run.result()
        with pytest.raises(RuntimeError, match="ValueError: no price"):
            app.wait_results([run])
        with pytest.raises(RuntimeError, match=never):
            run.then(total).then(total).result()
        with pytest.raises(RuntimeError, match=never):
            run.then(total, total).result()
        assert app.when_all([run], on_failure="call").then(total).result() == [True]


def test_the_first_error_reaches_the_last_of_several_equal_steps(app: App, price: Any) -> None:
    @app.task
    def step(value: int) -> int:
        return value

    with app.mock(price, returns=1), app.mock(step, raises=KeyError) as steps:
        with pytest.raises(RuntimeError, match=r"never ran, because .*step .* failed with KeyError"):
            price("a").then(step, step).result()
    assert len(steps) == 1


def test_wrong_calls_are_not_hidden(app: App, price: Any) -> None:
    with app.mock(price, returns=1) as calls:
        with pytest.raises(TypeError):
            price(skuu="a")
        with pytest.raises(TypeError, match="JSON"):
            price({1, 2})
    assert calls == []
    with app.mock(price, lambda sku: 1), pytest.raises(TypeError, match="currency"):
        price("a")


def test_every_way_to_submit_is_mocked(app: App) -> None:
    @app.task
    def add(x: int, y: int = 1) -> int:
        raise AssertionError("the real task ran")

    @app.workflow
    def order(n: int) -> int:
        raise AssertionError("the real workflow ran")

    @app.task
    async def later(n: int) -> int:
        raise AssertionError("the real task ran")

    async def replacement(n: int) -> int:
        return n + 1

    with app.mock(add, lambda x, y: x + y) as calls:
        runs = [add(1), add.submit(x=2), *add.submit_many([{"x": 3}]), add.submit_with_key("k", x=4)]
        runs.append(app.send_task(f"{add._module}.{add._name}", {"x": 5}))
        assert app.wait_results(runs) == [2, 3, 4, 5, 6]
    assert [call["x"] for call in calls] == [1, 2, 3, 4, 5]
    with app.mock(order, returns="done"), app.mock(later, replacement):
        assert order(1).result() == "done"
        assert later(1).result() == 2
    with app.mock("rust::shop.unknown", returns=1) as by_name:
        assert app.send_task("rust::shop.unknown", {"a": 1}).result() == 1
    assert by_name == [{"a": 1}]


def test_mocks_nest_and_end(app: App, price: Any) -> None:
    with app.mock(price, returns=1):
        with app.mock(price, returns=2):
            assert price("a").result() == 2
        assert price("a").result() == 1
        with pytest.raises(ZeroDivisionError), app.mock(price, returns=3):
            _ = 1 / 0
        assert price("a").result() == 1
    assert app._mocks == {}


def test_mistakes_in_the_test_are_told(app: App, price: Any) -> None:
    for wrong in ({}, {"returns": 1, "raises": ValueError}):
        with pytest.raises(TypeError, match="one of"):
            app.mock(price, **wrong)
    with pytest.raises(TypeError, match="JSON"):
        app.mock(price, returns={1})
    with pytest.raises(TypeError, match="needs a task"):
        app.mock(len, returns=1)  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="another app"):
        App(app_id="other", dev_mode_force_sync=True).mock(price, returns=1)
    app.dev_mode_force_sync = False
    with pytest.raises(RuntimeError, match="RUSTVELLO__DEV_MODE_FORCE_SYNC"), app.mock(price, returns=1):
        pass


def test_submit_fills_in_defaults_and_flattens_keywords(app: App) -> None:
    @app.task
    def call(x: int, y: int = 2, **more: int) -> list[Any]:
        return [x, y, more]

    assert call.submit(x=1).result() == [1, 2, {}]
    assert call(1, z=3).result() == [1, 2, {"z": 3}]
    with pytest.raises(TypeError):
        call.submit(y=1)
