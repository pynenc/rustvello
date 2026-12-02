"""Group, chain and chord from the Python App: stored joins, no waiting worker."""

import pytest

from rustvello import App, JoinHandle, is_member_error


def _app(tmp_path, name: str) -> App:
    return App(app_id=name, backend="sqlite", db_path=str(tmp_path / f"{name}.db"))


def _drain(app: App, limit: int = 50) -> int:
    """Run queued invocations (members, then the callbacks they release) until the queue is empty."""
    runner = app._build_runner(num_workers=1, idle_sleep_ms=1)
    ran = 0
    while runner.run_one():
        ran += 1
        assert ran < limit, "queue never drained"
    return ran


def test_chord_sums_three_results(tmp_path) -> None:
    app = _app(tmp_path, "chord")

    @app.task
    def fetch_price(item: int) -> int:
        return item * 10

    @app.task
    def total(results: list[int], currency: str) -> str:
        return f"{sum(results)} {currency}"

    members = [fetch_price(item) for item in (1, 2, 3)]
    handle = app.chord(members, total, currency="EUR")
    assert isinstance(handle, JoinHandle)
    assert str(handle.status) == "PENDING", "the callback does not exist yet"

    assert _drain(app) == 4, "three members, then one callback"
    assert handle.result(timeout=5) == "60 EUR"
    assert str(handle.status) == "SUCCESS"
    assert handle.invocation.result(timeout=1) == "60 EUR"


def test_group_then_passes_results_in_member_order(tmp_path) -> None:
    app = _app(tmp_path, "grouporder")

    @app.task
    def fetch_price(item: int) -> int:
        return item

    @app.task
    def collect(prices: list[int]) -> list[int]:
        return prices

    members = [fetch_price(item) for item in (3, 1, 2)]
    handle = app.group(members).then(collect, results_arg="prices")
    _drain(app)
    assert handle.result(timeout=5) == [3, 1, 2]


def test_chain_of_three(tmp_path) -> None:
    app = _app(tmp_path, "chain")

    @app.task
    def fetch_price(item: int) -> int:
        return item * 10

    @app.task
    def double(result: int) -> int:
        return result * 2

    @app.task
    def add_tax(result: int, rate: float) -> float:
        return result * (1 + rate)

    handle = app.chain(fetch_price(2), double, (add_tax, {"rate": 0.5}))
    assert _drain(app) == 3
    assert handle.result(timeout=5) == 60.0


def test_failed_member_fails_the_join(tmp_path) -> None:
    app = _app(tmp_path, "joinfail")
    called: list[list[int]] = []

    @app.task
    def fetch_price(item: int) -> int:
        if item == 2:
            raise ValueError("no price for item 2")
        return item

    @app.task
    def total(results: list[int]) -> int:
        called.append(results)
        return sum(results)

    handle = app.chord([fetch_price(1), fetch_price(2)], total)
    assert _drain(app) == 2, "the callback is never submitted"
    with pytest.raises(RuntimeError, match="ValueError"):
        handle.result(timeout=5)
    assert str(handle.status) == "FAILED"
    assert called == []


def test_call_policy_passes_error_descriptions(tmp_path) -> None:
    app = _app(tmp_path, "joincall")

    @app.task
    def fetch_price(item: int) -> int:
        if item == 2:
            raise ValueError("no price for item 2")
        return item

    @app.task
    def summarize(results: list) -> dict:
        errors = [r for r in results if is_member_error(r)]
        return {
            "total": sum(r for r in results if not is_member_error(r)),
            "errors": [e["rustvello_error"]["error_type"] for e in errors],
        }

    handle = app.chord([fetch_price(1), fetch_price(2), fetch_price(3)], summarize, on_member_failure="call")
    _drain(app)
    assert handle.result(timeout=5) == {"total": 4, "errors": ["ValueError"]}


def test_members_finished_before_then_still_count(tmp_path) -> None:
    app = _app(tmp_path, "joinlate")

    @app.task
    def fetch_price(item: int) -> int:
        return item

    @app.task
    def total(results: list[int]) -> int:
        return sum(results)

    members = [fetch_price(1), fetch_price(2)]
    assert _drain(app) == 2
    handle = app.group(members).then(total)
    assert _drain(app) == 1, "the callback was submitted when the join was stored"
    assert handle.result(timeout=5) == 3


def test_member_sees_its_group(tmp_path) -> None:
    app = _app(tmp_path, "joinmember")
    seen: list[str | None] = []

    @app.task
    def fetch_price(item: int) -> int:
        current = app.current_invocation()
        seen.append(current.group_id if current else "no context")
        return item

    @app.task
    def total(results: list[int]) -> int:
        current = app.current_invocation()
        seen.append(current.group_id if current else "no context")
        return sum(results)

    handle = app.chord([fetch_price(1)], total)
    _drain(app)
    assert handle.result(timeout=5) == 1
    assert seen == [handle.join_id, None], "members see their join; the callback is in none"


def test_dev_mode_runs_the_callback_inline() -> None:
    app = App(app_id="joinsync", dev_mode_force_sync=True)

    @app.task
    def fetch_price(item: int) -> int:
        return item

    @app.task
    def total(results: list[int]) -> int:
        return sum(results)

    @app.task
    def double(result: int) -> int:
        return result * 2

    assert app.chord([fetch_price(1), fetch_price(2)], total).result() == 3
    assert app.chain(fetch_price(4), double, double).result() == 16


def test_invalid_arguments_are_rejected(tmp_path) -> None:
    app = _app(tmp_path, "joinargs")

    @app.task
    def fetch_price(item: int) -> int:
        return item

    @app.task
    def total(results: list[int]) -> int:
        return sum(results)

    member = fetch_price(1)
    with pytest.raises(ValueError):
        app.chord([member], total, on_member_failure="sometimes")
    with pytest.raises(ValueError):
        app.group([])
    with pytest.raises(ValueError):
        app.chain(member)
    with pytest.raises(ValueError):
        app.chord([member], total, results=[1])


def test_join_waiting_on_a_failed_chain_fails(tmp_path) -> None:
    app = _app(tmp_path, "joinnested")
    called: list[str] = []

    @app.task
    def failing() -> int:
        raise ValueError("no price")

    @app.task
    def ok() -> int:
        return 1

    @app.task
    def step(result: int) -> int:
        called.append("step")
        return result

    @app.task
    def total(results: list[int]) -> int:
        called.append("total")
        return sum(results)

    inner = app.chain(failing(), step)
    outer = app.group([inner.invocation, ok()]).then(total)
    assert _drain(app) == 2, "only the members run"
    with pytest.raises(RuntimeError, match="ValueError"):
        inner.result(timeout=5)
    with pytest.raises(RuntimeError, match="JoinMemberFailed"):
        outer.result(timeout=5)
    assert str(outer.status) == "FAILED"
    assert str(inner.invocation.status) == "FAILED", "the chain's step exists as FAILED"
    assert called == []


def test_call_join_waiting_on_a_failed_chain_gets_an_error(tmp_path) -> None:
    app = _app(tmp_path, "joinnestedcall")

    @app.task
    def failing() -> int:
        raise ValueError("no price")

    @app.task
    def ok() -> int:
        return 1

    @app.task
    def step(result: int) -> int:
        return result

    @app.task
    def summarize(results: list) -> dict:
        return {
            "total": sum(r for r in results if not is_member_error(r)),
            "errors": [r["rustvello_error"]["error_type"] for r in results if is_member_error(r)],
        }

    inner = app.chain(failing(), step)
    outer = app.group([inner.invocation, ok()]).then(summarize, on_member_failure="call")
    assert _drain(app) == 3, "two members, then the callback"
    assert outer.result(timeout=5) == {"total": 1, "errors": ["JoinMemberFailed"]}
