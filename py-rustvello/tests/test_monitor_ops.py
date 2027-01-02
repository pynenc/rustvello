"""Operational surfaces for scripts and probes: ``App.health()``, the monitor's options, the doctor and monitor launchers."""

import _thread
import json
import os
import signal
import threading
import time
import urllib.error
import urllib.request
from collections.abc import Iterator
from contextlib import contextmanager

import pytest

from rustvello import App, MonitorServer, TaskLanguage
from rustvello import doctor as doctor_cli
from rustvello import monitor as monitor_cli
from rustvello.rustvello import RustMongo3Pool, RustMongoPool


def _get(url: str, timeout: float = 5.0) -> tuple[int, str]:
    try:
        with urllib.request.urlopen(url, timeout=timeout) as response:
            return response.status, response.read().decode(errors="replace")
    except urllib.error.HTTPError as error:
        return error.code, error.read().decode()


@contextmanager
def _sigterm_once_handled() -> Iterator[None]:
    """Send SIGTERM to this process as soon as the block handles it; sent earlier it would end the test run."""
    before = signal.getsignal(signal.SIGTERM)
    over = threading.Event()
    sent: list[bool] = []

    def send() -> None:
        deadline = time.monotonic() + 60
        while signal.getsignal(signal.SIGTERM) is before:
            if over.wait(0.01):
                return
            if time.monotonic() > deadline:
                _thread.interrupt_main()  # ends the block, and the test fails below
                return
        sent.append(True)
        os.kill(os.getpid(), signal.SIGTERM)

    sender = threading.Thread(target=send)
    sender.start()
    try:
        yield
    finally:
        over.set()
        sender.join()
    assert sent, "SIGTERM was never handled"
    assert signal.getsignal(signal.SIGTERM) is before, "the previous handler is back"


def _post(url: str, origin: str) -> tuple[int, str]:
    request = urllib.request.Request(url, data=b"", method="POST", headers={"Origin": origin})
    try:
        with urllib.request.urlopen(request, timeout=5) as response:
            return response.status, response.read().decode(errors="replace")
    except urllib.error.HTTPError as error:
        return error.code, error.read().decode()


class TestHealth:
    def test_health_reports_components_and_runners(self) -> None:
        app = App(app_id="health_app")
        report = app.health()
        assert report["status"] == "ok"
        assert report["app_id"] == "health_app"
        for component in ("broker", "orchestrator", "state_backend", "payload_store", "trigger_store"):
            assert report["components"][component]["status"] == "ok", component
        assert report["components"]["state_backend"]["implementation"] == "In-Memory"
        assert report["runners"]["active"] == 0
        assert any("no active runners" in problem for problem in report["problems"])
        assert report["queues"] == {"default": 0}
        assert report["retention"] == {"purge_hours": 168.0, "purge": "after 168 h"}

    def test_health_shows_retention_off(self) -> None:
        app = App(app_id="health_keep")
        app.config.auto_final_invocation_purge_hours = 0
        report = app.health()
        assert report["retention"] == {"purge_hours": 0.0, "purge": "off"}

    def test_health_counts_a_running_worker(self) -> None:
        app = App(app_id="health_runner")
        app.run(num_workers=1, block=False)
        try:
            deadline = 10.0
            active = 0
            while deadline > 0 and active == 0:
                active = app.health()["runners"]["active"]
                if active == 0:
                    import time

                    time.sleep(0.1)
                    deadline -= 0.1
            assert active >= 1
        finally:
            app.stop()


class TestMonitorServer:
    def test_embedded_static_assets_and_json_health(self, tmp_path, monkeypatch: pytest.MonkeyPatch) -> None:
        # No source checkout in sight: the assets must come from the extension itself.
        monkeypatch.chdir(tmp_path)
        monkeypatch.delenv("RUSTVELLO_MONITORING_STATIC_DIR", raising=False)
        app = App(app_id="monitor_assets")
        server = app.start_monitor(port=0)
        try:
            assert isinstance(server, MonitorServer)
            assert server.url == f"http://{server.address}"
            assert not server.read_only
            for path in ("/static/css/dense.css", "/static/js/monitoring.js", "/static/logo.png"):
                status, _ = _get(server.url + path)
                assert status == 200, path
            status, body = _get(server.url + "/health")
            assert status == 200
            report = json.loads(body)
            assert report["status"] == "ok"
            assert report["components"]["state_backend"]["implementation"] == "In-Memory"
            status, body = _get(server.url + "/api/runners")
            assert status == 200 and json.loads(body)["count"] == 0
            status, body = _get(server.url + "/api/config")
            config = json.loads(body)
            assert status == 200 and config["config"]["app_id"] == "monitor_assets"
            assert config["retention"] == {"purge_hours": 168.0, "purge": "after 168 h"}
        finally:
            server.stop()

    def test_the_monitor_knows_the_options_of_the_tasks(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("RUSTVELLO__TASK__RESIZE_IMAGE__MAX_RETRIES", "4")
        app = App(app_id="monitor_options")

        @app.task(
            queue="media-night",
            rate_limit="60/m",
            concurrency="task",
            running_concurrency=2,
            on_concurrency_limit="wait",
        )
        def resize_image(n: int) -> int:
            return n

        @app.foreign_task(TaskLanguage.Rust, module="shop", name="pack", queue="packing")
        def pack(n: int) -> int: ...

        app.send_task("other.module.unknown", {"n": 1})

        options = {(language, name): config for language, _, name, config in app._monitor_task_configs()}
        # The task known only by name is not in it: its real options are not known here.
        assert set(options) == {("python", "resize_image"), ("rust", "pack")}
        resize = options["python", "resize_image"]
        assert (resize.queue, resize.max_retries, resize.running_concurrency) == ("media-night", 4, 2)
        assert (resize.rate_limit, resize.on_concurrency_limit) == ("60/m", "wait")
        assert options["rust", "pack"].queue == "packing"

        server = app.start_monitor(port=0)
        try:
            status, body = _get(server.url + "/tasks")
            # The task has no run, so its queue can only come from its options.
            assert status == 200 and "resize_image" in body and "media-night" in body
        finally:
            server.stop()

    def test_read_only_refuses_purge(self) -> None:
        app = App(app_id="monitor_read_only")
        server = app.start_monitor(port=0, read_only=True)
        try:
            assert server.read_only
            status, body = _post(server.url + "/broker/purge", origin=server.url)
            assert status == 403 and "read-only" in body
            status, body = _get(server.url + "/api/capabilities")
            assert json.loads(body)["read_only"] is True
            status, body = _get(server.url + "/settings")
            assert status == 200 and "Read-only monitor" in body
            status, body = _get(server.url + "/")
            assert status == 200 and "/purge" not in body
        finally:
            server.stop()

    def test_read_only_from_environment(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("RUSTVELLO_MONITORING_READ_ONLY", "1")
        app = App(app_id="monitor_read_only_env")
        server = app.start_monitor(port=0)
        try:
            assert server.read_only
        finally:
            server.stop()

    def test_block_returns_on_sigterm(self) -> None:
        app = App(app_id="monitor_block")
        with _sigterm_once_handled():
            server = app.start_monitor(port=0, block=True)
        assert not server.is_running()


class TestMongoDatabaseName:
    def test_prefix_and_verbatim(self) -> None:
        assert RustMongo3Pool("mongodb://localhost:27017", "rustvello", "shop").database_name == "rustvello_shop"
        assert (
            RustMongo3Pool("mongodb://localhost:27017", "ops_tasks", "shop", verbatim=True).database_name == "ops_tasks"
        )
        assert RustMongoPool("mongodb://localhost:27017", "rustvello", "shop").database_name == "rustvello_shop"
        assert (
            RustMongoPool("mongodb://localhost:27017", "ops_tasks", "shop", verbatim=True).database_name == "ops_tasks"
        )


@pytest.fixture
def importable_app(tmp_path, monkeypatch: pytest.MonkeyPatch) -> str:
    (tmp_path / "probe_app.py").write_text('from rustvello import App\napp = App(app_id="probe_app")\n')
    monkeypatch.syspath_prepend(str(tmp_path))
    return "probe_app:app"


class TestDoctor:
    def test_exit_codes(self) -> None:
        ok = {"status": "ok", "runners": {"active": 2}}
        assert doctor_cli.exit_code(ok) == doctor_cli.EXIT_OK
        assert doctor_cli.exit_code({"status": "ok", "runners": {"active": 0}}) == doctor_cli.EXIT_NO_RUNNERS
        assert doctor_cli.exit_code({"status": "ok", "runners": {"active": 0}}, allow_no_runners=True) == 0
        assert doctor_cli.exit_code({"status": "error", "runners": {"active": 3}}) == doctor_cli.EXIT_BACKEND_ERROR

    def test_main_prints_json_report(self, importable_app: str, capsys: pytest.CaptureFixture[str]) -> None:
        assert doctor_cli.main([importable_app, "--json"]) == doctor_cli.EXIT_NO_RUNNERS
        report = json.loads(capsys.readouterr().out)
        assert report["status"] == "ok" and report["app_id"] == "probe_app"
        assert doctor_cli.main([importable_app, "--allow-no-runners"]) == 0
        text = capsys.readouterr().out
        assert "state_backend" in text and "In-Memory" in text
        assert "retention          finished invocations purged after 168 h" in text

    def test_main_reports_import_errors_as_problems(self, capsys: pytest.CaptureFixture[str]) -> None:
        assert doctor_cli.main(["no_such_module:app", "--json"]) == doctor_cli.EXIT_BACKEND_ERROR
        report = json.loads(capsys.readouterr().out)
        assert report["status"] == "error" and report["problems"]


class TestMonitorLauncher:
    def test_main_serves_until_sigterm(self, importable_app: str) -> None:
        with _sigterm_once_handled():
            assert monitor_cli.main([importable_app, "--port", "0", "--read-only"]) == 0

    def test_main_fails_on_bad_import(self) -> None:
        assert monitor_cli.main(["no_such_module:app", "--port", "0"]) == 1
