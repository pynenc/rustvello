"""Kill a worker with SIGKILL while it works, and see its tasks finish elsewhere.

    pip install rustvello
    python crash_demo.py

Everything is stored in one SQLite file in a temporary directory, removed at the end.
"""

import os
import subprocess
import sys
import tempfile
import threading
import time

from pathlib import Path

from rustvello import App

app = App("shop", backend="sqlite", db_path=os.environ.get("SHOP_DB", "./shop.db"))


@app.task
def ship_order(order_id: str) -> str:
    """Work for two seconds, saying which worker does it."""
    worker = os.environ.get("WORKER", "?")
    print(f"start  {order_id}", flush=True)
    time.sleep(2)
    print(f"finish {order_id}", flush=True)
    return f"{order_id} shipped by {worker}"


def say(text: str) -> None:
    """Print one line at once."""
    print(text, flush=True)


def start_worker(name: str) -> subprocess.Popen[str]:
    """Start a real worker process and print what its tasks print."""
    command = [sys.executable, "-m", "rustvello.worker", "crash_demo:app"]
    process = subprocess.Popen(
        [*command, "--workers", "2", "--loglevel", "error"],
        env={**os.environ, "WORKER": name},
        stdout=subprocess.PIPE,
        text=True,
    )

    def forward() -> None:
        for line in process.stdout or ():
            say(f"  [{name}] {line.rstrip()}")

    threading.Thread(target=forward, daemon=True).start()
    say(f"$ python -m rustvello.worker crash_demo:app   # {name}, pid {process.pid}")
    return process


def main() -> None:
    """Submit four orders, kill the first worker, and let a second one finish."""
    from crash_demo import ship_order  # the name the workers know the task by

    first = start_worker("worker-1")
    second = None
    try:
        orders = [ship_order(f"order-{n}") for n in range(1, 5)]
        say("submitted order-1 to order-4")
        time.sleep(3)
        first.kill()  # SIGKILL: no cleanup, no goodbye
        say(f"$ kill -9 {first.pid}")
        second = start_worker("worker-2")
        for order in orders:
            say(f"result: {order.result(timeout=60)}")
    finally:
        for process in (first, second):
            if process is not None:
                process.kill()
                process.wait()


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as folder:
        os.environ["SHOP_DB"] = str(Path(folder) / "shop.db")
        os.environ["PYTHONPATH"] = str(Path(__file__).resolve().parent)
        # A worker counts as dead after 3 silent seconds here; the default is 5 minutes.
        os.environ["RUSTVELLO__HEARTBEAT_INTERVAL_SECONDS"] = "1"
        os.environ["RUSTVELLO__RUNNER_DEAD_AFTER_SECONDS"] = "3"
        os.environ["RUSTVELLO__RECOVERY_CHECK_INTERVAL_SECONDS"] = "1"
        main()
