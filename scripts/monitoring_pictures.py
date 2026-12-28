# /// script
# requires-python = ">=3.11"
# dependencies = ["playwright>=1.49", "pillow>=11"]
# ///
"""Take the pictures of the monitor for docs/monitoring/index.md.

    make monitor-demo                 # and wait a minute, so that a worker has died
    make monitoring-pictures URL=http://127.0.0.1:8765

It needs Chrome. The pictures go to docs/_static/img.
"""

from __future__ import annotations

import argparse
import io
import sys

from pathlib import Path

from PIL import Image
from playwright.sync_api import Page, sync_playwright

OUT = Path(__file__).parents[1] / "docs" / "_static" / "img"
CUT_OFF = ".bar.b-cut[data-invocation-id]"


def save(page: Page, name: str) -> None:
    """Write what the window shows as a WebP picture."""
    page.mouse.move(2, 2)
    page.wait_for_timeout(700)
    picture = Image.open(io.BytesIO(page.screenshot())).convert("RGB")
    path = OUT / f"monitor-{name}.webp"
    picture.save(path, quality=82, method=6)
    print(f"{path.name}: {path.stat().st_size // 1024} kB")


def main() -> int:
    """Take one picture of each page that the docs show."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("url", help="address of the monitor of the demo")
    base = parser.parse_args().url.rstrip("/")
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(channel="chrome")
        page = browser.new_page(
            viewport={"width": 1280, "height": 760}, device_scale_factor=1.5
        )
        page.goto(f"{base}/")
        save(page, "overview")
        page.goto(f"{base}/invocations")
        save(page, "runs")
        # A run whose worker died, and that another worker finished
        page.goto(f"{base}/invocations/timeline?time_range=5m")
        page.wait_for_timeout(700)
        bars = page.locator(CUT_OFF)
        if not bars.count():
            print("No worker died in the last 5 minutes, try again later.")
            return 1
        run = bars.first.get_attribute("data-invocation-id")
        page.goto(f"{base}/invocations/{run}")
        save(page, "run")
        page.goto(f"{base}/invocations/timeline?time_range=1m")
        page.wait_for_timeout(700)
        page.locator(".bar[data-invocation-id]").nth(4).click(force=True)
        page.wait_for_timeout(700)
        save(page, "timeline")
        browser.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
