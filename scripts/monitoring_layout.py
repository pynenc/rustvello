# /// script
# requires-python = ">=3.11"
# dependencies = ["playwright>=1.49"]
# ///
"""Look for layout faults on every page of a running monitor, at six window widths.

    uv run --script scripts/monitoring_layout.py URL [--shots DIR] [WIDTH ...]

It opens the pages in Chrome, which must be installed, and lists: text that spills out
of its box, text cut without dots or without its full words on hover, texts on top of
each other, a page wider than the window, a table wider than its box, a heading away
from its content, text under 11 px, script errors and requests to other machines. It
exits 1 when it finds one.
Pictures are kept only with --shots.
"""

from __future__ import annotations

import argparse
import sys

from concurrent.futures import ProcessPoolExecutor
from pathlib import Path
from urllib.parse import urlsplit

from playwright.sync_api import Page, sync_playwright

PAGES = [
    "/",
    "/invocations",
    "/invocations/timeline",
    "/tasks",
    "/workflows",
    "/broker",
    "/rate-limits",
    "/runners",
    "/events",
    "/log-explorer",
    "/settings",
    "/orchestrator",
    "/atomic-service",
    "/state-backend",
    "/payloads",
]
# A page with a list, and the first link in it that opens a page of its own.
DETAILS = {
    "/runners": 'a[href^="/runners/"]',
    "/tasks": 'a[href^="/tasks/"]',
    "/workflows": "tr[data-href]",
    "/events": 'a[href^="/events/"]',
    "/rate-limits": 'a[href^="/rate-limits/"]',
    "/atomic-service": 'a[href^="/atomic-service/"]',
}
SIZES = {1920: 1080, 1512: 860, 1440: 900, 1280: 800, 1024: 768, 390: 844}

# Without the semicolon that the formatter puts at the end: Chrome gets an expression.
FIND_FAULTS = (
    Path(__file__).with_suffix(".js").read_text(encoding="utf-8").rstrip(";\n")
)

FIRST_RUN = """() => {
  const bars = [...document.querySelectorAll('.bar[data-invocation-id]')];
  const failed = bars.find((b) => b.className.includes('fail'));
  return (failed || bars[0])?.dataset.invocationId;
}"""
FIRST_LINK = """(selector) => {
  const e = document.querySelector('.app-shell ' + selector);
  return e && (e.dataset.href || e.getAttribute('href'));
}"""


def pages_with_data(page: Page, base: str) -> list[str]:
    """Find the pages of one run, worker, task and so on that this monitor has now."""
    page.goto(f"{base}/invocations/timeline?time_range=5m")
    page.wait_for_timeout(500)
    found = []
    if run := page.evaluate(FIRST_RUN):
        found += [
            f"/invocations/timeline?time_range=5m&open={run}",
            f"/invocations?open={run}",
            f"/invocations/{run}",
        ]
    for start, link in DETAILS.items():
        page.goto(base + start)
        if href := page.evaluate(FIRST_LINK, link):
            found.append(href)
    return found


def check_width(base: str, width: int, shots: Path | None) -> tuple[int, list[str]]:
    """Open all pages at one width; return how many there were and their faults."""
    lines: list[str] = []
    faults: list[list[object]] = []
    host = urlsplit(base).netloc

    def note_request(url: str) -> None:
        parts = urlsplit(url)
        if parts.scheme in ("http", "https") and parts.netloc != host:
            faults.append(["outside-request", "", url[:120], ""])

    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(channel="chrome")
        page = browser.new_page(
            viewport={"width": width, "height": SIZES.get(width, 900)}
        )
        paths = PAGES + pages_with_data(page, base)
        page.on(
            "pageerror",
            lambda error: faults.append(["script-error", "", str(error)[:120], ""]),
        )
        page.on("request", lambda request: note_request(request.url))
        for path in paths:
            faults.clear()
            response = page.goto(base + path)
            page.wait_for_timeout(250)
            if response is None or response.status >= 400:
                faults.append([
                    "http",
                    "",
                    response.status if response else "no answer",
                    "",
                ])
            faults += page.evaluate(FIND_FAULTS)
            lines += [
                " | ".join(map(str, [width, path[:60], *fault])) for fault in faults
            ]
            if shots:
                name = (
                    path.split("?")[0].strip("/").replace("/", "-")[:40] or "overview"
                )
                page.screenshot(
                    path=shots
                    / f"{width}-{name}{'-open' if 'open=' in path else ''}.png"
                )
        browser.close()
    return len(paths), lines


def main() -> int:
    """Check every page at every width and print the faults."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("url", help="address of a running monitor")
    parser.add_argument(
        "widths", nargs="*", type=int, help="window widths; all six by default"
    )
    parser.add_argument(
        "--shots", type=Path, help="keep a picture of every page in this directory"
    )
    args = parser.parse_args()
    if args.shots:
        args.shots.mkdir(parents=True, exist_ok=True)
    widths = args.widths or list(SIZES)
    base = args.url.rstrip("/")
    with ProcessPoolExecutor(min(3, len(widths))) as pool:
        checks = [pool.submit(check_width, base, w, args.shots) for w in widths]
        results = [check.result() for check in checks]
    faults = [line for _, lines in results for line in lines]
    print(*faults, sep="\n" if faults else "")
    print(f"{sum(count for count, _ in results)} pages, {len(faults)} layout faults")
    return 1 if faults else 0


if __name__ == "__main__":
    sys.exit(main())
