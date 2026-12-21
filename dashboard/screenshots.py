"""Screenshots of every dashboard page, for visual QA: `make dashboard-screenshots`.

Runs in Microsoft's Playwright image on the Compose network. For each size it saves what fits the
window (`<page>-<size>.png`) and the whole page (`<page>-<size>-full.png`). The folder is
git-ignored: the pages show ENTSO-E data, which may not be republished (ADR 0004).
"""

import sys
import time
from pathlib import Path

from playwright.sync_api import Page, sync_playwright

SIZES = ((1440, 900), (1920, 1080))
PAGES = ("overview", "market", "renewables", "meter_fleet")
MAIN = '[data-testid="stMain"]'


def settle(page: Page, timeout_s: float = 90) -> None:
    """Wait until the script has finished, no spinner is left and the charts have drawn."""
    page.wait_for_selector(MAIN, timeout=timeout_s * 1000)
    deadline = time.monotonic() + timeout_s
    quiet = 0
    while time.monotonic() < deadline and quiet < 3:
        busy = page.locator('[data-testid="stStatusWidget"], [data-testid="stSpinner"]').count()
        quiet = 0 if busy else quiet + 1
        time.sleep(0.5)
    page.wait_for_timeout(1500)


def capture(base: str, out: Path, pages: list[str]) -> None:
    """Save the screenshots of these pages."""
    out.mkdir(parents=True, exist_ok=True)
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch()
        for width, height in SIZES:
            context = browser.new_context(viewport={"width": width, "height": height})
            page = context.new_page()
            for name in pages:
                page.set_viewport_size({"width": width, "height": height})
                page.goto(f"{base}/{'' if name == 'overview' else name}")
                settle(page)
                page.screenshot(path=out / f"{name}-{width}x{height}.png")
                full = page.evaluate(f"() => document.querySelector('{MAIN}').scrollHeight")
                page.set_viewport_size({"width": width, "height": max(height, int(full) + 40)})
                settle(page, 30)
                page.screenshot(path=out / f"{name}-{width}x{height}-full.png")
                print(f"{name} {width}x{height}: {full} px")
            context.close()
        browser.close()


if __name__ == "__main__":
    capture(
        sys.argv[1], Path(sys.argv[2]), sys.argv[3].split(",") if len(sys.argv) > 3 else list(PAGES)
    )
