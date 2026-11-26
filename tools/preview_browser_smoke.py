"""Browser acceptance of a local exported fictional snapshot.

This script loads file:// HTML in Chromium with *all network access blocked*,
verifies desktop/mobile layout, keyboard navigation, local fixture link, and
takes visual evidence screenshots. It does not deploy a website.
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path

from playwright.sync_api import sync_playwright


def run(directory: Path, screenshots: Path) -> dict:
    index = (directory / "index.html").resolve(strict=True)
    fixture = (directory / "snapshot.json").resolve(strict=True)
    screenshots.mkdir(parents=True, exist_ok=True)
    if any(screenshots.iterdir()):
        raise ValueError("screenshot directory must be empty")
    results = []
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(headless=True)
        try:
            for label, width, height in (("desktop", 1440, 900), ("mobile", 390, 844)):
                context = browser.new_context(viewport={"width": width, "height": height},
                                              device_scale_factor=1, reduced_motion="reduce")
                # No remote network: this is a frozen artifact smoke test.
                external_requests = []
                def no_network(route):
                    external_requests.append(route.request.url)
                    route.abort()
                context.route("http://**/*", no_network)
                context.route("https://**/*", no_network)
                page = context.new_page()
                errors = []
                page.on("pageerror", lambda error: errors.append(str(error)))
                page.goto(index.as_uri(), wait_until="load")
                assert page.title() == "TradeLoop — Fictional Trading Snapshot"
                assert page.get_by_role("heading", name="Inside a trading & settlement simulator").count() == 1
                assert page.get_by_role("heading", name="Verified engineering experiments").count() == 1
                assert page.get_by_text("READ-ONLY · NO LIVE TRADING").count() == 1
                assert page.get_by_role("table").count() == 3
                assert page.get_by_role("link", name="View sanitized fixture JSON").get_attribute("href") == "snapshot.json"
                assert page.locator("main").count() == 1
                # Skip link must be keyboard-accessible and land on the main landmark.
                page.keyboard.press("Tab")
                assert page.locator(":focus").get_attribute("href") == "#main"
                page.keyboard.press("Enter")
                assert page.evaluate("location.hash") == "#main"
                dimensions = page.evaluate("""() => ({
                    viewport: document.documentElement.clientWidth,
                    scrollWidth: document.documentElement.scrollWidth,
                    bodyWidth: document.body.scrollWidth
                })""")
                if dimensions["scrollWidth"] > dimensions["viewport"] + 1:
                    raise AssertionError("unwanted horizontal page scrolling: " + str(dimensions))
                if errors or external_requests:
                    raise AssertionError("script error or unexpected network request: " + str((errors, external_requests)))
                screenshot = screenshots / f"{label}.png"
                page.screenshot(path=str(screenshot), full_page=True, animations="disabled")
                assert screenshot.stat().st_size > 10_000
                # A linked fixture must be the exact exported data, never an API route.
                page.goto(fixture.as_uri(), wait_until="load")
                assert "synthetic-snapshot" in page.locator("body").inner_text()
                results.append({
                    "view": label,
                    "width": width,
                    "height": height,
                    "horizontal_overflow": False,
                    "network_requests": len(external_requests),
                    "screenshot": screenshot.name,
                    "fixture_link": "snapshot.json",
                    "keyboard_skip_link": True,
                })
                context.close()
        finally:
            browser.close()
    return {"status": "pass", "scope": "local file:// Chromium rendering only; not a hosted security review",
            "views": results, "website_deployed": False}


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--site", type=Path, default=Path("dist/portfolio-preview"))
    parser.add_argument("--screenshots", type=Path, default=Path("artifacts/preview-browser"))
    args = parser.parse_args()
    print(json.dumps(run(args.site, args.screenshots), sort_keys=True, indent=2))


if __name__ == "__main__":
    main()
