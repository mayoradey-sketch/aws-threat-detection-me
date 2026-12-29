"""Capture the Spark UI Structured Streaming page while the pipeline runs."""
import sys, time
from playwright.sync_api import sync_playwright
out, wait = sys.argv[1], int(sys.argv[2])
time.sleep(wait)
with sync_playwright() as p:
    b = p.chromium.launch(executable_path="/opt/pw-browsers/chromium") if False else p.chromium.launch()
    pg = b.new_page(viewport={"width": 1400, "height": 1000}, device_scale_factor=2)
    pg.goto("http://localhost:4040/StreamingQuery/", timeout=30000)
    link = pg.locator("a[href*='StreamingQuery/statistics']").first
    if link.count():
        link.click(); pg.wait_for_timeout(2500)
    pg.screenshot(path=out, full_page=True)
    b.close()
print("saved", out)
