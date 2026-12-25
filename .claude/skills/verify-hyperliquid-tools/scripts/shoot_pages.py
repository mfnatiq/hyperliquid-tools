"""screenshot pages. usage: python shoot_pages.py [port] [out_dir] [route ...]
no routes means every page; the default Unit Dashboard is "/". exit 1 if a page shows an exception, lacks the site header
or never settles."""
import sys
from pathlib import Path
from playwright.sync_api import Error, sync_playwright

port = sys.argv[1] if len(sys.argv) > 1 else "8599"
out = Path(sys.argv[2] if len(sys.argv) > 2 else "evidence"); out.mkdir(parents=True, exist_ok=True)
routes = sys.argv[3:] or ["/", "kinetiq_dashboard", "hip4_dashboard", "trial", "liquidity_analysis", "arb_opportunities"]
failed = False

with sync_playwright() as p:
    b = p.chromium.launch(channel="chrome", headless=True)  # system Chrome, no download
    for route in routes:
        name = route.strip("/") or "dashboard"
        pg = b.new_page(viewport={"width": 1500, "height": 1800})  # tall: Streamlit scrolls an inner box that full_page misses
        problems = []
        try:
            pg.goto(f"http://localhost:{port}/{route.strip('/')}")
            pg.get_by_role("heading", name="Hyperliquid Tools").first.wait_for(timeout=30_000)
            pg.wait_for_timeout(2_000)  # let the page script start before asking whether it is still running
            pg.locator('[data-testid="stStatusWidget"]').wait_for(state="hidden", timeout=45_000)
            pg.get_by_text("Loading venues").wait_for(state="hidden", timeout=240_000)  # Arb page, first venue build
            if pg.get_by_role("dialog").count():  # the welcome banner covers the default page
                pg.keyboard.press("Escape")
                pg.get_by_role("dialog").wait_for(state="hidden", timeout=5_000)
        except Error as e:
            problems.append(str(e).splitlines()[0])
        if pg.locator('[data-testid="stException"]').count():
            problems.append("Streamlit exception")
        pg.screenshot(path=str(out / f"page-{name}.png"))
        print("FAIL" if problems else "OK  ", name, "; ".join(problems), flush=True)
        failed = failed or bool(problems)
        pg.close()
    b.close()
sys.exit(failed)
