"""Walk through the page like a visitor: the live demo and the published replay."""
import threading
import time
from functools import partial
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer

import pytest
from playwright.sync_api import expect, sync_playwright

from scripts.running import READY, ROOT, running_demo

STEPS = 8
SIZES = [(1366, 768), (390, 844)]


class QuietHandler(SimpleHTTPRequestHandler):
    def log_message(self, *args):
        pass


@pytest.fixture(scope="module")
def browser():
    with sync_playwright() as p:
        browser = p.chromium.launch()
        yield browser
        browser.close()


@pytest.fixture(scope="module")
def live():
    with running_demo() as link:
        yield link


@pytest.fixture(scope="module")
def replay():
    """Serve docs/ below a folder name, as GitHub Pages does."""
    handler = partial(QuietHandler, directory=str(ROOT))
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler)  # Listening from here on.
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{server.server_port}/docs/demo/"
    server.shutdown()


@pytest.fixture
def open_page(browser):
    contexts = []

    def open_it(link, size=SIZES[0], delay=0.0, **options):
        context = browser.new_context(viewport={"width": size[0], "height": size[1]}, **options)
        contexts.append((context, []))
        page, problems = context.new_page(), contexts[-1][1]
        page.on("pageerror", lambda e: problems.append(str(e)))
        page.on("console", lambda m: problems.append(m.text) if m.type == "error" else None)
        page.on("response", lambda r: problems.append(f"{r.status} {r.url}") if r.status >= 400 else None)
        if delay:
            page.route("**/*", lambda route: (time.sleep(delay), route.continue_()))
        page.goto(link)
        page.wait_for_selector(READY)
        return page

    yield open_it
    for context, problems in contexts:
        context.close()
        assert problems == []


def fits(page):
    return page.evaluate("document.documentElement.scrollWidth <= document.documentElement.clientWidth")


def walk(page):
    """Go through all steps and return after the last one."""
    for step in range(1, STEPS + 1):
        expect(page.locator("#step-count")).to_have_text(f"Step {step} of {STEPS}")
        assert fits(page), f"step {step} scrolls sideways"
        if step == 7:
            page.locator("#next").click()
            expect(page.locator("#next")).to_have_text("Next", timeout=30000)
        if step < STEPS:
            page.locator("#next").click()
    expect(page.locator("#facts")).to_contain_text("simulated runs")


@pytest.mark.parametrize("size", SIZES)
def test_live_guide(open_page, live, size):
    page = open_page(live, size, reduced_motion="reduce")
    assert page.evaluate("scrollY") == 0
    walk(page)


def test_live_guide_with_slow_requests(open_page, live):
    walk(open_page(live, delay=0.3, reduced_motion="reduce"))


def test_split_step_shows_an_unconfirmed_write(open_page, live):
    page = open_page(live, reduced_motion="reduce")
    page.locator("#next").click()
    page.locator("#next").click()
    expect(page.locator("#step-title")).to_contain_text("no answer")
    open_cells = page.locator("#logs td.entry:not(.committed)")
    expect(open_cells.first).to_contain_text("color = blue")
    assert open_cells.count() == 2


def test_live_failover_is_shown(open_page, live):
    page = open_page(live)
    page.locator("#tab-cluster").click()
    page.get_by_role("button", name="Write a value").click()
    expect(page.locator("#events")).to_contain_text("confirms counter", timeout=15000)
    page.get_by_role("button", name="Kill the leader").click()
    expect(page.locator("#events")).to_contain_text("SIGKILL", timeout=15000)
    expect(page.locator("#logs")).to_contain_text("down, log on disk", timeout=15000)
    page.get_by_role("button", name="Restart stopped nodes").click()
    expect(page.locator("#logs")).not_to_contain_text("down", timeout=15000)


def test_live_seed_and_keyboard(open_page, live):
    page = open_page(live, reduced_motion="reduce")
    page.locator("#seed").fill("7")
    page.locator("#seed").press("Enter")
    expect(page.locator("#source")).to_contain_text("random faults, seed 7")
    page.locator("#time").focus()
    page.keyboard.press("Home")
    expect(page.locator("#clock")).to_have_text("0 ms")
    page.keyboard.press("ArrowRight")
    expect(page.locator("#clock")).to_have_text("1 ms")


def test_other_sites_cannot_press_the_buttons(browser, live):
    context = browser.new_context()
    answer = context.request.post(live + "api/kill", headers={"Origin": "http://evil.example", "Sec-Fetch-Site": "cross-site"})
    assert answer.status == 403
    context.close()


@pytest.mark.parametrize("size", SIZES)
def test_replay(open_page, replay, size):
    page = open_page(replay, size, reduced_motion="reduce")
    notice = page.locator("#replay-notice")
    expect(notice).to_contain_text("Recorded on")
    box = notice.bounding_box()
    assert box["y"] == 0 and page.evaluate("scrollY") == 0
    for control in ("#seed", "#seed-form button", '[data-action="kill"]'):
        expect(page.locator(control)).to_be_disabled()
    walk(page)
    page.mouse.wheel(0, 3000)
    expect(notice).to_be_in_viewport()


def test_replay_buttons_stay_disabled_after_playing(open_page, replay):
    page = open_page(replay, reduced_motion="reduce")
    page.locator("#tab-cluster").click()
    expect(page.locator("#source")).to_contain_text("Recorded from")
    for button in page.locator("[data-action]").all():
        expect(button).to_be_disabled()
