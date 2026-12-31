"""Browser smoke test for the Streamlit app (Playwright, Chromium only).

Starts nothing itself: point APP_URL at a running app, for example
  python -m streamlit run app.py --server.headless true --server.port 8501 &
  APP_URL=http://127.0.0.1:8501 python -m pytest browser_smoke -v

Checks:
  * the app renders and shows no Streamlit exception box
  * the key widgets listed in EXPECT_* below appear
  * every file uploader shows the 25 MB per-file limit (server.maxUploadSize)
  * no uncaught JavaScript errors

Settings come from environment variables so one file serves every app:
  APP_URL             default http://127.0.0.1:8501
  EXPECT_TEXT         text that must be visible, separated by "|"
  EXPECT_UPLOAD_LIMIT "25MB" to require every uploader to show that limit,
                      "none" if the app has no upload widget
  APP_TIMEOUT_MS      how long to wait for the app to finish its first run
  STREAMLIT_SMOKE_KNOWN_BUG  if set, failures are reported as xfail with this
                      reason (a known, reported bug in the app)
"""

from __future__ import annotations

import os
import re

import pytest

APP_URL = os.environ.get("APP_URL", "http://127.0.0.1:8501")
EXPECT_TEXT = [t.strip() for t in os.environ.get("EXPECT_TEXT", "").split("|") if t.strip()]
EXPECT_UPLOAD_LIMIT = os.environ.get("EXPECT_UPLOAD_LIMIT", "none").strip()
APP_TIMEOUT_MS = int(os.environ.get("APP_TIMEOUT_MS", "90000"))
KNOWN_BUG = os.environ.get("STREAMLIT_SMOKE_KNOWN_BUG", "").strip()


@pytest.fixture(autouse=True)
def known_bug():
    if KNOWN_BUG:
        pytest.xfail(KNOWN_BUG)


@pytest.fixture(scope="module")
def app_page(browser):
    context = browser.new_context(viewport={"width": 1280, "height": 900})
    page = context.new_page()
    errors: list[str] = []
    page.on("pageerror", lambda err: errors.append(str(err)[:200]))
    page.goto(APP_URL, wait_until="load", timeout=APP_TIMEOUT_MS)
    page.wait_for_selector(
        '[data-testid="stAppViewContainer"], [data-testid="stException"]',
        timeout=APP_TIMEOUT_MS,
    )
    # Wait until Streamlit finishes running the script.
    try:
        page.wait_for_selector('[data-testid="stStatusWidget"]', state="detached", timeout=APP_TIMEOUT_MS)
    except Exception:  # noqa: BLE001, S110 - status widget may never appear
        pass
    page.wait_for_timeout(1500)
    page.errors = errors  # type: ignore[attr-defined]
    yield page
    context.close()


def _exceptions(page) -> list[str]:
    boxes = page.locator('[data-testid="stException"]')
    return [boxes.nth(i).inner_text()[:600] for i in range(boxes.count())]


def test_app_renders_without_exception(app_page):
    problems = _exceptions(app_page)
    assert not problems, "Streamlit exception box:\n" + "\n".join(problems)
    assert not app_page.errors, "Uncaught JavaScript errors:\n" + "\n".join(app_page.errors)
    body = app_page.evaluate("document.body.innerText")
    assert len(body.strip()) > 20, "the app page is blank"


def test_key_widgets_appear(app_page):
    if not EXPECT_TEXT:
        pytest.skip("EXPECT_TEXT not set")
    missing = [t for t in EXPECT_TEXT if app_page.get_by_text(t, exact=False).count() == 0]
    assert not missing, "missing on the page: " + ", ".join(missing)


def _open_expanders(page):
    # Upload widgets can sit inside collapsed expanders in the sidebar.
    for _ in range(3):
        closed = page.locator('[data-testid="stExpander"] details:not([open]) > summary')
        if closed.count() == 0:
            break
        for i in range(closed.count()):
            try:
                closed.nth(i).click(timeout=5000)
            except Exception:  # noqa: BLE001, S110 - expander may already be open
                pass
        page.wait_for_timeout(800)


def test_upload_limit_is_in_effect(app_page):
    if EXPECT_UPLOAD_LIMIT == "none":
        uploaders = app_page.locator('[data-testid="stFileUploader"]')
        if uploaders.count() == 0:
            pytest.skip("this app has no file uploader")
        pytest.fail("the app has a file uploader but EXPECT_UPLOAD_LIMIT is 'none'")
    _open_expanders(app_page)
    uploaders = app_page.locator('[data-testid="stFileUploader"]')
    count = uploaders.count()
    assert count > 0, "no file uploader found"
    problems = []
    want = EXPECT_UPLOAD_LIMIT.replace(" ", "").lower()
    for i in range(count):
        text = uploaders.nth(i).inner_text().replace(" ", "").lower()
        m = re.search(r"(\d+(?:\.\d+)?[kmg]b)perfile", text)
        if not m:
            problems.append(f"uploader {i} does not show a per-file limit: {text[:120]!r}")
        elif m.group(1) != want:
            problems.append(f"uploader {i} limit is {m.group(1)}, expected {want}")
    assert not problems, "\n".join(problems)
