import time
from pathlib import Path

from streamlit.testing.v1 import AppTest


def test_dashboard_manually_investigates_and_resets(tmp_path, monkeypatch):
    monkeypatch.setenv("STREAMOPS_DB", str(tmp_path / "dashboard.sqlite"))
    monkeypatch.delenv("STREAMOPS_LIVE", raising=False)
    app = AppTest.from_file(Path(__file__).resolve().parents[1] / "app.py").run(timeout=15)
    assert not app.exception
    assert app.title[0].value == "StreamOps AI"
    buttons = {button.label: button for button in app.button}
    assert {"Start simulation", "Inject slowdown", "Restore speed", "Reset demonstration", "Investigate"} == buttons.keys()
    buttons["Investigate"].click().run(timeout=15)
    deadline = time.monotonic() + 5
    while not any("Offline fixture" in item.value for item in app.json):
        assert time.monotonic() < deadline
        time.sleep(.1)
        app.run(timeout=15)
    assert not app.exception
    next(button for button in app.button if button.label == "Reset demonstration").click().run(timeout=15)
    app.run(timeout=15)
    assert not any("Offline fixture" in item.value for item in app.json)
    assert not app.exception
