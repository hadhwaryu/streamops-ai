import time
from pathlib import Path

from streamlit.testing.v1 import AppTest


def test_dashboard_manually_investigates_and_resets(tmp_path, monkeypatch):
    monkeypatch.setenv("STREAMOPS_DB", str(tmp_path / "dashboard.sqlite"))
    monkeypatch.delenv("STREAMOPS_LIVE", raising=False)
    app = AppTest.from_file(Path(__file__).resolve().parents[1] / "app.py").run(timeout=15)
    assert not app.exception
    assert app.title[0].value == "StreamOps AI"
    assert any(tab.label == "How it works" for tab in app.tabs)
    assert any(tab.label == "Evaluation" for tab in app.tabs)
    incident = next(tab for tab in app.tabs if tab.label == "Incident")
    assert any("The lag chart appears after samples arrive." in item.value for item in incident.info)
    assert not incident.get("vega_lite_chart")
    buttons = {button.label: button for button in app.button}
    assert {"Start simulation", "Inject slowdown", "Restore speed", "Reset demonstration", "Investigate"} == buttons.keys()
    buttons["Investigate"].click().run(timeout=15)
    deadline = time.monotonic() + 5
    while not any("Offline fixture" in item.value for item in app.json):
        assert time.monotonic() < deadline
        time.sleep(.1)
        app.run(timeout=15)
    assert not app.exception
    assert any("Report ready" in item.value for item in app.caption)
    assert any(item.value == "Observed facts" for item in app.subheader)
    next(button for button in app.button if button.label == "Reset demonstration").click().run(timeout=15)
    app.run(timeout=15)
    assert not any("Offline fixture" in item.value for item in app.json)
    assert not app.exception


def test_dashboard_charts_use_recorded_measurements(tmp_path, monkeypatch):
    import json

    from streamops.context import ContextStore, Event

    path = tmp_path / "dashboard.sqlite"
    monkeypatch.setenv("STREAMOPS_DB", str(path))
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("STREAMOPS_LIVE", raising=False)
    ContextStore(path).apply(Event(
        "sample", "order-processor", time.time(), "metric", lag=56,
        producer_rate=19, consumer_rate=4, processing_ms=204, source="measured",
    ))
    results = tmp_path / ".streamops" / "evaluation.json"
    results.parent.mkdir()
    results.write_text(json.dumps({
        "mode": "offline context comparison",
        "experiments": {"raw_vs_curated": [
            {"variant": "raw", "input_utf8_bytes": 3200},
            {"variant": "curated", "input_utf8_bytes": 1800},
        ]},
    }))

    app = AppTest.from_file(Path(__file__).resolve().parents[1] / "app.py").run(timeout=15)
    assert not app.exception
    assert app.metric[0].value == "56.0 records"
    incident = next(tab for tab in app.tabs if tab.label == "Incident")
    assert not any("The lag chart appears after samples arrive." in item.value for item in incident.info)
    assert len(incident.get("vega_lite_chart")) == 2
    assert len(app.get("vega_lite_chart")) == 3
    assert len(app.get("graphviz_chart")) == 1


def test_tool_activity_stays_visible_during_long_output(tmp_path, monkeypatch):
    import asyncio
    from threading import Event

    from streamops import inference

    streamed = Event()
    finish = Event()

    async def investigate(db, service, question, publish, snapshot):
        publish({"kind": "investigation_started"})
        publish({"kind": "tool_result", "tool": "get_service_health",
                 "latency_ms": 7, "result_bytes": 120})
        for _ in range(60):
            publish({"kind": "model_delta", "text": "x"})
        streamed.set()
        await asyncio.to_thread(finish.wait, 5)
        return inference.fixture(snapshot)

    monkeypatch.setattr(inference, "investigate_service", investigate)
    monkeypatch.setenv("STREAMOPS_DB", str(tmp_path / "live-dashboard.sqlite"))
    monkeypatch.setenv("STREAMOPS_LIVE", "1")
    monkeypatch.setenv("OPENAI_API_KEY", "unit-test-placeholder")
    monkeypatch.chdir(tmp_path)
    app = AppTest.from_file(Path(__file__).resolve().parents[1] / "app.py").run(timeout=15)
    app.radio[0].set_value("live AI")
    next(button for button in app.button if button.label == "Investigate").click().run(timeout=15)
    try:
        assert streamed.wait(4)
        app.run(timeout=15)
        assert not app.exception
        assert app.dataframe[0].value["Evidence request"].tolist() == ["get_service_health"]
    finally:
        finish.set()
