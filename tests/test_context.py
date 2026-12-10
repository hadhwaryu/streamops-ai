import sqlite3

import pytest
from pydantic import ValidationError

from streamops.context import ContextSnapshot, ContextStore, Event


@pytest.fixture
def store(tmp_path):
    return ContextStore(tmp_path / "context.sqlite", consecutive=2)


def metric(id, timestamp, lag, service="order-processor"):
    return Event(id, service, timestamp, "metric", lag=lag, source="measured",
                 producer_rate=20, consumer_rate=5, processing_ms=200)


def test_consecutive_windows_evidence_and_recovery(store):
    for at in (997, 998):
        assert not store.apply(metric(f"healthy-{at}", at, 1), now=at)
    assert store.query("order-processor", now=998)["status"] == "healthy"
    store.apply(Event("deploy", "order-processor", 999, "deployment", version="2.1"), now=999)
    assert not store.apply(metric("first", 1000, 27), now=1000)
    breach = metric("breach", 1001, 38)
    assert store.apply(breach, now=1001)
    assert not store.apply(breach, now=1001)
    assert store.query("order-processor", now=1001)["status"] == "investigating"
    assert not store.apply(metric("still-degraded", 1002, 11), now=1002)
    assert not store.apply(metric("one-low", 1003, 2), now=1003)
    assert store.query("order-processor", now=1003)["status"] == "investigating"
    assert not store.apply(metric("recovered", 1004, 1), now=1004)

    trigger, captured = store.pending()
    current = store.query("order-processor", now=1004)
    validated = ContextSnapshot.model_validate(current)
    assert trigger == "breach"
    assert captured["status"] == "degraded"
    assert captured["latest_deployment"]["id"] == "deploy"
    assert captured["latest_metric"]["source"] == "measured"
    assert validated.status == "recovered"
    assert validated.incident.recovery_evidence == "recovered"
    store.complete(trigger, {"summary": "Historical investigation"})
    assert store.pending() is None
    assert store.investigations("order-processor")[0]["result"]["summary"] == "Historical investigation"


def test_missing_stale_unavailable_duplicate_and_late(store):
    assert store.query("unknown", now=1000)["freshness"] == "missing"
    store.apply(metric("current", 1000, 1), now=1000)
    assert not store.apply(metric("late", 998, 28), now=1001)
    assert not store.apply(metric("late", 998, 28), now=1001)
    store.apply(Event("deploy", "order-processor", 989, "deployment", version="2"), now=1001)
    snapshot = store.query("order-processor", now=1001)
    assert snapshot["latest_metric"]["id"] == "current"
    assert snapshot["latest_deployment"]["id"] == "deploy"
    assert len(snapshot["recent_events"]) == 3
    assert store.query("order-processor", now=1016)["freshness"] == "stale"
    assert store.query("order-processor", now=1016)["status"] == "unknown"
    store.apply(metric("unavailable", 1017, None), now=1017)
    assert store.query("order-processor", now=1017)["freshness"] == "unavailable"
    assert store.pending() is None


def test_aggregation_bounded_newest_output_and_gap_reset(store):
    for at in range(1000, 1040):
        store.apply(metric(f"id-{at}", at, at - 1000), now=at)
    window = store.query("order-processor", now=1039)["metric_window"]
    assert len(window["samples"]) == 20
    assert window["samples"][0]["timestamp"] == 1020
    assert window["summary"]["sample_count"] == 40
    assert window["summary"]["lag_change"] == 39
    assert window["summary"]["lag_mean"] == 19.5

    assert not store.apply(metric("gap-1", 1000, 30, "billing"), now=1000)
    assert not store.apply(metric("gap-2", 1040, 30, "billing"), now=1040)
    assert store.query("billing", now=1040)["incident"] is None


def test_cooldown_manual_override_and_reset(store):
    store.apply(metric("high1", 1000, 40), now=1000)
    store.apply(metric("high2", 1001, 41), now=1001)
    assert store.request_investigation("order-processor", now=1001) is None
    store.complete("high2", {})
    for at, lag in [(1002, 0), (1003, 0), (1004, 50), (1005, 70)]:
        assert not store.apply(metric(f"sample-{at}", at, lag), now=at)
    assert store.pending() is None
    assert store.query("order-processor", now=1005)["status"] == "degraded"
    trigger = store.request_investigation("order-processor", now=1005)
    assert trigger.startswith("manual-")
    assert store.investigations("order-processor")[0]["trigger_kind"] == "manual"
    store.reset()
    assert store.pending() is None
    assert store.query("order-processor", now=1005)["freshness"] == "missing"


def test_schema_and_file_permissions(store):
    with pytest.raises(ValidationError):
        Event("id", "order-processor", 1000, "metric", lag=-4)
    with pytest.raises(ValidationError):
        Event("id", "order-processor", 1000, "log", source="measured")
    with pytest.raises(ValueError):
        store.query("x'; DROP TABLE service_state; --")
    readonly = ContextStore(store.path, readonly=True)
    assert readonly.query("order-processor", now=1000)["freshness"] == "missing"
    with pytest.raises(sqlite3.OperationalError, match="readonly"):
        readonly.apply(metric("forbidden", 1000, 0), now=1000)
