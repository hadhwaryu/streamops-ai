"""Offset arithmetic and opt-in Kafka integration against an isolated local broker."""

import json
import os
import time

import pytest

from streamops.context import ContextStore
from streamops.evaluations import evaluate
from streamops.simulation import SERVICE, Order, Simulation, kafka_ready, partition_lag


@pytest.mark.parametrize(
    ("low", "end", "committed", "expected"),
    [
        (0, 100, 60, 40),
        (30, 100, 20, 70),
        (0, 10, 10, 0),
        (0, 10, None, None),
        (0, None, 4, None),
        (0, 10, -1001, None),
        (0, 10, 11, None),
    ],
)
def test_partition_lag(low, end, committed, expected):
    assert partition_lag(low, end, committed) == expected


def test_invalid_order():
    with pytest.raises(ValueError):
        Order("order-1", 10, 0)


def test_simulation_rejects_remote_broker(tmp_path):
    with pytest.raises(ValueError, match="loopback"):
        Simulation(ContextStore(tmp_path / "context.sqlite"), bootstrap="broker.example:9092")


@pytest.mark.skipif(os.getenv("STREAMOPS_TEST_KAFKA") != "1",
                    reason="Requires opt-in and a dedicated local StreamOps Kafka broker")
def test_real_kafka_lag_and_recovery(tmp_path):
    assert kafka_ready()
    store = ContextStore(tmp_path / "context.sqlite", lag_threshold=25, recovery_threshold=5, consecutive=3)
    simulation = Simulation(store, rate=20, duration=60, normal_delay=0.005, slow_delay=0.2)

    def await_context(predicate):
        deadline = time.monotonic() + 18
        while time.monotonic() < deadline:
            status = simulation.status()
            assert status["error"] is None, status
            context = store.query(SERVICE)
            if predicate(context):
                return context
            time.sleep(0.2)
        pytest.fail(f"Timed out awaiting context: {store.query(SERVICE)}")

    samples = {}
    simulation.start()
    try:
        group = simulation.group_id
        simulation.start()
        assert simulation.group_id == group
        healthy = await_context(lambda context: context["status"] == "healthy")
        simulation.slow()
        degraded = await_context(lambda context: context["incident"] and context["incident"]["status"] == "degraded")
        simulation.restore()
        recovered = await_context(lambda context: context["status"] == "recovered")

        for phase, context in (("healthy", healthy), ("degraded", degraded), ("recovered", recovered)):
            metric = context["latest_metric"]
            assert metric["source"] == "measured"
            assert metric["lag"] == sum(row["end"] - row["committed"] for row in metric["partition_offsets"])
            samples[phase] = {
                key: metric[key] for key in ("timestamp", "lag", "producer_rate", "consumer_rate",
                                             "processing_ms", "partition_offsets")
            }
        assert samples["healthy"]["lag"] <= 5
        assert samples["degraded"]["lag"] >= 25
        assert samples["degraded"]["producer_rate"] > samples["degraded"]["consumer_rate"]
        assert samples["recovered"]["lag"] <= 5
        assert degraded["latest_deployment"]["source"] == "synthetic"
        assert any(e["kind"] == "log" and "delete" in e["message"] for e in degraded["recent_events"])
        assert degraded["incident"]["id"] == recovered["incident"]["id"]
        print("Measured Kafka samples:", json.dumps(samples, sort_keys=True), flush=True)
        evaluation = evaluate(store, store.path, False)
        assert evaluation["mode"] == "offline context comparison"
        assert evaluation["runs_per_variant"] == 0
        pairs = evaluation["experiments"]
        assert all(len(pair) == 2 for pair in pairs.values())
        historical, fresh = pairs["stale_vs_fresh"]
        assert historical["fixture_preview"]["freshness"] == "stale"
        assert fresh["fixture_preview"]["status"] == "recovered"
        summary = {
            name: {case["variant"]: case["input_utf8_bytes"] for case in pair}
            for name, pair in pairs.items()
        }
        print("Offline evaluation bytes:", json.dumps(summary, sort_keys=True), flush=True)
    finally:
        simulation.stop()
    assert not simulation.status()["running"]
    assert not any(simulation.status()[worker] for worker in ("producer", "consumer", "processor", "sampler"))
    store.reset()
    assert store.query(SERVICE)["freshness"] == "missing"
    simulation.start()
    try:
        assert simulation.group_id != group
        await_context(lambda context: context["status"] == "healthy")
    finally:
        simulation.stop()
