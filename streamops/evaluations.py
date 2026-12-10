"""Three paired, small-sample evaluations. Live is always explicit."""

import argparse
import asyncio
import json
import time
from datetime import datetime, timezone
from pathlib import Path

from .__main__ import SERVICE, database_path
from .context import ContextStore, FRESHNESS_SECONDS
from .inference import QUESTION, compare, curated, fixture, investigate_service, live_model


def grade(result, evidence, expected_status, expected_freshness):
    report = result["report"]
    ids = set(report["evidence_ids"])
    return {
        "status_matches": report["status"].lower() == expected_status,
        "freshness_matches": report["freshness"].lower() == expected_freshness,
        "evidence_ids_present": bool(ids),
        "unsupported_evidence_ids": sorted(ids - evidence) if evidence is not None else None,
        "human_review": "Pending: diagnostic quality, causal claims and next checks.",
    }


def variants(degraded, recovered, now):
    measurement_time = degraded["latest_metric"]["timestamp"]
    historical_as_of = max(now, measurement_time + FRESHNESS_SECONDS + 1)
    historical = {**degraded, "freshness": "stale", "status": "unknown",
                  "age_seconds": historical_as_of - measurement_time,
                  "evaluated_as_of": historical_as_of}
    historical["simulated_freshness_clock"] = historical_as_of > now
    return {
        "stale_vs_fresh": [
            ("historical", historical, curated(historical)),
            ("recovered", recovered, curated(recovered)),
        ],
        "raw_vs_curated": [
            ("raw", degraded, {key: degraded[key] for key in ("as_of", "freshness", "recent_events")}),
            ("curated", degraded, curated(degraded)),
        ],
        "generic_vs_tool_enabled": [
            ("generic", recovered, None),
            ("tools", recovered, None),
        ],
    }


def evidence_ids(context):
    rows = list(context["recent_events"])
    rows.extend((context.get("metric_window") or {}).get("samples", []))
    rows.extend(context.get("recent_errors", []))
    rows.extend(context.get(key) for key in ("latest_metric", "latest_deployment"))
    return {row["id"] for row in rows if row and "id" in row}


def evaluate(store, db, live):
    if live:
        live_model()
    current = store.query(SERVICE)
    incident = current.get("incident") or {}
    identifier = incident.get("id") or incident.get("incident_id")
    histories = [row["context"] for row in store.investigations(SERVICE)
                 if row.get("trigger_kind") == "anomaly" and row.get("incident_id") == identifier]
    degraded = histories[0] if histories else None
    if current["status"] != "recovered" or current["freshness"] != "fresh" or degraded is None:
        raise RuntimeError("Run a Kafka slowdown through observed recovery, then evaluate while samples are fresh.")
    recordings = {}
    now = time.time()
    if live and now - degraded["latest_metric"]["timestamp"] <= FRESHNESS_SECONDS:
        raise RuntimeError("Wait for the captured degraded sample to age, then rerun while Kafka keeps sampling.")
    for experiment, cases in variants(degraded, current, now).items():
        recordings[experiment] = []
        for name, snapshot, payload in cases:
            case = {"variant": name, "snapshot_timestamp": snapshot["as_of"],
                    "input_utf8_bytes": len(json.dumps(payload, separators=(",", ":")).encode())
                    if payload is not None else None}
            if name == "historical":
                case["evaluated_as_of"] = snapshot["evaluated_as_of"]
                case["simulated_freshness_clock"] = snapshot["simulated_freshness_clock"]
            if live:
                result = (asyncio.run(investigate_service(db, SERVICE, QUESTION))
                          if name == "tools" else compare(QUESTION, payload))
                observed = store.query(SERVICE) if name == "tools" else snapshot
                known = evidence_ids(observed) if name != "generic" else set()
                if name == "tools":
                    known = None  # Tool results can include data outside the captured window.
                expected = ("unknown", "missing") if name == "generic" else (
                    observed["status"], observed["freshness"])
                case.update(result=result, checks=grade(result, known, *expected))
            elif name not in {"generic", "tools"}:
                case["fixture_preview"] = fixture(snapshot)["report"]
            recordings[experiment].append(case)
    return {"mode": "live model" if live else "offline context comparison",
            "timestamp": datetime.now(timezone.utc).isoformat(), "runs_per_variant": int(live),
            "experiments": recordings}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--live", action="store_true")
    args = parser.parse_args()
    db = database_path()
    try:
        results = evaluate(ContextStore(db), db, args.live)
    except RuntimeError as error:
        parser.exit(2, f"{error}\n")
    output = Path(".streamops/evaluation.json")
    output.parent.mkdir(exist_ok=True)
    output.write_text(json.dumps(results, indent=2))
    print(output)


if __name__ == "__main__":
    main()
