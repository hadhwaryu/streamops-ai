"""Local dashboard for the synthetic order-processing platform."""

import asyncio
import json
import logging
import os
import time
from collections import deque
from datetime import datetime, timezone
from pathlib import Path
from threading import Event, Lock, Thread

import pandas as pd
import streamlit as st

from streamops.context import ContextStore
from streamops.inference import QUESTION, fixture, investigate_service
from streamops.simulation import Simulation

SERVICE = "order-processor"
DB = Path(os.getenv("STREAMOPS_DB", ".streamops/context.sqlite")).resolve()
log = logging.getLogger(__name__)


class Runtime:
    def __init__(self, db_path):
        self.db_path = db_path
        db_path.parent.mkdir(parents=True, exist_ok=True)
        self.store = ContextStore(db_path)
        self.simulation = Simulation(self.store)
        self.mode = "offline AI"
        self.live_runs = 0
        self.execution_lock = Lock()
        self.question = QUESTION
        self.progress = deque(maxlen=40)
        self.tool_activity = deque(maxlen=16)
        self.active_trigger = None
        self.stop = Event()
        Thread(target=self.process_investigations, name="streamops-inference", daemon=True).start()

    def record_event(self, event):
        if event["kind"] == "tool_result":
            self.tool_activity.append(event)
        elif event["kind"] == "model_delta":
            self.progress.append(event)

    def process_investigations(self):
        while not self.stop.wait(.5):
            with self.execution_lock:
                work = self.store.pending()
                if not work:
                    continue
                trigger, snapshot = work
                self.progress.clear()
                self.tool_activity.clear()
                self.active_trigger = trigger
                try:
                    if self.mode == "live AI":
                        if self.live_runs >= 8:
                            raise RuntimeError("Live investigation limit reached for this server run")
                        self.live_runs += 1
                        result = asyncio.run(investigate_service(
                            self.db_path, SERVICE, self.question, self.record_event, snapshot,
                        ))
                    else:
                        result = fixture(self.store.query(SERVICE))
                except Exception as error:
                    log.exception("Investigation failed trigger=%s", trigger)
                    result = {"mode": self.mode, "error": type(error).__name__,
                              "detail": str(error)[:300] if isinstance(error, RuntimeError) else "See server log."}
                self.store.complete(trigger, result)
                self.question = QUESTION
                log.info("investigation trigger=%s mode=%s", trigger, result["mode"])


@st.cache_resource
def runtime(db_path):
    return Runtime(db_path)


st.set_page_config(page_title="StreamOps AI", layout="wide")
st.title("StreamOps AI")
st.caption("Live operational context for the order-processing consumer")

runtime_state = runtime(DB)
store, simulation = runtime_state.store, runtime_state.simulation
live_ready = os.getenv("STREAMOPS_LIVE") == "1" and bool(os.getenv("OPENAI_API_KEY"))


@st.fragment(run_every="2s")
def dashboard():
    status = simulation.status()
    context = store.query(SERVICE)
    mode = st.radio("Investigation mode", ["offline AI", "live AI"], horizontal=True,
                    disabled=not live_ready, key="investigation_mode")
    runtime_state.mode = mode
    st.caption(
        "Live AI is available." if live_ready else "Offline AI uses real Kafka measurements and fixture reports."
    )
    with st.expander("System status"):
        st.write({key: status.get(key) for key in ("kafka", "producer", "consumer", "processor", "mode")})
        st.caption(f"Context MCP via stdio · Confluent MCP "
                   f"{'configured' if os.getenv('STREAMOPS_CONFLUENT_MCP') else 'disabled'}")
    if status.get("error"):
        st.error(status["error"])

    controls = st.columns(4)
    if controls[0].button("Start simulation", disabled=status["running"]):
        try:
            simulation.start()
        except Exception as error:
            st.error(str(error))
    if controls[1].button("Inject slowdown", disabled=not status["running"]):
        simulation.slow()
    if controls[2].button("Restore speed", disabled=not status["running"]):
        simulation.restore()
    if controls[3].button("Reset demonstration"):
        if runtime_state.execution_lock.acquire(blocking=False):
            try:
                simulation.stop()
                store.reset()
                runtime_state.progress.clear()
                runtime_state.tool_activity.clear()
                runtime_state.active_trigger = None
            finally:
                runtime_state.execution_lock.release()
        else:
            st.info("An investigation is running. Reset after it finishes.")

    incident, evaluation, architecture = st.tabs(["Incident", "Evaluation", "How it works"])
    with evaluation:
        show_evaluation()
    with architecture:
        show_architecture()
    with incident:
        show_incident(context)


def show_incident(context):
    latest = context.get("latest_metric") or {}
    health = context["status"].replace("_", " ").title()
    freshness = context["freshness"].title()
    st.subheader("Measured Kafka telemetry")
    st.caption(f"{health} · {freshness} context · "
               f"{datetime.fromtimestamp(context['as_of'], timezone.utc):%H:%M:%S UTC}")
    values = (("Consumer lag", latest.get("lag"), "records"),
              ("Producer rate", latest.get("producer_rate"), "records/s"),
              ("Consumer rate", latest.get("consumer_rate"), "records/s"),
              ("Processing time", latest.get("processing_ms"), "ms"))
    for panel, (label, value, unit) in zip(st.columns(4), values):
        panel.metric(label, f"{value:.1f} {unit}" if isinstance(value, (int, float)) else "Unknown",
                     border=True)
    samples = (context.get("metric_window") or {}).get("samples", [])
    if samples:
        frame = pd.DataFrame(samples).sort_values("timestamp")
        frame["Time (UTC)"] = pd.to_datetime(frame["timestamp"], unit="s", utc=True)
        lag, throughput = st.columns(2)
        with lag:
            st.markdown("**Consumer backlog**")
            st.line_chart(frame, x="Time (UTC)", y="lag", y_label="Unprocessed records",
                          color="#d17e2c", height=240)
        with throughput:
            st.markdown("**Orders arriving and processed**")
            rates = frame.rename(columns={"producer_rate": "Produced", "consumer_rate": "Consumed"})
            st.line_chart(rates, x="Time (UTC)", y=["Produced", "Consumed"], y_label="Records/s",
                          color=["#2563eb", "#0e8f76"], height=240)
    else:
        st.info("Start the simulation, then inject a slowdown to see the backlog and throughput diverge.")
    with st.expander("Evidence and raw context"):
        deployment = context.get("latest_deployment")
        if deployment is not None:
            st.caption("Latest synthetic deployment")
            st.text(deployment.get("version", "Unknown"))
        st.json(context)

    show_investigation()


def show_investigation():
    st.subheader("Investigation")
    question, action = st.columns([4, 1], vertical_alignment="bottom")
    with question:
        prompt = st.text_input("Investigation question", QUESTION, max_chars=500)
    if action.button("Investigate", type="primary", width="stretch"):
        if runtime_state.execution_lock.acquire(blocking=False):
            try:
                runtime_state.question = prompt
                if not store.request_investigation(SERVICE):
                    st.info("An investigation is already queued.")
            finally:
                runtime_state.execution_lock.release()
        else:
            st.info("An investigation is running.")

    runs = store.investigations(SERVICE, limit=1)
    if not runs:
        st.info("Ready for evidence. Inject a sustained slowdown or select Investigate.")
        return
    run = runs[0]
    result = run["result"]
    report = result.get("report") if result else None
    is_current_run = runtime_state.active_trigger == run["trigger_id"]
    progress = runtime_state.progress.copy() if is_current_run else ()
    usage = (result.get("usage") or {}) if result else {}
    events = usage.get("events") or (runtime_state.tool_activity.copy() if is_current_run else ())
    source = "Anomaly detected" if run["trigger_kind"] == "anomaly" else "Manual request"
    run_time = datetime.fromtimestamp(run["created_at"], timezone.utc).strftime("%H:%M:%S UTC")

    report_panel, activity_panel = st.columns([3, 2], gap="large")
    with report_panel:
        if result is None:
            seconds = int(max(0, time.time() - run["created_at"]))
            phase = "Writing report" if progress else "Gathering evidence"
            st.status(f"{phase if is_current_run else 'Queued'} · {seconds}s", state="running", expanded=False)
        elif report is None:
            st.error(f"Investigation failed ({result.get('error', 'unknown error')}).")
        else:
            with st.container(border=True):
                st.caption(f"Report ready · {result['mode']} · {source} · {run_time}")
                st.text(report["summary"])
                facts, hypotheses, checks = st.tabs(["Evidence", "Hypotheses", "Next checks"])
                for tab, heading, key in ((facts, "Observed facts", "observed_facts"),
                                          (hypotheses, "Hypotheses to verify", "hypotheses"),
                                          (checks, "Recommended checks", "next_checks")):
                    with tab:
                        st.subheader(heading)
                        for item in report.get(key) or ["No items in this report."]:
                            st.text(f"• {item}")
    with activity_panel:
        with st.container(border=True):
            st.subheader("Run activity")
            st.caption(f"{source} · queued {run_time}")
            tool_rows = [{
                "Evidence request": event["tool"],
                "Duration (ms)": event.get("latency_ms"),
                "Result (bytes)": event.get("result_bytes"),
            } for event in events if event["kind"] == "tool_result"]
            if tool_rows:
                st.dataframe(tool_rows, hide_index=True, width="stretch")
            elif result and result.get("mode") == "offline fixture":
                st.caption("Offline fixture · reads materialized context without model tool calls.")
            else:
                st.caption("Completed evidence requests will appear here.")
            elapsed = usage.get("latency_ms")
            if elapsed is not None:
                st.metric("Total run time", f"{elapsed / 1000:.1f} s")
            evidence = report.get("evidence_ids", []) if report else []
            if evidence:
                with st.expander(f"Evidence references ({len(evidence)})"):
                    for identifier in evidence:
                        st.text(identifier)

    delta = "".join(event["text"] for event in progress)
    if delta or result:
        with st.expander("Technical details"):
            if delta:
                st.code(delta, language="json")
            if result:
                st.json(result)


def show_evaluation():
    st.subheader("Compare investigation inputs")
    st.caption("Use a saved evaluation to compare freshness, context size, and access to evidence.")
    results = Path(".streamops/evaluation.json")
    try:
        evaluation = json.loads(results.read_text())
    except (OSError, ValueError):
        st.info("Run make eval during a recovered simulation to generate evaluation results.")
        return

    labels = {
        "stale_vs_fresh": "Stale vs. fresh context",
        "raw_vs_curated": "Raw vs. curated evidence",
        "generic_vs_tool_enabled": "Generic vs. tool-enabled",
    }
    rows = []
    for name, cases in evaluation.get("experiments", {}).items():
        for case in cases:
            result = case.get("result", {})
            usage = result.get("usage") or {}
            rows.append({
                "Comparison": labels.get(name, name),
                "Variant": case["variant"].title(),
                "Input tokens": usage.get("input_tokens"),
                "Input bytes": case.get("input_utf8_bytes"),
                "Latency (s)": usage["latency_ms"] / 1000 if usage.get("latency_ms") is not None else None,
                "Estimated cost ($)": usage.get("estimated_cost_usd"),
            })
    st.caption(f"Saved run · {evaluation.get('mode', 'unknown mode')}")
    frame = pd.DataFrame(rows)
    if not frame.empty:
        context_sizes = frame[frame["Comparison"] == labels["raw_vs_curated"]]
        measure = "Input tokens" if context_sizes["Input tokens"].notna().any() else "Input bytes"
        context_sizes = context_sizes.dropna(subset=[measure])
        if not context_sizes.empty:
            st.bar_chart(context_sizes, x="Variant", y=measure, color="#0e8f76", height=220)
        st.dataframe(frame, hide_index=True, width="stretch")
    with st.expander("Full evaluation reports"):
        st.json(evaluation)


def show_architecture():
    st.subheader("From Kafka offsets to an investigation")
    st.graphviz_chart(
        '''digraph {
          rankdir=LR;
          graph [bgcolor="transparent"];
          node [shape=box, style="rounded,filled", fillcolor="#eaf4f3", color="#5f8781", fontcolor="#12302e", fontname="Helvetica"];
          edge [color="#57847d", arrowsize=0.7];
          "Kafka offsets" -> "SQLite context" -> "Read-only MCP" -> "Investigation";
        }''',
        width="stretch",
        alt="Kafka offsets flow into SQLite context, then through read-only MCP to the investigation.",
    )
    st.markdown("""
1. **Measure.** Kafka end and committed offsets show how far the consumer is behind.
2. **Detect.** Sustained lag opens an incident in the materialized SQLite context.
3. **Investigate.** The live agent reads current evidence through MCP and gives engineers next checks.
""")
    st.caption("Deployments and application logs are synthetic. Lag and throughput come from the running broker.")


dashboard()
