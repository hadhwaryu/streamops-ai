"""Local dashboard for the synthetic order-processing platform."""

import asyncio
import logging
import os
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
    def __init__(self):
        DB.parent.mkdir(parents=True, exist_ok=True)
        self.store = ContextStore(DB)
        self.simulation = Simulation(self.store)
        self.mode = "offline AI"
        self.live_runs = 0
        self.execution_lock = Lock()
        self.question = QUESTION
        self.progress = deque(maxlen=40)
        self.stop = Event()
        Thread(target=self.process_investigations, name="streamops-inference", daemon=True).start()

    def process_investigations(self):
        while not self.stop.wait(.5):
            with self.execution_lock:
                work = self.store.pending()
                if not work:
                    continue
                trigger, snapshot = work
                self.progress.clear()
                try:
                    if self.mode == "live AI":
                        if self.live_runs >= 8:
                            raise RuntimeError("Live investigation limit reached for this server run")
                        self.live_runs += 1
                        result = asyncio.run(investigate_service(
                            DB, SERVICE, self.question, self.progress.append, snapshot,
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
def runtime():
    return Runtime()


st.set_page_config(page_title="StreamOps AI", layout="wide")
st.title("StreamOps AI")
st.caption("Live operational context for the order-processing consumer")

runtime_state = runtime()
store, simulation = runtime_state.store, runtime_state.simulation
live_ready = os.getenv("STREAMOPS_LIVE") == "1" and bool(os.getenv("OPENAI_API_KEY"))


@st.fragment(run_every="2s")
def dashboard():
    status = simulation.status()
    context = store.query(SERVICE)
    mode = st.radio("Investigation mode", ["offline AI", "live AI"], horizontal=True,
                    disabled=not live_ready, key="investigation_mode")
    runtime_state.mode = mode
    st.caption(f"OpenAI live permission {'configured' if live_ready else 'disabled'} · "
               f"Context MCP via stdio · Confluent MCP "
               f"{'configured' if os.getenv('STREAMOPS_CONFLUENT_MCP') else 'disabled'}")
    st.write({key: status.get(key) for key in ("kafka", "producer", "consumer", "processor", "mode")})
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
            finally:
                runtime_state.execution_lock.release()
        else:
            st.info("An investigation is running. Reset after it finishes.")

    latest = context.get("latest_metric") or {}
    st.subheader("Measured Kafka telemetry")
    values = (("Lag · records", latest.get("lag")),
              ("Producer · records/s", latest.get("producer_rate")),
              ("Consumer · records/s", latest.get("consumer_rate")),
              ("Processing · ms", latest.get("processing_ms")))
    for panel, (label, value) in zip(st.columns(4), values):
        panel.metric(label, f"{value:.1f}" if isinstance(value, (int, float)) else "Unknown")
    st.caption(f"Service {context['status']} · context {context['freshness']} · "
               f"snapshot {datetime.fromtimestamp(context['as_of'], timezone.utc):%H:%M:%S UTC}")
    window = context.get("metric_window") or {}
    samples = window.get("samples", [])
    if samples:
        frame = pd.DataFrame(samples).sort_values("timestamp")
        frame["UTC"] = pd.to_datetime(frame["timestamp"], unit="s", utc=True)
        st.line_chart(frame, x="UTC", y="lag", x_label="UTC", y_label="Lag (records)")
    with st.expander("Synthetic evidence and current context"):
        st.json(context)

    st.subheader("Investigation")
    question = st.text_input("Investigation question", QUESTION, max_chars=500)
    if st.button("Investigate"):
        if runtime_state.execution_lock.acquire(blocking=False):
            try:
                runtime_state.question = question
                if not store.request_investigation(SERVICE):
                    st.info("An investigation is already queued.")
            finally:
                runtime_state.execution_lock.release()
        else:
            st.info("An investigation is running.")
    progress = list(runtime_state.progress.copy())
    for event in progress:
        if event["kind"] != "model_delta":
            st.write(event)
    delta = "".join(event["text"] for event in progress if event["kind"] == "model_delta")
    if delta:
        with st.expander("Streamed model output"):
            st.code(delta, language="json")
    reports = [row for row in store.investigations(SERVICE) if row["result"]]
    if reports:
        newest = max(reports, key=lambda row: row["created_at"])
        st.json(newest["result"])
    else:
        st.caption("No completed investigations.")
    st.subheader("Evaluation results")
    results = Path(".streamops/evaluation.json")
    if results.exists():
        st.json(results.read_text())
    else:
        st.caption("Not evaluated")


dashboard()
