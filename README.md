# StreamOps AI

![StreamOps AI banner showing an illustrative Kafka lag trace from healthy through slowdown and recovery](docs/assets/streamops-banner.svg)

**Investigate a Kafka slowdown using the operational evidence available right now.**

[Quickstart](#quickstart) · [Dashboard walkthrough](#dashboard-walkthrough) · [Architecture](#architecture) · [Measured results](#measured-results) · [Evaluation](#evaluation) · [Demo guide](docs/demo.md)

StreamOps is an independent engineering reference for **real-time context engineering**. Slow a fictional order processor while the producer keeps sending orders. Watch measured Kafka lag rise, see the deterministic detector open an investigation, then restore consumer speed and watch the evidence change as the group catches up.

## Quickstart

**Requires** Python 3.12, [uv](https://docs.astral.sh/uv/), and Docker with Compose. The default offline AI mode runs with real Kafka and needs no API key.

```sh
git clone https://github.com/hadhwaryu/streamops-ai.git
cd streamops-ai
make bootstrap
make start
```

Open [the local dashboard](http://127.0.0.1:8517) and follow the incident.

| Control | What to watch |
| --- | --- |
| **Start simulation** | Wait for healthy context and a low consumer backlog. |
| **Inject slowdown** | Producer throughput holds while committed offsets fall behind and the detector queues an investigation. |
| **Restore speed** | The consumer catches up and the service moves to recovered. |
| **Investigate** | Request a fresh report at any point in the scenario. |
| **Reset demonstration** | Stop the simulation and clear its local context. |

Press **Ctrl-C** in the dashboard terminal, then run `make stop` to shut down the broker. The [five-minute demo guide](docs/demo.md) walks through a complete run.

## Play the architecture walkthrough

[![Full Archify runtime diagram. Healthy at 1 record of Kafka lag, slowed at 104 with a queued investigation and read-only MCP calls, then recovered at 0.](docs/assets/streamops-runtime.gif)](https://hadhwaryu.github.io/streamops-ai/)

[Open the interactive Archify walkthrough](https://hadhwaryu.github.io/streamops-ai/) and select **Story** to play the incident. Click a component to see its role and source links at commit `8523130`. The animation highlights the active path across the full runtime graph from healthy to slowed to recovered. Kafka lag values come from the recorded run in the [build log](BUILD.md).

## Dashboard walkthrough

- **Incident** shows measured consumer lag and producer/consumer throughput. Watch the investigation move from queued to report ready and inspect evidence, hypotheses, and recommended checks.
- **Evaluation** compares the context sizes, token usage, latency, and estimates recorded by the evaluation commands.
- **How it works** traces the evidence from Kafka offsets through SQLite and read-only MCP to the report.

## Architecture

The dashboard combines measured Kafka state with the investigation report. The context processor and its read-only MCP interface give the investigation a view of the same incident state.

```mermaid
flowchart LR
    A["Order producer and consumer"] <--> B["Kafka"]
    B --> C["Python context processor"]
    C --> D[("SQLite materialized context")]
    D --> E["Read-only Context MCP"]
    B -.-> F["Optional Confluent MCP"]
    E --> G["OpenAI investigation agent"]
    F -.-> G
    D --> H["Streamlit dashboard"]
    G --> H

    classDef input fill:#dbeafe,stroke:#2563eb,color:#172554
    class A,B input
    classDef process fill:#ccfbf1,stroke:#0f766e,color:#134e4a
    class C,D,E,F,G process
    classDef result fill:#f3e8ff,stroke:#7e22ce,color:#3b0764
    class H result
```

- **Measure.** Calculate lag from partition end offsets and committed offsets. Deployments and application logs are clearly labeled synthetic evidence.
- **Materialize.** Maintain fresh service state and a bounded timeline in SQLite. Sustained lag opens an incident, and recovery uses a lower threshold. Missing or stale measurements produce unknown health.
- **Investigate.** Use bounded, read-only MCP tool calls to retrieve evidence and generate a structured report. Deployment timing supplies a lead for investigation. Causal confirmation requires further evidence.

The [architecture guide](index.qmd) covers event flow, freshness, security boundaries, and production trade-offs.

## Measured results

This run used the official `apache/kafka:4.4.0` Compose image on Colima.

| Phase | Consumer lag | Producer throughput | Consumer throughput |
| --- | ---: | ---: | ---: |
| Healthy | 2 records | 18.80 records/s | 19.79 records/s |
| Slowed | 56 records | 18.86 records/s | 5.96 records/s |
| Recovered | 1 record | 18.74 records/s | 19.72 records/s |

![Measured consumer lag by phase: healthy 2 records, slowed 56 records, recovered 1 record](docs/assets/measured-lag.svg)

**21 tests passed** against the containerized broker, including the real Kafka slowdown and recovery. A subsequent live run returned a structured report after four read-only MCP calls. In one evaluation, curated context used 43.5% fewer input tokens than raw context. [Build and validation log](BUILD.md)

## Investigation modes

| Mode | Operational data | Report |
| --- | --- | --- |
| **Offline AI** · default | Real Kafka and SQLite context | Labeled deterministic fixture |
| **Live AI** · opt-in | Real Kafka and local MCP evidence | Streamed OpenAI investigation with structured output and token usage |
| **Replay** · `make demo` | Labeled synthetic context in a separate SQLite file | CLI context preview |

For live mode, set `OPENAI_API_KEY` in your shell without sharing or committing it, export `STREAMOPS_LIVE=1`, restart the dashboard, and select **live AI**. Set `OPENAI_MODEL` to override the default `gpt-6.2-sol`. The dashboard limits each process to eight live investigations and caps each run at seven agent turns and 60 seconds. Developer tracing and Responses storage are disabled. Live mode sends synthetic prompts and evidence to OpenAI.

<details>
<summary>Optional Confluent MCP setup</summary>

Use Node.js 22.23.4 or newer and the pinned upstream package.

```sh
npm install --prefix "$PWD/.streamops/confluent" --no-audit --no-fund @confluentinc/mcp-confluent@1.6.1
export STREAMOPS_CONFLUENT_MCP="$PWD/.streamops/confluent/node_modules/.bin/mcp-confluent"
make doctor
```

The server targets the loopback broker at `127.0.0.1:19092`, disables upstream telemetry, and exposes four allowlisted read-only topic and group inspection tools.

</details>

## Security and operating boundaries

- Kafka and the dashboard bind to loopback. Use the demo with its isolated broker and synthetic data.
- MCP exposes bounded, read-only operational evidence. Remediation stays with the operator.
- Live mode sends synthetic evidence to OpenAI only when explicitly enabled. Keep API credentials in your local environment.
- The release checks scan Git history for secrets, audit the pinned runtime dependencies across platforms, and test the offline and Kafka-backed paths.

## Evaluation

| Comparison | What it tests |
| --- | --- |
| **Stale vs. fresh** | Can the investigation distinguish historical degradation from observed recovery? |
| **Raw vs. curated** | How does context curation affect payload size, grounding, and live token usage? |
| **Generic vs. tool-enabled** | What changes when the agent can retrieve current operational evidence? |

With a recovered simulation still sampling, run `make eval` for offline context comparisons or `make eval-live` for the six opt-in model investigations. The offline payload results and current validation status are in the [build log](BUILD.md).

| Command | Purpose |
| --- | --- |
| `make doctor` | Check local tooling, broker metadata, and context MCP. |
| `make test` | Run the routine suite without API credentials. |
| `STREAMOPS_TEST_KAFKA=1 make test` | Run the real Kafka test with the broker up and dashboard simulation stopped. |
| `make dashboard` | Start the dashboard against an existing local broker. |
| `make reset` | Clear the demo database while the dashboard is stopped. |
