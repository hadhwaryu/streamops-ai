# StreamOps AI

**Kafka incident investigation with evidence-grounded AI**

Python · Kafka · SQLite · OpenAI Agents SDK · MCP · Streamlit

An engineering reference for investigating Kafka consumer lag with changing operational evidence. A fictional order processor falls behind after an injected slowdown. Kafka offsets and measured throughput feed a Python materializer that tracks freshness, opens incidents deterministically, and serves the latest context to an OpenAI agent over MCP.

## Architecture

```mermaid
flowchart LR
  P["Synthetic order producer"] --> K["Kafka"]
  K --> C["Order consumer"]
  K --> M["Telemetry materializer"]
  C --> M
  M --> S[("SQLite context")]
  S --> D["Deterministic incident detection"]
  D --> I["Investigation queue"]
  S --> T["Scoped read-only MCP tools"]
  I --> A["Offline fixture or live agent"]
  T --> A
  A --> U["Streamlit dashboard"]
```

The reference separates measured telemetry and deterministic incident detection from AI interpretation. A report can suggest a cause, but the available evidence does not establish causality by itself.

## Run locally

Use Python 3.12, uv, and Docker Compose. The Python dependencies are pinned in `uv.lock`. Docker runs a single official Apache Kafka 4.4.0 KRaft broker. Streamlit, the simulator, and the inference worker run in one local Python process. MCP servers start on demand over stdio.

```sh
make bootstrap
make start
```

Open [StreamOps AI](http://127.0.0.1:8517). Select **Start simulation**, wait for **Healthy**, then select **Inject slowdown**. The producer keeps sending orders. Watch the lag rise and the anomaly queue an investigation. Select **Restore speed** to observe actual catch-up. **Investigate** queues a manual report. **Reset demonstration** stops the workers and clears their materialized state. Use Ctrl-C in the dashboard terminal, then `make stop` to stop the project broker.

`make doctor` checks the installed tools, Kafka metadata and context MCP. If an isolated Kafka broker is already available on the configured bootstrap address, `make dashboard` starts the app without Compose. Use `make reset` while the dashboard is stopped. Kafka topic retention is bounded and restart uses a new consumer group.

## Investigation modes

- **Offline AI** is the default. Kafka and SQLite are real, and reports are labeled deterministic fixtures. No model request is sent.
- **Live AI** uses the Agents SDK over the Responses API, real local MCP tools, streamed tool/model events, a Pydantic report, and usage accounting. Export `OPENAI_API_KEY` and `STREAMOPS_LIVE=1` in the shell, then select **live AI** in the dashboard. `OPENAI_MODEL` defaults to `gpt-6.2-sol`. The dashboard allows up to eight live investigations per process, each with a five-turn, 60-second limit. Developer tracing and Responses storage are disabled. Synthetic prompts and evidence still go to the configured OpenAI API in live mode.
- **Replay** is a CLI-only fixture for environments without Kafka. `make demo` prints a labeled synthetic context using a separate SQLite file.

### Optional Confluent MCP

Install the pinned upstream package in a dedicated directory using Node.js 22.23.4 or newer. This is optional for the context tools, simulation, and normal tests.

```sh
npm install --prefix "$PWD/.streamops/confluent" --no-audit --no-fund @confluentinc/mcp-confluent@1.6.1
export STREAMOPS_CONFLUENT_MCP="$PWD/.streamops/confluent/node_modules/.bin/mcp-confluent"
make doctor
```

The configuration targets the isolated broker on `127.0.0.1:19092`. It disables upstream telemetry. The server and the app both allowlist topic listing, group listing, group description, and group lag. The application excludes message inspection and mutation capabilities.

## Security and operating boundaries

- Default offline mode needs no API key. Live mode sends synthetic evidence to the configured OpenAI API only when explicitly enabled.
- The dashboard and example Kafka broker are bound to loopback; this is a local demo, not a hardened multi-tenant deployment.
- MCP tools are scoped to read-only operational evidence. Do not connect the demo to a customer or production broker.
- Supply credentials through the shell or local environment, never through committed configuration.
- No automatic remediation or production changes are part of this reference.

## Verification and evaluation

```sh
make test
STREAMOPS_TEST_KAFKA=1 make test
make eval
```

Run the Kafka test with the dedicated broker up and the dashboard simulation stopped. For `make eval`, complete a slowdown and recovery while the producer continues sampling. It records data and deterministic checks for the stale/fresh and raw/curated inputs. Live comparisons require explicit API permission and `make eval-live`. The three pairs use six investigations in total, with up to five model turns for the tool-enabled variant. Model pricing source and validation evidence are in the [architecture guide](index.qmd).

The demonstration models one local service and one order partition. The processor validates telemetry, deduplicates records within bounded history, and reads SQLite in WAL mode. Missing and stale measurements yield unknown health. A synthetic deployment and sample logs are separate from offset-derived measurements. A deployment preceding a slowdown supplies a lead for investigation. It cannot establish cause.

- [Architecture and production trade-offs](index.qmd)
- [Five-minute demonstration](docs/demo.md)
- [Build and validation log](BUILD.md)
