# Build and validation log

## Milestones

- [x] Inspect the local toolchain and project setup.
- [x] Demonstrate real Kafka slowdown and catch-up from committed offsets.
- [x] Materialize operational evidence, freshness, incidents, and bounded investigation jobs.
- [x] Connect read-only context and Confluent MCP, exercise SDK streaming with a mocked model, and validate the offline dashboard.
- [x] Run the offline evaluation, add Quarto documentation, and render the technical report.
- [x] Execute the Docker Compose launch on a host with Docker.
- [x] Execute the live OpenAI investigation and three model evaluation pairs with an API key.

## Verified December 2, 2026 (America/Denver)

| Phase | End offset | Committed offset | Measured lag | Produced records/s | Consumed records/s |
|---|---:|---:|---:|---:|---:|
| Healthy | 76 | 75 | 1 | 18.86 | 19.86 |
| Degraded | 150 | 96 | 54 | 17.89 | 3.97 |
| Recovered | 206 | 206 | 0 | 18.89 | 19.89 |

One Apache Kafka 4.4.0 KRaft broker ran with a temporary isolated JRE and ephemeral data because Docker was unavailable. A second run measured lag of 1, 55, and 1 records. Both runs used actual Kafka offsets. The second run also exercised reset and restart.

- Python 3.12 and the pinned uv environment installed successfully. Docker Compose YAML was parsed and checked for one official Kafka image, KRaft roles, and a loopback host bind.
- Real MCP stdio discovery returned five context tools. Tests verified result bounds, read-only database access, and rejection of a mutation implied by an injection in a synthetic log.
- Confluent MCP 1.6.1 ran on isolated Node.js 22.23.4. Calls to list topics, list consumer groups, describe a group, and read group lag succeeded. An unregistered mutation request was rejected.
- The scripted model used the actual Agents SDK streaming path with the real context MCP subprocess. Live provider execution and model behavior on prompt injection remain unverified.
- Streamlit's local HTTP health endpoint returned `ok`. AppTest verified dashboard startup, control visibility, an offline investigation, and reset.
- The offline raw/curated pair measured 3,288 and 1,801 UTF-8 JSON bytes in the second Kafka run. This is a payload-size comparison. Token usage, model quality, and live latency remain unevaluated. The stale input uses captured degraded evidence and a simulated aging clock when needed. The generic/tool-enabled pair awaits live inference.
- No OpenAI API key was available. Live API usage cost for this build was $0.

Final suite with the real Kafka test enabled: **20 passed in 16.24 seconds**. Routine suite: **19 passed, one Kafka test skipped**. Streamlit stopped on interrupt and released its local port. The seven-page PDF and its five Mermaid diagrams were visually inspected.

## Docker Compose validation

Validated December 2, 2026 (America/Denver) on Apple Silicon with Colima 0.10.3, Docker CLI 29.10.1, and Compose 5.8.0. The isolated `colima-streamops` context uses a dedicated VM and the pinned Apache Kafka 4.4.0 container.

- `DOCKER_CONTEXT=colima-streamops make start` started one healthy broker on host loopback port 19092 and Streamlit on port 8517. The application health endpoint returned `ok`.
- `make doctor` confirmed Kafka metadata and all five operational MCP tools.
- The full test suite against the Compose broker passed 21 tests in 20.12 seconds. Lag rose from 2 to 56 to 1 records. Consumer rates were 19.79, 5.96, and 19.72 records/s while producer rates remained between 18.74 and 18.86 records/s.
- Live OpenAI execution and the three live pairs await the project API key.
- Streamlit stopped on interrupt. The Compose container and network were removed, both local ports were released, and the dedicated Colima VM was stopped.

## Live OpenAI attempt — December 7, 2026 (America/Denver)

The ignored project credential loaded and the Kafka 4.4.0 Compose broker became healthy. The simulation measured lag rising from 2 to 56 records, and the SDK discovered local context MCP tools. The Responses API returned “You have no credits remaining” during the first streamed investigation. It returned no completed report or token usage, so no cost could be calculated from the response. All three live pairs remain pending API credits. The Compose broker and dedicated Colima VM were stopped.

## Standalone publication review

The public export contains synthetic fixtures, application source, the dependency lock, and public documentation. The export excluded local credentials, databases, evaluation artifacts, private drafts and interview notes, generated binary assets, and source-repository history. Gitleaks found no secrets in the export. The pinned Python runtime dependency audit found no known vulnerabilities. Bandit reported no high-severity findings and one reviewed medium-confidence SQL heuristic in the reset method. The interpolated names are four fixed table literals and there is no user input on that path. The demonstration is designed for loopback access.

## Live investigation and evaluation — December 10, 2026 (America/Denver)

Kafka 4.4.0 ran in the dedicated Compose broker. The triggered live investigation measured lag of 1 → 56 → 1 records at phase transitions. The agent then saw lag reach 84 while the slowdown was active. It called four local context MCP tools, streamed output, and returned a structured report that separated the measured throughput deficit from the unconfirmed rollout hypothesis. The paired evaluation used a second captured incident with phase lag of 2 → 54 → 1 records. Both used `gpt-6.2-sol`.

| Case | Input tokens | Cached input tokens | Output tokens | Latency | Estimated USD |
| --- | ---: | ---: | ---: | ---: | ---: |
| Triggered investigation | 15,658 | 11,081 | 1,116 | 18.78 s | $0.021422 |
| Historical | 1,015 | 0 | 824 | 13.31 s | $0.010270 |
| Recovered | 1,138 | 0 | 901 | 12.83 s | $0.011286 |
| Raw | 1,795 | 0 | 1,004 | 14.13 s | $0.013630 |
| Curated | 1,015 | 0 | 936 | 15.42 s | $0.011390 |
| Generic | 360 | 0 | 436 | 7.96 s | $0.005080 |
| Tools | 24,074 | 17,050 | 1,044 | 16.90 s | $0.026193 |

- **Stale vs. fresh.** The historical report treated the supplied evidence as stale and current health as unknown. The fresh report recognized recovery. Both cited IDs from the supplied evidence. The exact-match scorer marked prose such as “Stale; treat the supplied telemetry as historical” as a mismatch.
- **Raw vs. curated.** Curation reduced input tokens from 1,795 to 1,015, about 43.5%. Both reports identified the throughput deficit and cited supplied evidence. The curated run took longer in this single comparison.
- **Generic vs. tool-enabled.** The generic report acknowledged insufficient evidence. The tool-enabled report retrieved fresh context and identified recovery. The automated tool-enabled scorer did not independently verify cited IDs.

Estimated cost for the seven recorded reports plus a 14-token preflight was **$0.099339**, using standard input, cached input and output rates. This subtotal excludes attempts whose usage was not retained, so the provider's billed total may be higher. [OpenAI API pricing](https://developers.openai.com/api/docs/pricing)

The investigation and evaluation completed in separate Python processes. An earlier combined attempt hit a closed event loop when the SDK reused its streaming client. The default five-turn cap also stopped a recovery investigation before it returned a report, so the completed tool-enabled evaluation used a seven-turn cap for that run only. The application defaults were preserved. The broker and VM were stopped after validation.

### Live demo reliability follow-up

Each streamed investigation now creates and closes its own async OpenAI client. The normal run allows seven turns and retains the 60-second timeout. The structured status and freshness fields use the same labels as the evaluator, so narrative wording goes in the explanation fields. All 23 tests passed against Compose Kafka. The post-fix paid run completed the incident and all three pairs in one process using the normal seven-turn limit.


The post-fix run used `gpt-6.2-sol` against Compose Kafka. Measured phase lag was 1 → 104 → 0 records. The incident streamed output and called five read-only context MCP tools. At standard API rates, the provider-reported usage for the seven completed reports cost an estimated **$0.104786**. [OpenAI API pricing](https://developers.openai.com/api/docs/pricing)

| Case | Input tokens | Output tokens | Latency | Estimated USD |
| --- | ---: | ---: | ---: | ---: |
| Triggered investigation | 21,045 | 1,162 | 21.08 s | $0.023675 |
| Historical | 1,097 | 860 | 13.80 s | $0.010794 |
| Recovered | 1,214 | 929 | 14.21 s | $0.011718 |
| Raw | 3,153 | 942 | 13.20 s | $0.015726 |
| Curated | 1,093 | 897 | 13.38 s | $0.011156 |
| Generic | 430 | 400 | 7.85 s | $0.004860 |
| Tools | 24,128 | 1,054 | 18.80 s | $0.026857 |

All six evaluation variants matched their expected status and freshness labels. Raw versus curated used 3,153 versus 1,093 input tokens, a 65.3% reduction in this run. The fresh-context variant had one evidence ID flagged as unsupported by the grader. Tool-enabled evidence IDs remain outside the automated grounding check.
