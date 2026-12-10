# Build and validation log

## Milestones

- [x] Inspect the local toolchain and project setup.
- [x] Demonstrate real Kafka slowdown and catch-up from committed offsets.
- [x] Materialize operational evidence, freshness, incidents, and bounded investigation jobs.
- [x] Connect read-only context and Confluent MCP, exercise SDK streaming with a mocked model, and validate the offline dashboard.
- [x] Run the offline evaluation, add Quarto documentation, and render the technical report.
- [x] Execute the Docker Compose launch on a host with Docker.
- [ ] Execute the live OpenAI investigation and three model evaluation pairs with an API key.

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
