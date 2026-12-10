# Five-minute StreamOps demonstration

From the project directory, run `make bootstrap`, then `make start` and open the dashboard. Run one full slowdown and recovery before presenting. In another shell, run `make doctor` to check the broker and context MCP. Choose **offline AI** to run Kafka with a labeled fixture. Enable **live AI** by starting the dashboard with both `STREAMOPS_LIVE=1` and a valid `OPENAI_API_KEY` in its environment. [Local dashboard](http://127.0.0.1:8517)

| Minute | Show | Narrate |
|---|---|---|
| 1 | The architecture diagram and system status | Kafka records what happened. SQLite maintains the operational view. The agent asks local MCP tools for evidence. |
| 2 | **Start simulation**, then **Inject slowdown** | The producer continues publishing while the consumer slows down. Point to end and committed offsets, measured lag and throughput, and the synthetic deployment marker. |
| 3 | Automatic investigation or **Investigate** | Show the evidence timestamp, run mode, actual tool events, and the structured report. Explain what the measurements establish and which statements are hypotheses. |
| 4 | **Restore speed**, then wait for recovery | Show the measured backlog shrinking. Compare the degraded evidence with a new investigation. Historical evidence describes the old incident. |
| 5 | `make eval` after recovery, with the simulation running | Explain what each comparison measures. Label fixture-based or unrun cases. Show observed input and output tokens, duration, and estimates where available. |

## Run without the dashboard

- `make demo` prints a labeled replay snapshot and runs without a broker or API key.
- With Kafka running, `STREAMOPS_TEST_KAFKA=1 .venv/bin/python -m pytest -qs tests/test_simulation.py` runs the measured slowdown and recovery from the terminal.
- After the dashboard simulation recovers, keep it sampling. Run `make eval-live` with the live environment enabled once the degraded snapshot is more than 15 seconds old. The dashboard reads the results from `.streamops/evaluation.json`.

Use this question for the live walk-through:

> Why is the order-processing consumer falling behind, and what should engineers investigate next?

## Fallbacks

- **Kafka available, OpenAI unavailable.** Keep **offline AI** selected. Explain which report text is fixture-generated and point to the live offset measurements.
- **Kafka unavailable.** Run `make demo` for a replay-only presentation. Explain that replay checks context behavior and that Kafka measurements require a running broker.
- **Investigation exceeds the presentation window.** Show tool or run events that have actually arrived, then discuss a pre-recorded report with the time, model, and mode visible.

Use **Reset demonstration** before recording another run. At the end, stop Streamlit with Ctrl+C and run `make stop` to stop the project broker.
