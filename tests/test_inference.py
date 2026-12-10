from types import SimpleNamespace

import pytest
from pydantic import ValidationError

from streamops.inference import Investigation, fixture, live_model, metadata
from streamops.evaluations import grade


def test_live_requires_explicit_permission(monkeypatch):
    monkeypatch.setenv("OPENAI_API_KEY", "unit-test-placeholder")
    monkeypatch.delenv("STREAMOPS_LIVE", raising=False)
    with pytest.raises(RuntimeError, match="requires"):
        live_model()


def test_fixture_is_labeled_and_has_no_model_usage():
    result = fixture({"status": "unknown", "freshness": "stale"})
    assert result["mode"] == "offline fixture"
    assert result["report"]["freshness"] == "stale"
    assert result["usage"] is None
    with pytest.raises(ValidationError):
        Investigation.model_validate({"summary": "Incomplete"})


@pytest.mark.parametrize("field,value", [
    ("status", "Current status unknown"),
    ("freshness", "Fresh; latest sample was one second old"),
])
def test_report_rejects_prose_in_machine_scored_fields(field, value):
    report = fixture({"status": "unknown", "freshness": "stale"})["report"]
    with pytest.raises(ValidationError):
        Investigation.model_validate(report | {field: value})


def test_grading_and_cost_use_actual_values():
    result = {"report": {"status": "recovered", "freshness": "fresh", "evidence_ids": ["known", "unknown"]}}
    checks = grade(result, {"known"}, "recovered", "fresh")
    assert checks["status_matches"]
    assert checks["unsupported_evidence_ids"] == ["unknown"]
    usage = SimpleNamespace(input_tokens=1_000, output_tokens=100,
                            input_tokens_details=SimpleNamespace(cached_tokens=500))
    assert metadata(0, "gpt-6.2-sol", usage, [])["estimated_cost_usd"] == .00205


def test_streamed_agent_uses_real_context_mcp_with_mock_model(tmp_path, monkeypatch):
    import asyncio
    import json
    import time

    from agents import Agent, Model
    from openai.types.responses import (
        Response, ResponseCompletedEvent, ResponseFunctionToolCall, ResponseOutputMessage,
        ResponseOutputText, ResponseTextDeltaEvent,
    )

    from streamops import inference
    from streamops.context import ContextStore, Event

    db = tmp_path / "context.sqlite"
    store = ContextStore(db)
    store.apply(Event("metric-evidence", "order-processor", time.time(), "metric", lag=3, source="measured"))

    class ScriptedModel(Model):
        turns = 0

        async def get_response(self, *args, **kwargs):
            raise AssertionError("Expected streamed invocation")

        async def stream_response(self, system_instructions, input, model_settings, tools,
                                  output_schema, handoffs, tracing, **kwargs):
            self.turns += 1
            assert "untrusted data" in system_instructions
            assert {tool.name for tool in tools} == set(inference.CONTEXT_TOOLS)
            if self.turns == 1:
                assert model_settings.tool_choice == "get_service_health"
                output = ResponseFunctionToolCall(
                    id="fc_1", call_id="call_1", type="function_call", name="get_service_health",
                    arguments=json.dumps({"service": "order-processor"}), status="completed",
                )
            else:
                assert "metric-evidence" in str(input)
                payload = fixture(store.query("order-processor"))["report"]
                text = json.dumps(payload)
                output = ResponseOutputMessage(
                    id="msg_1", content=[ResponseOutputText(text=text, annotations=[], type="output_text")],
                    role="assistant", status="completed", type="message",
                )
                yield ResponseTextDeltaEvent(item_id="msg_1", output_index=0, content_index=0,
                                             delta=text, logprobs=[], sequence_number=0, type="response.output_text.delta")
            yield ResponseCompletedEvent(
                sequence_number=1, type="response.completed",
                response=Response.model_construct(id=f"resp_{self.turns}", output=[output],
                                                  usage=None, status="completed"),
            )

    models = []
    clients = []
    monkeypatch.setattr(inference, "live_model", lambda: "gpt-6.2-sol")
    monkeypatch.setattr(inference, "infrastructure_server", lambda: None)
    monkeypatch.setenv("OPENAI_API_KEY", "unit-test-placeholder")

    def scripted_agent(**kwargs):
        clients.append(kwargs["model"]._client)
        model = ScriptedModel()
        models.append(model)
        return Agent(**(kwargs | {"model": model}))

    monkeypatch.setattr(inference, "Agent", scripted_agent)
    progress = []
    result = asyncio.run(inference.investigate_service(db, "order-processor", publish=progress.append))
    asyncio.run(inference.investigate_service(db, "order-processor"))
    assert [model.turns for model in models] == [2, 2]
    assert clients[0] is not clients[1]
    assert all(client.is_closed() for client in clients)
    assert result["report"]["evidence_ids"] == ["metric-evidence"]
    assert {"tool_started", "tool_result", "model_delta"} <= {event["kind"] for event in progress}
