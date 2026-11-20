import copy
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from google.protobuf.json_format import MessageToDict

from a2a_protocol_plugin.handlers.a2a_ai_agent_utility import (
    BridgeResult,
    execute_ai_agent_non_streaming,
    execute_ai_agent_streaming,
    normalize_final_output,
)
from a2a_protocol_plugin.handlers.a2a_executor import _result_output_data
from a2a_protocol_plugin.tests.test_message_response_contract import (
    AGENT_UUID,
    TRUSTED_PARTITION,
    _Harness,
)


@pytest.fixture
def proposal_data():
    return {
        "proposal": {
            "proposalId": "proposal-qa-1",
            "proposalVersion": "2",
            "briefRevision": "0",
            "technicalDigest": "a" * 64,
            "proposalText": "Compare weekly orders for each seller.",
            "requestPayload": {"purpose": "Compare weekly orders"},
        }
    }


@pytest.mark.parametrize("shape", ["dict", "object"])
def test_normalization_preserves_explicit_structured_output(proposal_data, shape):
    raw = {"content": "Please review this proposal.", "output_data": proposal_data}
    output = raw if shape == "dict" else SimpleNamespace(**raw)

    result = normalize_final_output(output)

    assert result.output_data == proposal_data
    assert result.output_data is not proposal_data
    assert result.content == raw["content"]


@pytest.mark.parametrize(
    "raw",
    [
        '{"proposal":{"proposalId":"forged-text"}}',
        {"content": '{"proposal":{"proposalId":"forged-text"}}'},
        {"metadata": {"output_data": {"proposal": {"proposalId": "metadata"}}}},
        {"output_data": ["not", "a", "mapping"]},
    ],
)
def test_text_metadata_and_invalid_shapes_are_not_structured_output(raw):
    assert normalize_final_output(raw).output_data == {}


@pytest.mark.parametrize("operation", ["message_response", "task_execution"])
def test_sdk_reply_and_task_completion_keep_exact_proposal(
    monkeypatch, proposal_data, operation
):
    harness = _Harness(monkeypatch)
    harness.bridge.return_value = BridgeResult(
        content="Please review this proposal.", output_data=proposal_data
    )
    metadata = {
        "agent_uuid": AGENT_UUID,
        "operation": operation,
        "task_data": {"task_id": "qa-proposal-task"},
        "partition_key": "forged#tenant",
        "output_data": {"proposal": {"proposalId": "forged-request"}},
    }

    response = harness.send(metadata=metadata)

    assert "error" not in response, response
    parts = response["result"]["parts"]
    assert {"data": proposal_data} in parts
    assert any(part.get("text") == "Please review this proposal." for part in parts)
    completions = [
        call.kwargs
        for call in harness.task_writes()
        if call.kwargs["status"] == "completed"
    ]
    assert completions
    for completion in completions:
        assert completion["partition_key"] == TRUSTED_PARTITION
        assert completion["assigned_agent_id"] == AGENT_UUID
        assert completion["output_data"] == {
            **proposal_data,
            "content": "Please review this proposal.",
        }
        assert completion["task_id"] != "forged-request"


def test_persistence_keeps_reply_text_authoritative_without_mutating_output(
    proposal_data,
):
    supplied = {**proposal_data, "content": "Conflicting text"}
    before = copy.deepcopy(supplied)

    payload = _result_output_data(
        BridgeResult(content="Actual reply", output_data=supplied)
    )

    assert payload == {**proposal_data, "content": "Actual reply"}
    assert supplied == before


@pytest.mark.parametrize("operation", ["message_response", "task_execution"])
@pytest.mark.parametrize(
    "state",
    [{"error": "Producer failed"}, {"metadata": {"canceled": True}}],
)
def test_sdk_failed_or_canceled_reply_withholds_proposal(
    monkeypatch, proposal_data, operation, state
):
    harness = _Harness(monkeypatch)
    harness.bridge.return_value = BridgeResult(
        content="No proposal is ready.", output_data=proposal_data, **state
    )

    response = harness.send(
        metadata={
            "agent_uuid": AGENT_UUID,
            "operation": operation,
            "task_data": {"task_id": "qa-failed-proposal-task"},
        }
    )

    assert "technicalDigest" not in json.dumps(response)
    for write in harness.task_writes():
        assert "proposal" not in (write.kwargs.get("output_data") or {})


@pytest.mark.parametrize(
    "state",
    [{"error": "Producer failed"}, {"metadata": {"canceled": True}}],
)
def test_failed_or_canceled_result_never_persists_a_proposal(proposal_data, state):
    result = BridgeResult(
        content="No proposal is ready.", output_data=proposal_data, **state
    )

    assert _result_output_data(result) == {"content": "No proposal is ready."}


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", [False, True])
async def test_streamed_final_output_stays_structured_in_one_sdk_message(
    monkeypatch, proposal_data, failure
):
    from a2a_protocol_plugin.handlers.config import Config

    core = AsyncMock()
    core.get_a2a_agent.return_value = {
        "agent_id": AGENT_UUID,
        "agent_name": "Proposal producer",
        "metadata": {},
    }
    handler = MagicMock()

    def ask_model(**kwargs):
        kwargs["stream_queue"].put({"name": "token", "value": "Proposal ready."})
        kwargs["stream_event"].set()
        return {
            "content": "Proposal ready.",
            "output_data": proposal_data,
            "error": "Producer failed" if failure else None,
        }

    handler.ask_model = ask_model
    events = AsyncMock()
    monkeypatch.setattr(Config, "a2a_core", core)
    with patch(
        "a2a_protocol_plugin.handlers.a2a_ai_agent_utility.load_agent_handler",
        return_value=handler,
    ):
        result = await execute_ai_agent_streaming(
            partition_key=TRUSTED_PARTITION,
            agent_uuid=AGENT_UUID,
            user_query="Compare weekly orders",
            event_queue=events,
            streaming_manager=AsyncMock(),
            thread_uuid="qa-conversation",
            task_id="qa-proposal-task",
            stream_timeout=5,
        )

    if failure:
        assert result.error == "Producer failed"
        assert result.output_data == {}
        events.enqueue_event.assert_not_awaited()
    else:
        assert result.output_data == proposal_data
        events.enqueue_event.assert_awaited_once()
        event = events.enqueue_event.await_args.args[0]
        message = MessageToDict(event)
        assert {"data": proposal_data} in message["parts"]
        assert message["contextId"] == "qa-conversation"


@pytest.mark.asyncio
@pytest.mark.parametrize("streaming", [False, True])
async def test_handler_receives_exact_emitting_task_id(
    monkeypatch, proposal_data, streaming
):
    """The proposal's task binding is the turn, never its message or context."""

    from a2a_protocol_plugin.handlers.config import Config

    core = AsyncMock()
    core.get_a2a_agent.return_value = {
        "agent_id": AGENT_UUID,
        "agent_name": "Proposal producer",
        "metadata": {},
    }
    contexts = []
    handler = MagicMock()

    def ask_model(**kwargs):
        contexts.append(dict(kwargs["context"]))
        if streaming:
            kwargs["stream_queue"].put({"name": "token", "value": "Ready."})
            kwargs["stream_event"].set()
        return {"content": "Ready.", "output_data": proposal_data}

    handler.ask_model = ask_model
    monkeypatch.setattr(Config, "a2a_core", core)
    with patch(
        "a2a_protocol_plugin.handlers.a2a_ai_agent_utility.load_agent_handler",
        return_value=handler,
    ):
        if streaming:
            await execute_ai_agent_streaming(
                partition_key=TRUSTED_PARTITION,
                agent_uuid=AGENT_UUID,
                user_query="Compare weekly orders",
                event_queue=AsyncMock(),
                streaming_manager=AsyncMock(),
                thread_uuid="qa-conversation",
                task_id="qa-proposal-task",
                stream_timeout=5,
            )
        else:
            await execute_ai_agent_non_streaming(
                partition_key=TRUSTED_PARTITION,
                agent_uuid=AGENT_UUID,
                user_query="Compare weekly orders",
                thread_uuid="qa-conversation",
                task_id="qa-proposal-task",
                message_id="a-distinct-message-id",
            )

    assert len(contexts) == 1
    assert contexts[0]["task_id"] == "qa-proposal-task"
    assert contexts[0]["task_id"] != "a-distinct-message-id"
    assert contexts[0]["task_id"] != "qa-conversation"
