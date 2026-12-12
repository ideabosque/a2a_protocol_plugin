"""Async task lifecycle through real SDK types and the module entrypoint."""

import asyncio
import copy
import json
import logging
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from a2a.server.context import ServerCallContext
from a2a.server.tasks import InMemoryTaskStore
from a2a.types import GetTaskRequest, SendMessageRequest, Task
from a2a.utils.errors import InvalidParamsError, TaskNotFoundError

from a2a_protocol_plugin.handlers.a2a_ai_agent_utility import (
    BridgeResult,
    execute_ai_agent_non_streaming as real_non_streaming,
    execute_ai_agent_streaming as real_streaming,
)
from a2a_protocol_plugin.handlers.a2a_async_tasks import AsyncTaskService
from a2a_protocol_plugin.handlers.a2a_executor import A2ADaemonExecutor
from a2a_protocol_plugin.handlers.a2a_jsonrpc_bridge import (
    build_jsonrpc_sdk_request,
    sdk_response_to_dict,
)
from a2a_protocol_plugin.handlers.a2a_server import ExternalRunRequestHandler
from a2a_protocol_plugin.handlers.async_task_repository import (
    INTENT_KEY,
    LIVE_STATUSES,
    SNAPSHOT_KEY,
    task_from_snapshot,
)
from a2a_protocol_plugin.handlers.config import Config
from a2a_protocol_plugin.main import A2ADaemonEngine
from a2a_protocol_plugin.tests.test_a2a_protocol_compliance import _agent_card


class MemoryRepository:
    def __init__(self):
        self.rows = {}
        self.lock = threading.Lock()
        self.fail_reservation = False

    def get(self, partition, task_id):
        with self.lock:
            return copy.deepcopy(self.rows.get((partition, task_id)))

    def reserve(self, partition, actor, task, intent):
        if self.fail_reservation:
            raise RuntimeError("Storage unavailable")
        with self.lock:
            key = (partition, task.id)
            if key in self.rows:
                return copy.deepcopy(self.rows[key]), False
            self.rows[key] = {
                "task_id": task.id, "task_type": "async_task", "actor_id": actor,
                "status": "SUBMITTED",
                "input_data": {INTENT_KEY: copy.deepcopy(intent)},
                "output_data": {SNAPSHOT_KEY: sdk_response_to_dict(task)},
            }
            return copy.deepcopy(self.rows[key]), True

    def save(self, partition, task, *, expected_status=None):
        with self.lock:
            row = self.rows[(partition, task.id)]
            if row["status"] not in LIVE_STATUSES:
                return False
            if expected_status is not None and row["status"] != expected_status:
                return False
            payload = sdk_response_to_dict(task)
            row["status"] = payload["status"]["state"].removeprefix("TASK_STATE_")
            row["output_data"] = {SNAPSHOT_KEY: payload}
            return True


class Harness:
    def __init__(self, monkeypatch, **settings):
        self.repository = MemoryRepository()
        self.started = threading.Event()
        self.release = threading.Event()
        self.invocations = 0
        self.bridge_arguments = []
        self.logger = logging.getLogger("async-task-tests")
        self.executor = A2ADaemonExecutor(
            logger=self.logger, config=Config, task_store=InMemoryTaskStore()
        )
        self.executor._cancel_external_run = AsyncMock(return_value=True)
        self.service = AsyncTaskService(
            executor=self.executor,
            settings={
                "A2A_ASYNC_TASKS_ENABLED": True,
                "A2A_ASYNC_AGENT_ALLOWLIST": ["agent"],
                "A2A_ASYNC_AUTO_WAIT_SECONDS": 0,
                "A2A_TASK_EXECUTION_TIMEOUT": 3,
                "A2A_TASK_CANCEL_GRACE": 0.1,
                **settings,
            },
            logger=self.logger, repository=self.repository,
        )
        self.handler = ExternalRunRequestHandler(
            agent_executor=self.executor, task_store=InMemoryTaskStore(),
            agent_card=_agent_card(),
            async_tasks=self.service,
            cancel_external_run=self.executor._cancel_external_run,
        )
        monkeypatch.setattr(Config, "a2a_server", SimpleNamespace(
            async_tasks=self.service, request_handler=self.handler
        ))
        monkeypatch.setattr(Config, "a2a_core", AsyncMock())
        monkeypatch.setattr(Config, "DB_BACKEND", "dynamodb")
        monkeypatch.setattr(Config, "a2a_streaming_enabled", True)
        self.engine = object.__new__(A2ADaemonEngine)
        self.engine.logger = self.logger
        self.engine.setting = {}

        async def bridge(**arguments):
            self.invocations += 1
            self.bridge_arguments.append(arguments)
            self.started.set()
            while not self.release.is_set():
                await asyncio.sleep(0.005)
            return BridgeResult(
                content="finished",
                output_data={"answer": 42},
                output_files=[{"name": "answer.txt", "uri": "https://example.test/answer.txt"}],
            )

        self.bridge = bridge
        monkeypatch.setattr(
            "a2a_protocol_plugin.handlers.a2a_ai_agent_utility."
            "execute_ai_agent_non_streaming", bridge,
        )

    def body(self, text="do work", message_id="message-1", **metadata):
        return {
            "jsonrpc": "2.0", "id": "request-1", "method": "message/send",
            "params": {
                "configuration": {"returnImmediately": True},
                "message": {
                    "messageId": message_id, "role": "ROLE_USER",
                    "parts": [{"text": text}],
                },
                "metadata": {"agent_uuid": "agent", "stream": False, **metadata},
            },
        }

    def send(self, body=None, partition="ep#tenant-a", actor="user-a"):
        return json.loads(self.engine.a2a(
            **(body or self.body()), partition_key=partition,
            context={"user": {"user_id": actor}},
            headers={"Authorization": "Bearer transient-request-token"},
        ))

    def observe(self, task_id, partition="ep#tenant-a", actor="user-a"):
        return json.loads(self.engine.a2a(
            jsonrpc="2.0", id="get-1", method="tasks/get",
            params={"id": task_id}, partition_key=partition,
            context={"user": {"user_id": actor}},
        ))

    def wait(self, task_id, state="COMPLETED", timeout=3):
        until = time.monotonic() + timeout
        while time.monotonic() < until:
            row = self.repository.get("ep#tenant-a", task_id)
            if row and row["status"] == state:
                return row["output_data"][SNAPSHOT_KEY]
            time.sleep(0.01)
        pytest.fail(f"Task did not reach {state}; row={row!r}")

    def close(self):
        self.release.set()
        self.service.close()


@pytest.fixture
def harness(monkeypatch):
    current = Harness(monkeypatch)
    yield current
    current.close()


def test_auto_wait_returns_fast_message_and_replays_without_dispatch(harness):
    harness.service.auto_wait_seconds = 1
    harness.release.set()
    body = harness.body()
    del body["params"]["configuration"]
    reply = harness.send(body)["result"]
    assert reply["parts"][0]["text"] == "finished"
    assert "status" not in reply
    assert harness.observe(reply["taskId"])["result"]["status"]["message"] == reply
    assert harness.send(body)["result"] == reply
    assert harness.invocations == 1


def test_auto_wait_timeout_keeps_single_worker_alive(harness):
    harness.service.auto_wait_seconds = 0.08
    body = harness.body()
    del body["params"]["configuration"]
    started = time.monotonic()
    reply = harness.send(body)["result"]
    assert 0.07 <= time.monotonic() - started < 2
    assert reply["status"]["state"] == "TASK_STATE_WORKING"
    assert harness.started.is_set()
    harness.release.set()
    assert harness.wait(reply["id"]) == harness.observe(reply["id"])["result"]
    assert harness.invocations == 1


def test_auto_wait_does_not_delay_explicit_immediate(harness):
    harness.service.auto_wait_seconds = 2
    started = time.monotonic()
    reply = harness.send()["result"]
    assert time.monotonic() - started < 1
    assert reply["status"]["state"] == "TASK_STATE_SUBMITTED"


def test_auto_wait_native_handler_returns_message(harness):
    harness.service.auto_wait_seconds = 1
    harness.release.set()
    body = harness.body()
    del body["params"]["configuration"]
    request = build_jsonrpc_sdk_request(SendMessageRequest, body)
    context = ServerCallContext(state={
        "partition_key": "ep#tenant-a", "_gateway_actor_id": "user-a",
        "agent_uuid": "agent", "stream": False,
    })
    reply = asyncio.run(harness.handler.on_message_send(request, context))
    assert reply.parts[0].text == "finished"
    assert harness.invocations == 1


@pytest.mark.parametrize("enabled,agent,operation,seconds", [
    (False, "agent", "message_response", 1),
    (True, "other", "message_response", 1),
    (True, "agent", "approval_response", 1),
    (True, "agent", "task_execution", 0),
])
def test_auto_wait_exclusions(monkeypatch, enabled, agent, operation, seconds):
    current = Harness(monkeypatch, A2A_ASYNC_TASKS_ENABLED=enabled, A2A_ASYNC_AUTO_WAIT_SECONDS=seconds)
    try:
        body = current.body()
        del body["params"]["configuration"]
        request = build_jsonrpc_sdk_request(SendMessageRequest, body)
        context = ServerCallContext(state={"operation": operation, "agent_uuid": agent})
        assert not current.service.should_auto_wait(request, context)
    finally:
        current.close()


@pytest.mark.parametrize("seconds", ["nan", "inf", "bad", -1, 86401])
def test_invalid_auto_wait_rejected(monkeypatch, seconds):
    with pytest.raises(ValueError, match="A2A_ASYNC_AUTO_WAIT_SECONDS"):
        Harness(monkeypatch, A2A_ASYNC_AUTO_WAIT_SECONDS=seconds)


def test_accepts_persisted_task_before_backend_finishes(harness):
    reply = harness.send()
    assert "error" not in reply, reply
    result = reply["result"]
    assert result["status"]["state"] == "TASK_STATE_SUBMITTED"
    assert result["id"].startswith("a2a-async-")
    assert harness.started.wait(1)
    assert not harness.release.is_set()
    row = harness.repository.get("ep#tenant-a", result["id"])
    assert row["input_data"][INTENT_KEY]["actor_id"] == "user-a"
    assert "transient-request-token" not in json.dumps(row)
    assert harness.bridge_arguments[0]["forwarded_authorization"] == (
        "Bearer transient-request-token"
    )


def test_completion_survives_request_loop_teardown_and_preserves_outputs(harness):
    result = harness.send()["result"]
    harness.release.set()
    completed = harness.wait(result["id"])
    observed = harness.observe(result["id"])
    assert observed["result"] == completed
    assert observed["result"]["contextId"] == result["contextId"]
    parts = completed["artifacts"][0]["parts"]
    assert parts[0]["text"] == "finished"
    assert any(part.get("url") == "https://example.test/answer.txt" for part in parts)
    assert any("data" in part for part in parts)
    assert harness.invocations == 1


def test_snapshot_restores_nested_decimal_output():
    snapshot = {
        "id": "a2a-async-decimals",
        "contextId": "context-1",
        "status": {"state": "TASK_STATE_COMPLETED"},
        "artifacts": [{
            "artifactId": "response",
            "parts": [{"data": {
                "answer": Decimal("42"),
                "values": [Decimal("1.25"), {"count": Decimal("3")}],
            }}],
        }],
    }
    restored = sdk_response_to_dict(task_from_snapshot(snapshot))
    assert restored["artifacts"][0]["parts"][0]["data"] == {
        "answer": 42, "values": [1.25, {"count": 3}],
    }
    assert isinstance(snapshot["artifacts"][0]["parts"][0]["data"]["answer"], Decimal)


def test_identical_retry_returns_same_task_and_dispatches_once(harness):
    first = harness.send()["result"]
    second = harness.send()["result"]
    assert second["id"] == first["id"]
    assert harness.started.wait(1)
    assert harness.invocations == 1


@pytest.mark.parametrize("change", ["text", "context", "stream", "reasoning", "file"])
def test_reusing_message_id_with_different_input_is_rejected(harness, change):
    harness.send()
    body = harness.body()
    if change == "text":
        body["params"]["message"]["parts"] = [{"text": "different input"}]
    elif change == "context":
        body["params"]["message"]["contextId"] = "different-context"
        context = ServerCallContext(state={"partition_key": "ep#tenant-a",
            "_gateway_actor_id": "user-a", "agent_uuid": "agent", "stream": False})
        request = build_jsonrpc_sdk_request(SendMessageRequest, body)
        with pytest.raises(InvalidParamsError):
            asyncio.run(harness.service.submit(request, context))
        return
    elif change == "file":
        body["params"]["message"]["parts"].append(
            {"filename": "input.txt", "url": "https://example.test/input.txt"}
        )
    else:
        body["params"]["metadata"][(
            "stream" if change == "stream" else "show_reasoning"
        )] = True
    reply = harness.send(body)
    assert "error" in reply
    assert harness.invocations <= 1


def test_concurrent_duplicates_dispatch_once(harness):
    with ThreadPoolExecutor(max_workers=8) as pool:
        replies = list(pool.map(lambda index: harness.send(), range(8)))
    assert all("result" in reply for reply in replies), replies
    assert len({reply["result"]["id"] for reply in replies}) == 1
    assert harness.started.wait(1)
    assert harness.invocations == 1


def test_persistence_failure_dispatches_nothing(harness):
    harness.repository.fail_reservation = True
    reply = harness.send()
    assert "error" in reply
    assert not harness.started.wait(0.05)
    assert harness.repository.rows == {}


def test_scope_and_actor_are_enforced_before_observation_or_cancel(harness):
    first = harness.send()["result"]
    for partition, actor in (
        ("ep#tenant-b", "user-a"), ("ep#tenant-a", "user-b"),
    ):
        assert "error" in harness.observe(first["id"], partition, actor)
        context = ServerCallContext(state={
            "partition_key": partition, "_gateway_actor_id": actor,
        })
        with pytest.raises(TaskNotFoundError):
            asyncio.run(harness.service.cancel(first["id"], context))
    assert harness.executor._cancel_external_run.await_count == 0


def test_spoofed_scope_does_not_change_persisted_owner(harness):
    result = harness.send(harness.body(
        partition_key="ep#wrong", _gateway_actor_id="attacker",
    ))["result"]
    row = harness.repository.get("ep#tenant-a", result["id"])
    assert row["actor_id"] == "user-a"
    assert harness.repository.get("ep#wrong", result["id"]) is None


def test_cancel_wins_over_late_completion(harness):
    task_id = harness.send()["result"]["id"]
    assert harness.started.wait(1)
    reply = json.loads(harness.engine.a2a(
        jsonrpc="2.0", id="cancel-1", method="tasks/cancel",
        params={"id": task_id}, partition_key="ep#tenant-a",
        context={"user": {"user_id": "user-a"}},
    ))
    assert reply["result"]["status"]["state"] == "TASK_STATE_CANCELED"
    assert reply["result"]["metadata"]["remote_stop_confirmed"] is False
    harness.release.set()
    final = harness.wait(task_id, "CANCELED")
    assert final["status"]["state"] == "TASK_STATE_CANCELED"


def test_execution_deadline_persists_failure_and_stops_backend(monkeypatch):
    current = Harness(monkeypatch, A2A_TASK_EXECUTION_TIMEOUT=0.05)
    try:
        task_id = current.send()["result"]["id"]
        final = current.wait(task_id, "FAILED")
        assert final["metadata"]["error"] == "execution_deadline_exceeded"
        deadline = time.monotonic() + 1
        while not current.executor._cancel_external_run.await_count:
            assert time.monotonic() < deadline
            time.sleep(0.005)
        current.release.set()
        assert current.repository.get("ep#tenant-a", task_id)["status"] == "FAILED"
    finally:
        current.close()


def test_capacity_rejects_before_persistence(monkeypatch):
    current = Harness(monkeypatch, A2A_ASYNC_MAX_TASKS=1)
    try:
        current.send()
        reply = current.send(current.body(message_id="message-2"))
        assert "error" in reply
        assert len(current.repository.rows) == 1
    finally:
        current.close()


def test_async_disabled_is_typed_and_does_not_silently_block(monkeypatch):
    current = Harness(monkeypatch, A2A_ASYNC_TASKS_ENABLED=False)
    try:
        reply = current.send()
        assert "error" in reply
        assert current.invocations == 0
    finally:
        current.close()


def test_native_sdk_request_handler_uses_the_same_async_lifecycle(harness):
    request = build_jsonrpc_sdk_request(SendMessageRequest, harness.body())
    context = ServerCallContext(state={
        "partition_key": "ep#tenant-a", "_gateway_actor_id": "user-a",
        "agent_uuid": "agent", "stream": False,
    })
    result = asyncio.run(harness.handler.on_message_send(request, context))
    assert isinstance(result, Task)
    harness.release.set()
    harness.wait(result.id)
    observed = asyncio.run(harness.handler.on_get_task(
        GetTaskRequest(id=result.id), context
    ))
    assert sdk_response_to_dict(observed)["status"]["state"] == "TASK_STATE_COMPLETED"


def test_expired_orphan_is_failed_without_resubmission(harness):
    task_id = harness.send()["result"]["id"]
    assert harness.started.wait(1)
    with harness.repository.lock:
        intent = harness.repository.rows[("ep#tenant-a", task_id)]["input_data"][INTENT_KEY]
        intent["deadline"] = 0
        intent["owner"] = "lost-worker"
    final = harness.observe(task_id)["result"]
    assert final["status"]["state"] == "TASK_STATE_FAILED"
    assert final["metadata"]["remote_stop_confirmed"] is False
    assert harness.invocations == 1


def test_stream_mode_retains_progress_without_legacy_partition_broadcast(harness, monkeypatch):
    from silvaengine_daemon.sse import sse_manager

    send_task_event = AsyncMock(return_value=1)
    monkeypatch.setattr(sse_manager, "send_task_event", send_task_event)

    async def stream_bridge(**arguments):
        assert arguments["stream_timeout"] == harness.service.execution_timeout
        sink = arguments["event_sink"]
        await sink.artifact("partial")
        await sink.artifact("private rationale", {"data_format": "reasoning"})
        harness.started.set()
        while not harness.release.is_set():
            await asyncio.sleep(0.005)
        return BridgeResult(content="partial complete")

    monkeypatch.setattr(
        "a2a_protocol_plugin.handlers.a2a_ai_agent_utility."
        "execute_ai_agent_streaming", stream_bridge,
    )
    task_id = harness.send(harness.body(stream=True))["result"]["id"]
    assert harness.started.wait(1)
    progress = harness.observe(task_id)["result"]
    assert progress["artifacts"][0]["parts"][0]["text"] == "partial"
    assert "private rationale" not in json.dumps(progress)
    harness.release.set()
    final = harness.wait(task_id)
    assert final["artifacts"][0]["parts"][0]["text"] == "partial complete"
    assert harness.service.runtime.submit(
        harness.service._wait_for_worker(task_id, time.monotonic() + 1)
    ).result(timeout=2)
    delivered = [
        call.args[5] for call in send_task_event.await_args_list
        if call.args[5].get("type") == "task_artifact"
    ]
    assert any(
        event["artifact"].get("metadata", {}).get("data_format") == "reasoning"
        and event["artifact"]["text"] == "private rationale"
        for event in delivered
    )
    assert any(
        call.args[5] == {"type": "task_status", "state": "completed"}
        for call in send_task_event.await_args_list
    )
    assert all(
        call.args[:5] == (
            "ep#tenant-a", "user-a", task_id, "agent", "message-1",
        )
        for call in send_task_event.await_args_list
    )


def test_task_event_transport_failure_preserves_polling(harness, monkeypatch):
    from silvaengine_daemon.sse import sse_manager

    delivery = AsyncMock(side_effect=RuntimeError("unavailable"))
    monkeypatch.setattr(sse_manager, "send_task_event", delivery)
    harness.release.set()
    task_id = harness.send()["result"]["id"]
    assert harness.wait(task_id)["status"]["message"]["parts"][0]["text"] == "finished"
    assert delivery.await_count >= 2


def test_task_events_require_trusted_actor(harness, monkeypatch):
    from silvaengine_daemon.sse import sse_manager

    delivery = AsyncMock()
    monkeypatch.setattr(sse_manager, "send_task_event", delivery)
    harness.release.set()
    body = harness.body(_gateway_actor_id="forged", user_id="forged")
    task_id = harness.send(body, actor="")["result"]["id"]
    harness.wait(task_id)
    delivery.assert_not_awaited()


@pytest.fixture
def pending_approval(harness, monkeypatch):
    async def stream_bridge(**arguments):
        await arguments["event_sink"].permission({"toolCallId": "first"})
        return await harness.bridge(**arguments)

    monkeypatch.setattr(
        "a2a_protocol_plugin.handlers.a2a_ai_agent_utility.execute_ai_agent_streaming",
        stream_bridge,
    )
    harness.executor._resolve_external_approval = AsyncMock(return_value=True)
    task_id = harness.send(harness.body(stream=True))["result"]["id"]
    assert harness.started.wait(1)
    assert harness.wait(task_id, "INPUT_REQUIRED")["metadata"]["pendingApproval"] == {
        "toolCallId": "first"
    }
    return task_id


def approval_response(harness, task_id, approved=True):
    body = harness.body(
        message_id="answer", operation="approval_response",
        approval_task_id=task_id, approved=approved,
    )
    del body["params"]["configuration"]
    return harness.send(body)


@pytest.mark.parametrize("approved", [True, False])
def test_approval_resumes_worker_and_snapshot(harness, pending_approval, approved):
    task_id = pending_approval
    reply = approval_response(harness, task_id, approved)
    assert "result" in reply, reply
    harness.executor._resolve_external_approval.assert_awaited_once_with(task_id, approved, "")
    current = harness.observe(task_id)["result"]
    assert current["status"]["state"] == "TASK_STATE_WORKING"
    assert "pendingApproval" not in current["metadata"]
    sink = harness.bridge_arguments[0]["event_sink"]
    harness.service.runtime.submit(sink.artifact("resumed")).result(timeout=1)
    progress = harness.observe(task_id)["result"]
    assert progress["artifacts"][0]["parts"][0]["text"] == "resumed"
    assert progress["status"]["state"] == "TASK_STATE_WORKING"
    assert "pendingApproval" not in progress["metadata"]
    approval_response(harness, task_id, approved)
    assert harness.executor._resolve_external_approval.await_count == 1
    harness.release.set()
    assert "pendingApproval" not in harness.wait(task_id)["metadata"]


def test_unauthorized_and_unresolved_approval_keep_pending_request(harness, pending_approval):
    task_id = pending_approval
    context = ServerCallContext(state={
        "partition_key": "ep#tenant-a", "_gateway_actor_id": "other",
    })
    with pytest.raises(TaskNotFoundError):
        asyncio.run(harness.service.resolve_approval(task_id, context, True, ""))
    harness.executor._resolve_external_approval.assert_not_awaited()
    harness.executor._resolve_external_approval.return_value = False
    approval_response(harness, task_id)
    harness.executor._resolve_external_approval.assert_awaited_once()
    current = harness.observe(task_id)["result"]
    assert current["status"]["state"] == "TASK_STATE_INPUT_REQUIRED"
    assert current["metadata"]["pendingApproval"]["toolCallId"] == "first"


def test_approval_cannot_clear_newer_permission(harness, pending_approval):
    task_id = pending_approval
    context = ServerCallContext(state={
        "partition_key": "ep#tenant-a", "_gateway_actor_id": "user-a",
    })
    stale = asyncio.run(harness.service.observe(task_id, context))
    sink = harness.bridge_arguments[0]["event_sink"]
    harness.service.runtime.submit(sink.permission({"toolCallId": "second"})).result(timeout=1)
    assert not harness.service.runtime.submit(
        sink.resolve_approval(stale, True, "")
    ).result(timeout=1)
    harness.executor._resolve_external_approval.assert_not_awaited()
    current = harness.observe(task_id)["result"]
    assert current["metadata"]["pendingApproval"]["toolCallId"] == "second"


def test_cancel_during_approval_wins(harness, pending_approval):
    task_id = pending_approval
    context = ServerCallContext(state={
        "partition_key": "ep#tenant-a", "_gateway_actor_id": "user-a",
    })

    async def cancel_before_reply(*args):
        await harness.service.cancel(task_id, context)
        return True

    harness.executor._resolve_external_approval.side_effect = cancel_before_reply
    approval_response(harness, task_id)
    harness.executor._resolve_external_approval.assert_awaited_once()
    current = harness.observe(task_id)["result"]
    assert current["status"]["state"] == "TASK_STATE_CANCELED"
    assert "pendingApproval" not in current["metadata"]


def configure_real_bridge(harness, monkeypatch, handler):
    module = "a2a_protocol_plugin.handlers.a2a_ai_agent_utility"
    monkeypatch.setattr(module + "._AI_CORE_AVAILABLE", False)
    monkeypatch.setattr(module + ".execute_ai_agent_non_streaming", real_non_streaming)
    monkeypatch.setattr(module + ".execute_ai_agent_streaming", real_streaming)
    monkeypatch.setattr(module + ".resolve_agent", AsyncMock(
        return_value={"agent_id": "agent", "metadata": {}}
    ))
    monkeypatch.setattr(module + ".load_agent_handler", lambda *args, **kwargs: handler)

    async def messages(**arguments):
        return [{"content": arguments["user_query"]}]

    monkeypatch.setattr(module + ".build_input_messages", messages)
    monkeypatch.setattr(module + "._persist_user_message", AsyncMock())
    monkeypatch.setattr(module + "._persist_thread_run_message", AsyncMock())


def test_blocking_handler_does_not_block_other_tasks(harness, monkeypatch):
    class Handler:
        def ask_model(self, input_messages, context):
            harness.started.set()
            if input_messages[0]["content"] == "fast":
                return {"content": "fast reply"}
            harness.release.wait(2)
            return {"content": "slow reply"}

    configure_real_bridge(harness, monkeypatch, Handler())
    slow = harness.send()["result"]["id"]
    assert harness.started.wait(1), harness.repository.get("ep#tenant-a", slow)
    fast = harness.send(harness.body(text="fast", message_id="message-fast"))["result"]["id"]
    completed = harness.wait(fast)
    assert completed["artifacts"][0]["parts"][0]["text"] == "fast reply"
    assert harness.observe(slow)["result"]["status"]["state"] == "TASK_STATE_WORKING"
    harness.release.set()
    harness.wait(slow)


def test_streaming_async_handler_is_awaited_and_uses_execution_budget(harness, monkeypatch):
    class Handler:
        async def ask_model(self, input_messages, context, stream_queue, stream_event):
            stream_queue.put({"name": "token", "value": "first"})
            harness.started.set()
            while not harness.release.is_set():
                await asyncio.sleep(0.005)
            stream_queue.put({"name": "token", "value": " last"})
            return {"content": "first last", "metadata": {"thread_uuid": "backend-session"}}

    configure_real_bridge(harness, monkeypatch, Handler())
    monkeypatch.setattr(Config, "a2a_stream_timeout", 0.001)
    task_id = harness.send(harness.body(stream=True))["result"]["id"]
    assert harness.started.wait(1)
    time.sleep(0.02)
    harness.release.set()
    final = harness.wait(task_id)
    assert final["artifacts"][0]["parts"][0]["text"] == "first last"


def test_non_streaming_registered_backend_is_actually_asked_to_stop(harness, monkeypatch):
    stopped = threading.Event()

    class Handler:
        def ask_model(self, input_messages, context):
            context["on_run_id"]("backend-run-1")
            harness.started.set()
            harness.release.wait(2)
            return {"content": "late result"}

        def cancel_run(self, run_id):
            assert run_id == "backend-run-1"
            stopped.set()
            harness.release.set()
            return True

    configure_real_bridge(harness, monkeypatch, Handler())
    harness.executor._cancel_external_run = (
        A2ADaemonExecutor._cancel_external_run.__get__(harness.executor)
    )
    task_id = harness.send()["result"]["id"]
    assert harness.started.wait(1)
    context = ServerCallContext(state={
        "partition_key": "ep#tenant-a", "_gateway_actor_id": "user-a",
    })
    asyncio.run(harness.service.cancel(task_id, context))
    assert stopped.wait(1)
    assert harness.wait(task_id, "CANCELED")["status"]["state"] == "TASK_STATE_CANCELED"
    assert task_id not in harness.executor._active_external_runs


def test_shutdown_persists_failure_and_cleans_worker_registry(harness):
    task_id = harness.send()["result"]["id"]
    assert harness.started.wait(1)
    harness.service.close()
    final = harness.wait(task_id, "FAILED")
    assert final["metadata"]["error"] == "worker_shutdown"
    assert harness.service._active == {}


def test_legacy_request_cannot_overwrite_an_async_task(harness):
    task_id = harness.send()["result"]["id"]
    body = harness.body(message_id="overwrite")
    body["params"]["configuration"]["returnImmediately"] = False
    body["params"]["metadata"].update({
        "operation": "task_execution", "task_data": {"task_id": task_id},
    })
    assert "error" in harness.send(body)
    assert harness.repository.get("ep#tenant-a", task_id)["status"] in LIVE_STATUSES


def test_blocking_handler_setup_obeys_execution_deadline(monkeypatch):
    current = Harness(monkeypatch, A2A_TASK_EXECUTION_TIMEOUT=0.05)
    setup_started = threading.Event()
    setup_release = threading.Event()
    try:
        handler = SimpleNamespace(ask_model=lambda **arguments: current.started.set())
        configure_real_bridge(current, monkeypatch, handler)

        def setup(**arguments):
            setup_started.set()
            setup_release.wait(2)
            return {"partition_key": arguments["partition_key"]}

        monkeypatch.setattr(
            "a2a_protocol_plugin.handlers.a2a_ai_agent_utility.create_core_engine_context",
            setup,
        )
        task_id = current.send()["result"]["id"]
        assert setup_started.wait(1)
        final = current.wait(task_id, "FAILED")
        assert final["metadata"]["error"] == "execution_deadline_exceeded"
        setup_release.set()
        assert not current.started.wait(0.05)
    finally:
        setup_release.set()
        current.close()


@pytest.mark.parametrize("class_name", ["BanyanosAgentHandler", "A2AProxyHandler"])
def test_native_backend_continuations_are_refused_before_invocation(
    harness, monkeypatch, class_name,
):
    handler = SimpleNamespace(ask_model=lambda **arguments: harness.started.set())
    configure_real_bridge(harness, monkeypatch, handler)
    monkeypatch.setattr(
        "a2a_protocol_plugin.handlers.a2a_ai_agent_utility.resolve_agent",
        AsyncMock(return_value={"agent_id": "agent", "class_name": class_name}),
    )
    task_id = harness.send()["result"]["id"]
    final = harness.wait(task_id, "FAILED")
    assert final["metadata"]["error"] == "unsupported_async_backend"
    assert not harness.started.is_set()


def test_continuous_output_does_not_extend_execution_budget(monkeypatch):
    current = Harness(monkeypatch, A2A_TASK_EXECUTION_TIMEOUT=0.05)
    try:
        async def stream(**arguments):
            current.started.set()
            while True:
                await arguments["event_sink"].artifact("token")
                await asyncio.sleep(0.005)

        monkeypatch.setattr(
            "a2a_protocol_plugin.handlers.a2a_ai_agent_utility.execute_ai_agent_streaming",
            stream,
        )
        task_id = current.send(current.body(stream=True))["result"]["id"]
        assert current.started.wait(1)
        assert current.wait(task_id, "FAILED")["metadata"]["error"] == (
            "execution_deadline_exceeded"
        )
    finally:
        current.close()


def test_late_backend_registration_after_timeout_is_stopped_and_not_retained(monkeypatch):
    current = Harness(monkeypatch, A2A_TASK_EXECUTION_TIMEOUT=0.05)
    stopped = threading.Event()
    try:
        class Handler:
            def ask_model(self, input_messages, context):
                current.started.set()
                current.release.wait(2)
                context["on_run_id"]("late-backend-run")
                return {"content": "late output"}

            def cancel_run(self, run_id):
                assert run_id == "late-backend-run"
                stopped.set()
                return True

        configure_real_bridge(current, monkeypatch, Handler())
        task_id = current.send()["result"]["id"]
        assert current.started.wait(1)
        current.wait(task_id, "FAILED")
        current.release.set()
        assert stopped.wait(1)
        assert task_id not in current.executor._active_external_runs
        assert current.observe(task_id)["result"]["status"]["state"] == "TASK_STATE_FAILED"
    finally:
        current.close()


@pytest.mark.parametrize("timeout", ["nan", "inf", "bad", 0, -1, 86401])
def test_invalid_execution_budget_fails_at_initialization(monkeypatch, timeout):
    with pytest.raises(ValueError):
        AsyncTaskService(
            executor=SimpleNamespace(), settings={"A2A_TASK_EXECUTION_TIMEOUT": timeout},
            logger=logging.getLogger("async-settings"),
        )
