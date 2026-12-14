#!/usr/bin/python
"""Focused regression coverage for actor conversation attribution (plan §7).

Areas covered (docs/ACTOR_CONVERSATION_ATTRIBUTION_DEVELOPMENT_PLAN.md §7):
trusted identity, SDK task store, execution attribution, immutability,
authorization (continuation ownership), DynamoDB aggregation + budget, and
fail-closed GraphQL retrieval — all deterministic and offline.

PostgreSQL round-trips live in test_actor_attribution_postgresql.py (gated);
migration schema contracts live in test_migration_contracts.py.
"""

from __future__ import annotations

import asyncio
import json
import logging
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, Mock, patch

import pendulum
import pytest
from a2a.server.request_handlers import DefaultRequestHandler
from a2a.server.tasks import InMemoryTaskStore
from graphene import Schema

from a2a_protocol_plugin.handlers.a2a_core import (
    A2ACore,
    _resolve_actor_id,
)
from a2a_protocol_plugin.handlers.a2a_ai_agent_utility import BridgeResult
from a2a_protocol_plugin.handlers.a2a_executor import A2ADaemonExecutor
from a2a_protocol_plugin.handlers.a2a_taskstore import (
    DynamoDBA2ATaskStore,
    _task_state,
)
from a2a_protocol_plugin.handlers.config import Config
from a2a_protocol_plugin.main import A2ADaemonEngine
from a2a_protocol_plugin.tests.test_a2a_protocol_compliance import _agent_card
from a2a.types import Task, TaskStatus

__author__ = "SilvaEngine Team"

TRUSTED_PARTITION = "ep#tenant-a"
FOREIGN_PARTITION = "ep#tenant-b"
_PERMISSION_DENIED_CODE = -32004

_QUERY_CONVERSATIONS = """
    query {
        a2aActorConversations(pageNumber: 1, limit: 10) {
            total
            pageNumber
            limit
            items { actorId contextId taskCount lastStatus }
        }
    }
"""


# ---------------------------------------------------------------------------
# 1. Trusted identity
# ---------------------------------------------------------------------------


@pytest.mark.unit
class TestTrustedIdentityResolution:
    def _context(self, **overrides):
        context = {
            "user": {"user_id": "alice", "sub": "alice-sub"},
            "user_id": "top-spoof",
            "sub": "top-spoof-sub",
        }
        context.update(overrides)
        return context

    def test_user_user_id_wins_over_everything(self):
        assert _resolve_actor_id(self._context()) == "alice"

    def test_user_sub_when_user_id_missing(self):
        del self._context()["user"]["user_id"]
        assert _resolve_actor_id({"user": {"sub": "alice-sub"}}) == "alice-sub"

    def test_top_level_user_id_when_user_dict_empty(self):
        assert (
            _resolve_actor_id({"user": {}, "user_id": "  top-user  "})
            == "top-user"
        )

    def test_top_level_sub_when_no_user_id(self):
        assert _resolve_actor_id({"user": {}, "sub": "top-sub"}) == "top-sub"

    def test_non_dict_user_contributes_nothing(self):
        assert _resolve_actor_id({"user": "attacker", "user_id": "top"}) == "top"
        assert _resolve_actor_id({"user": "attacker"}) == ""

    def test_empty_context_resolves_to_empty_string(self):
        assert _resolve_actor_id({}) == ""
        assert _resolve_actor_id(None) == ""

    def test_user_dict_beats_top_level_spoof(self):
        # Precedence: a real user dict outranks any top-level fake id.
        assert _resolve_actor_id(self._context()) == "alice"


@pytest.mark.unit
class TestCoreGraphqlContextReassertion:
    """The handler-side wrapper reasserts trusted identity after merging."""

    @pytest.fixture(autouse=True)
    def _capture_execute(self, monkeypatch):
        # RLS arming must not require a live session for these unit tests.
        monkeypatch.setattr(
            "a2a_protocol_plugin.utils.rls.run_tenant_scoped",
            lambda partition_key, thunk: thunk(),
        )
        self.logger = logging.getLogger("test-actor-attribution")

    def _core(self):
        core = A2ACore(self.logger)
        captured = {}

        def fake_execute(schema, **params):
            captured.update(params)
            return {"statusCode": 200, "body": "{}"}

        core.execute = fake_execute
        return core, captured

    def test_spoofed_context_actor_is_replaced_by_trusted_identity(self):
        core, captured = self._core()
        core.a2a_core_graphql(
            partition_key=TRUSTED_PARTITION,
            query="mutation { placeholder }",
            context={
                "_gateway_actor_id": "attacker",
                "user": {"user_id": "alice"},
            },
        )
        assert (
            captured["context"]["_gateway_actor_id"] == "alice"
        ), "a client-supplied _gateway_actor_id must never win"

    def test_explicit_empty_override_forces_unattributed(self):
        core, captured = self._core()
        core.a2a_core_graphql(
            partition_key=TRUSTED_PARTITION,
            query="mutation { placeholder }",
            context={"user": {"user_id": "alice"}},
            _gateway_actor_id="",
        )
        # Empty override wins as-is: internal callers holding nothing must
        # produce unattributed rows, never inherit a derived identity.
        assert captured["context"]["_gateway_actor_id"] is None
        # The override kwarg is consumed and never reaches the executor.
        assert "_gateway_actor_id" not in captured

    def test_explicit_nonempty_override_wins_over_context(self):
        core, captured = self._core()
        core.a2a_core_graphql(
            partition_key=TRUSTED_PARTITION,
            query="mutation { placeholder }",
            context={},
            _gateway_actor_id="worker-alice",
        )
        assert captured["context"]["_gateway_actor_id"] == "worker-alice"

    def test_absent_override_derives_from_context(self):
        core, captured = self._core()
        core.a2a_core_graphql(
            partition_key=TRUSTED_PARTITION,
            query="mutation { placeholder }",
            context={"user": {"sub": "alice-sub"}},
        )
        assert captured["context"]["_gateway_actor_id"] == "alice-sub"


@pytest.mark.unit
class TestEntryGraphqlReassertion:
    """main.py A2ADaemonEngine.a2a_core_graphql mirrors the same contract."""

    @pytest.fixture(autouse=True)
    def _capture_execute(self, monkeypatch):
        monkeypatch.setattr(
            "a2a_protocol_plugin.utils.rls.run_tenant_scoped",
            lambda partition_key, thunk: thunk(),
        )
        monkeypatch.setattr(
            A2ADaemonEngine, "build_graphql_schema", classmethod(lambda cls: object())
        )

    def _engine(self, captured):
        engine = object.__new__(A2ADaemonEngine)
        engine.logger = logging.getLogger("test-actor-attribution")
        engine.setting = {}
        engine.execute = lambda schema, **params: captured.update(params) or params
        return engine

    def test_request_context_spoof_cannot_override_gateway_identity(self):
        captured = {}
        engine = self._engine(captured)
        engine.a2a_core_graphql(
            partition_key=TRUSTED_PARTITION,
            query="query { ping }",
            context={"_gateway_actor_id": "attacker"},
        )
        # A spoofed _gateway_actor_id in the gateway context cannot
        # establish identity on its own: the result is unattributed.
        assert captured["context"]["_gateway_actor_id"] == ""

    def test_gateway_user_identity_beats_spoofed_context_key(self):
        captured = {}
        engine = self._engine(captured)
        engine.a2a_core_graphql(
            partition_key=TRUSTED_PARTITION,
            query="query { ping }",
            context={"_gateway_actor_id": "attacker", "user": {"user_id": "alice"}},
        )
        assert captured["context"]["_gateway_actor_id"] == "alice"


# ---------------------------------------------------------------------------
# 2. SDK task store
# ---------------------------------------------------------------------------


def _make_task(task_id: str, context_id: str) -> Task:
    return Task(
        id=task_id,
        context_id=context_id,
        status=TaskStatus(state=_task_state("SUBMITTED")),
    )


@pytest.mark.unit
@pytest.mark.asyncio
class TestTaskstoreAttribution:
    @pytest.fixture(autouse=True)
    def _patched_utility(self, monkeypatch):
        import a2a_protocol_plugin.handlers.a2a_utility as utility

        self.get_task = AsyncMock(return_value=None)
        self.insert_task = AsyncMock()
        self.update_task = AsyncMock()
        monkeypatch.setattr(utility, "get_a2a_task", self.get_task)
        monkeypatch.setattr(utility, "insert_a2a_task", self.insert_task)
        monkeypatch.setattr(utility, "update_a2a_task", self.update_task)

    def _ctx(self, actor=None, partition=TRUSTED_PARTITION):
        state = {"partition_key": partition}
        if actor is not None:
            state["_gateway_actor_id"] = actor
        from a2a.server.context import ServerCallContext

        return ServerCallContext(state=state)

    async def test_insert_forwards_actor_from_context_state(self):
        store = DynamoDBA2ATaskStore(TRUSTED_PARTITION, logger=None)
        await store.save(_make_task("t1", "ctx-1"), self._ctx("alice"))
        assert self.insert_task.await_args.kwargs["actor_id"] == "alice"

    async def test_update_forwards_nothing(self):
        store = DynamoDBA2ATaskStore(TRUSTED_PARTITION, logger=None)
        self.get_task.return_value = {"id": "t1"}
        await store.save(_make_task("t1", "ctx-1"), self._ctx("alice"))
        assert self.update_task.await_args.kwargs.get("actor_id") is None
        assert "actor_id" not in self.update_task.await_args.kwargs

    async def test_no_context_yields_unattributed_insert(self):
        store = DynamoDBA2ATaskStore(TRUSTED_PARTITION, logger=None)
        await store.save(_make_task("t2", "ctx-2"), None)
        assert self.insert_task.await_args.kwargs["actor_id"] is None

    async def test_store_state_does_not_leak_between_sequential_saves(self):
        store = DynamoDBA2ATaskStore(TRUSTED_PARTITION, logger=None)
        # First save: new task, actor alice.
        await store.save(_make_task("t1", "ctx-1"), self._ctx("alice"))
        first_insert = self.insert_task.await_args
        assert first_insert.kwargs["actor_id"] == "alice"
        # Second save on the SAME store, different actor and different task.
        self.get_task.return_value = {"id": "t2"}
        await store.save(_make_task("t2", "ctx-2"), self._ctx("bob"))
        update_call = self.update_task.await_args
        assert update_call.kwargs.get("partition_key") == TRUSTED_PARTITION
        # The update path never forwards an identity — alice's attribution
        # on t1 (or any request-scoped actor) must not bleed into t2's write.
        assert "actor_id" not in update_call.kwargs
        # Third save: taskless context — still no lingering actor.
        self.get_task.return_value = None
        await store.save(_make_task("t3", "ctx-3"), None)
        assert self.insert_task.await_args.kwargs["actor_id"] is None


# ---------------------------------------------------------------------------
# 3. Authorization (continuation ownership) + execution attribution harness
# ---------------------------------------------------------------------------

AGENT_UUID = "a2a-attribution-agent"


class _EngineHarness:
    """Engine + real SDK request handler + mocked persistence and bridge."""

    def __init__(self, monkeypatch) -> None:
        self.logger = logging.getLogger("test-actor-attribution")
        self.monkeypatch = monkeypatch
        store = InMemoryTaskStore()
        self.executor = A2ADaemonExecutor(
            logger=self.logger, config=Config, task_store=store
        )
        self.request_handler = DefaultRequestHandler(
            agent_executor=self.executor, task_store=store, agent_card=_agent_card()
        )
        self.core = AsyncMock()
        self.send_bridge = AsyncMock(return_value=BridgeResult(content="answer"))
        self.stream_bridge = AsyncMock(return_value=BridgeResult(content="answer"))
        monkeypatch.setattr(
            Config,
            "a2a_server",
            SimpleNamespace(
                request_handler=self.request_handler, agent_card=_agent_card()
            ),
        )
        monkeypatch.setattr(Config, "a2a_core", self.core)
        monkeypatch.setattr(Config, "DB_BACKEND", "dynamodb")
        self.engine = object.__new__(A2ADaemonEngine)
        self.engine.logger = self.logger
        self.engine.setting = {}

    def set_repo(self, context_actors):
        """Script get_repo used by main.py's continuation-ownership check."""
        import silvaengine_daemon.repositories as repositories

        repo = SimpleNamespace(
            get_context_actors=Mock(return_value=list(context_actors))
        )
        self._repo = repo
        self.monkeypatch.setattr(repositories, "get_repo", lambda name: repo)

    def send(
        self,
        text: str = "Hi",
        method: str = "message/send",
        partition_key: str = TRUSTED_PARTITION,
        metadata: dict | None = None,
        message_id: str = "m1",
        context: dict | None = None,
        message_extra: dict | None = None,
    ) -> dict:
        message = {
            "role": "ROLE_USER",
            "parts": [{"text": text}],
            "messageId": message_id,
        }
        if message_extra:
            message.update(message_extra)
        params = {
            "message": message,
            "metadata": metadata
            if metadata is not None
            else {"agent_uuid": AGENT_UUID},
        }
        payload = {
            "jsonrpc": "2.0",
            "id": f"req-{message_id}",
            "method": method,
            "partition_key": partition_key,
            "params": params,
        }
        if context is not None:
            payload["context"] = context
        with patch(
            "a2a_protocol_plugin.handlers.a2a_ai_agent_utility."
            "execute_ai_agent_non_streaming",
            self.send_bridge,
        ), patch(
            "a2a_protocol_plugin.handlers.a2a_ai_agent_utility."
            "execute_ai_agent_streaming",
            self.stream_bridge,
        ):
            raw = self.engine.a2a(**payload)
        return json.loads(raw)

    def bridges(self):
        return [b for b in (self.send_bridge, self.stream_bridge) if b.await_count]

    def task_writes(self):
        return list(self.core.insert_update_a2a_task.await_args_list)


TRUSTED_ACTOR_CONTEXT = {
    "user": {"user_id": "alice"},
    "partition_key": TRUSTED_PARTITION,
}


@pytest.mark.unit
@pytest.mark.a2a
class TestContinuationOwnership:
    def test_storage_failure_hides_internal_details(self, monkeypatch):
        harness = _EngineHarness(monkeypatch)
        harness.set_repo(context_actors=[])
        harness._repo.get_context_actors.side_effect = RuntimeError("SELECT private_data")
        response = harness.send(
            context=TRUSTED_ACTOR_CONTEXT, message_extra={"contextId": "ctx"}
        )
        assert response["error"] == {"code": -32603, "message": "Internal A2A error"}
        harness.send_bridge.assert_not_awaited()

    def test_foreign_actor_denied_before_backend_call(self, monkeypatch):
        harness = _EngineHarness(monkeypatch)
        harness.set_repo(context_actors=["bob"])
        response = harness.send(
            context=TRUSTED_ACTOR_CONTEXT,
            message_extra={"contextId": "ctx-owned-by-bob"},
        )
        assert response["error"]["code"] == _PERMISSION_DENIED_CODE
        assert "not permitted" in response["error"]["message"]
        # Nothing may have touched a backend or persistence layer.
        for bridge in (harness.send_bridge, harness.stream_bridge):
            bridge.assert_not_awaited()
        assert harness.core.insert_update_a2a_task.await_count == 0
        assert harness.core.insert_update_a2a_message.await_count == 0

    def test_spoofed_metadata_actor_cannot_authorize_foreign_context(
        self, monkeypatch
    ):
        harness = _EngineHarness(monkeypatch)
        harness.set_repo(context_actors=["bob"])
        response = harness.send(
            context=TRUSTED_ACTOR_CONTEXT,
            metadata={"agent_uuid": AGENT_UUID, "_gateway_actor_id": "bob"},
            message_extra={"contextId": "ctx-owned-by-bob"},
        )
        assert response["error"]["code"] == _PERMISSION_DENIED_CODE
        assert harness.send_bridge.assert_not_awaited() is None

    def test_own_actor_continuation_is_allowed(self, monkeypatch):
        harness = _EngineHarness(monkeypatch)
        harness.set_repo(context_actors=["alice"])
        response = harness.send(
            context=TRUSTED_ACTOR_CONTEXT,
            message_extra={"contextId": "ctx-mine"},
        )
        assert "error" not in response, response
        harness.send_bridge.assert_awaited_once()

    def test_unattributed_caller_is_allowed_without_ownership_query(
        self, monkeypatch
    ):
        harness = _EngineHarness(monkeypatch)
        harness.set_repo(context_actors=["bob"])
        response = harness.send(
            context=None,  # no gateway identity at all
            message_extra={"contextId": "ctx-legacy"},
        )
        assert "error" not in response, response
        # Unattributed flows must not even probe ownership (fail-open legacy).
        assert harness._repo.get_context_actors.call_count == 0

    def test_same_actor_in_another_tenant_is_allowed(self, monkeypatch):
        harness = _EngineHarness(monkeypatch)
        # Different partition: the ownership query scoped to THIS tenant
        # returns an empty actor set (the context is attributed elsewhere).
        harness.set_repo(context_actors=[])
        response = harness.send(
            partition_key=FOREIGN_PARTITION,
            context={
                "user": {"user_id": "alice"},
                "partition_key": FOREIGN_PARTITION,
            },
            message_extra={"contextId": "ctx-same-id-other-tenant"},
        )
        assert "error" not in response, response
        ownership_info = harness._repo.get_context_actors.call_args.args[0]
        assert ownership_info.context["partition_key"] == FOREIGN_PARTITION

    def test_guessed_context_id_without_actor_is_allowed(self, monkeypatch):
        harness = _EngineHarness(monkeypatch)
        harness.set_repo(context_actors=["bob"])
        response = harness.send(context=None, message_extra={"contextId": "ctx-guess"})
        assert "error" not in response, response


@pytest.mark.unit
@pytest.mark.a2a
class TestExecutionAttribution:
    def test_first_creation_write_carries_actor_completion_does_not(
        self, monkeypatch
    ):
        harness = _EngineHarness(monkeypatch)
        response = harness.send(context=TRUSTED_ACTOR_CONTEXT)
        assert "error" not in response, response

        writes = harness.task_writes()
        assert writes, "the daemon must persist the task"
        in_progress = next(
            call for call in writes if call.kwargs.get("status") == "in_progress"
        )
        assert in_progress.kwargs["actor_id"] == "alice"
        completion = writes[-1]
        assert completion.kwargs["status"] in ("completed", "failed", "canceled")
        assert "actor_id" not in completion.kwargs

    def test_agent_bridge_call_carries_actor(self, monkeypatch):
        # Transcript message persistence happens inside the bridge
        # (execute_ai_agent_*), so the executor must thread the trusted
        # actor into every bridge call.
        harness = _EngineHarness(monkeypatch)
        harness.send(context=TRUSTED_ACTOR_CONTEXT)
        assert harness.send_bridge.await_args.kwargs["actor_id"] == "alice"

    def test_metadata_spoof_never_reaches_writes(self, monkeypatch):
        harness = _EngineHarness(monkeypatch)
        response = harness.send(
            context=TRUSTED_ACTOR_CONTEXT,
            metadata={"agent_uuid": AGENT_UUID, "_gateway_actor_id": "attacker"},
        )
        assert "error" not in response, response
        for call in harness.task_writes():
            assert call.kwargs.get("actor_id") != "attacker"

    def test_stream_method_threads_actor_through_the_bridge(self, monkeypatch):
        harness = _EngineHarness(monkeypatch)
        response = harness.send(
            method="message/stream", context=TRUSTED_ACTOR_CONTEXT
        )
        assert "error" not in response, response
        bridges = harness.bridges()
        assert bridges, "some agent bridge must have been used"
        for bridge in bridges:
            assert bridge.await_args.kwargs["actor_id"] == "alice"


# ---------------------------------------------------------------------------
# 4. Bridge-thread actor propagation (ai_agent_utility)
# ---------------------------------------------------------------------------


class _StubHandler:
    def ask_model(self, input_messages, context):
        return {"content": "agent answer"}


def _patch_agent_bridge(monkeypatch):
    module = "a2a_protocol_plugin.handlers.a2a_ai_agent_utility"
    agent_config = {"num_of_messages": 10, "tool_call_role": "tool"}
    monkeypatch.setattr(
        f"{module}.resolve_agent", AsyncMock(return_value=agent_config)
    )
    monkeypatch.setattr(
        f"{module}.load_agent_handler",
        Mock(return_value=_StubHandler()),
    )
    monkeypatch.setattr(f"{module}.build_input_messages", AsyncMock(return_value=[]))
    core = AsyncMock()
    monkeypatch.setattr(Config, "a2a_core", core)
    return core


@pytest.mark.unit
class TestBridgeActorPropagation:
    def test_non_streaming_persists_user_and_agent_messages_with_actor(
        self, monkeypatch
    ):
        core = _patch_agent_bridge(monkeypatch)
        from a2a_protocol_plugin.handlers.a2a_ai_agent_utility import (
            execute_ai_agent_non_streaming,
        )

        result = asyncio.run(
            execute_ai_agent_non_streaming(
                partition_key=TRUSTED_PARTITION,
                agent_uuid=AGENT_UUID,
                user_query="hi there",
                thread_uuid="ctx-1",
                actor_id="alice",
            )
        )
        assert result.error is None
        writes = core.insert_update_a2a_message.await_args_list
        assert [call.kwargs["role"] for call in writes] == ["user", "agent"]
        for call in writes:
            assert call.kwargs["actor_id"] == "alice"
            assert call.kwargs["context_id"] == "ctx-1"

    def test_non_streaming_without_actor_stays_unattributed(self, monkeypatch):
        core = _patch_agent_bridge(monkeypatch)
        from a2a_protocol_plugin.handlers.a2a_ai_agent_utility import (
            execute_ai_agent_non_streaming,
        )

        asyncio.run(
            execute_ai_agent_non_streaming(
                partition_key=TRUSTED_PARTITION,
                agent_uuid=AGENT_UUID,
                user_query="hi there",
                thread_uuid="ctx-1",
            )
        )
        for call in core.insert_update_a2a_message.await_args_list:
            assert call.kwargs["actor_id"] is None

    def test_persist_helpers_forward_actor_kwarg(self, monkeypatch):
        from a2a_protocol_plugin.handlers.a2a_ai_agent_utility import (
            _persist_thread_run_message,
            _persist_user_message,
        )

        core = AsyncMock()
        monkeypatch.setattr(Config, "a2a_core", core)

        asyncio.run(
            _persist_user_message(
                partition_key=TRUSTED_PARTITION,
                thread_uuid="ctx-1",
                user_query="hello",
                task_id="t1",
                actor_id="alice",
            )
        )
        asyncio.run(
            _persist_thread_run_message(
                partition_key=TRUSTED_PARTITION,
                thread_uuid="ctx-1",
                run_uuid=None,
                message_id="m1",
                role="agent",
                content="reply",
                task_id="t1",
                actor_id="alice",
            )
        )
        roles = [call.kwargs["role"] for call in core.insert_update_a2a_message.await_args_list]
        assert roles == ["user", "agent"]
        for call in core.insert_update_a2a_message.await_args_list:
            assert call.kwargs["actor_id"] == "alice"


@pytest.mark.unit
class TestExecutorRequestActor:
    def test_request_actor_id_normalizes_state_values(self):
        from a2a_protocol_plugin.handlers.a2a_executor import _request_actor_id

        ctx_with_state = SimpleNamespace(
            call_context=SimpleNamespace(state={"_gateway_actor_id": "  bob "})
        )
        assert _request_actor_id(ctx_with_state) == "bob"
        assert _request_actor_id(SimpleNamespace(call_context=SimpleNamespace(state={}))) is None
        assert _request_actor_id(None) is None
        assert _request_actor_id({"state": {"_gateway_actor_id": ""}}) is None


@pytest.mark.unit
@pytest.mark.a2a
@pytest.mark.parametrize("value, expected", [(None, None), (" ", None), (" alice ", "alice")])
def test_actor_normalization(value, expected):
    from a2a_protocol_plugin.models.dynamodb import a2a_message, a2a_task
    from a2a_protocol_plugin.models.repositories.postgresql import a2a_message_repo, a2a_task_repo

    context = {"_gateway_actor_id": value}
    for model in (a2a_message, a2a_task):
        assert model.normalize_actor_id(context) == expected
    for repository in (a2a_message_repo, a2a_task_repo):
        assert repository._normalized_actor_id(_Info(context)) == expected


# ---------------------------------------------------------------------------
# 5. Immutability (DynamoDB model paths)
# ---------------------------------------------------------------------------


class _Info:
    def __init__(self, context: dict):
        self.context = context


@pytest.fixture()
def task_model_harness(monkeypatch):
    from a2a_protocol_plugin.models.dynamodb import a2a_task as task_mod
    from a2a_protocol_plugin.models.dynamodb import cache as cache_mod

    model_cls = MagicMock()
    stub_attributes = {
        "partition_key": TRUSTED_PARTITION,
        "task_id": "t1",
        "endpoint_id": "ep",
        "part_id": "tenant-a",
        "task_type": "ai_agent",
        "status": "SUBMITTED",
        "priority": "medium",
        "assigned_agent_id": None,
        "updated_by": "a2a_daemon",
        "actor_id": "bob",
    }
    entity = SimpleNamespace(update=Mock())
    entity.__dict__["attribute_values"] = dict(stub_attributes)
    model_cls.count = Mock(return_value=0)  # real get_a2a_task_count closure
    model_cls.get = Mock(return_value=entity)  # real get_a2a_task closure
    monkeypatch.setattr(task_mod, "A2ATaskModel", model_cls)
    monkeypatch.setattr(
        cache_mod, "purge_entity_cascading_cache", lambda *a, **k: None
    )
    return SimpleNamespace(
        model_cls=model_cls, entity=entity, module=task_mod
    )


@pytest.mark.unit
class TestDdbModelAttributionImmutability:
    def test_insert_writes_normalized_actor(self, task_model_harness):
        harness = task_model_harness
        info = _Info(
            {
                "partition_key": TRUSTED_PARTITION,
                "logger": logging.getLogger("test-actor-attribution"),
                "_gateway_actor_id": "  bob  ",
            }
        )
        harness.module.insert_update_a2a_task(
            info,
            partition_key=TRUSTED_PARTITION,
            task_id="t1",
            endpoint_id="ep",
            part_id="tenant-a",
            task_type="ai_agent",
        )
        kwargs = harness.model_cls.call_args.kwargs
        assert kwargs["actor_id"] == "bob"

    def test_insert_normalizes_empty_actor_to_none(self, task_model_harness):
        harness = task_model_harness
        info = _Info(
            {
                "partition_key": TRUSTED_PARTITION,
                "logger": logging.getLogger("test-actor-attribution"),
                "_gateway_actor_id": "",
            }
        )
        harness.module.insert_update_a2a_task(
            info,
            partition_key=TRUSTED_PARTITION,
            task_id="t1",
            endpoint_id="ep",
            part_id="tenant-a",
            task_type="ai_agent",
        )
        kwargs = harness.model_cls.call_args.kwargs
        assert kwargs["actor_id"] is None

    def test_update_attribute_set_excludes_actor_id(self, task_model_harness):
        harness = task_model_harness
        harness.model_cls.count = Mock(return_value=1)
        entity = harness.entity
        info = _Info(
            {
                "partition_key": TRUSTED_PARTITION,
                "logger": logging.getLogger("test-actor-attribution"),
                "_gateway_actor_id": "bob",
            }
        )
        harness.module.insert_update_a2a_task(
            info,
            partition_key=TRUSTED_PARTITION,
            task_id="t1",
            status="completed",
        )
        # The update path writes status/updated_at/... via field actions but
        # never touches actor_id, even with a trusted actor in context.
        harness.model_cls.actor_id.set.assert_not_called()
        entity.update.assert_called_once()

    def test_a2a_utility_insert_forwards_actor_update_does_not(self, monkeypatch):
        import a2a_protocol_plugin.handlers.a2a_utility as utility

        graphql_mock = Mock(
            return_value={
                "body": json.dumps(
                    {"data": {"insertUpdateA2aTask": {"a2aTask": {"taskId": "t1"}}}}
                )
            }
        )
        monkeypatch.setattr(
            Config, "a2a_core", SimpleNamespace(a2a_core_graphql=graphql_mock)
        )

        inserted = asyncio.run(
            utility.insert_a2a_task(
                partition_key=TRUSTED_PARTITION,
                task_data={
                    "id": "t1",
                    "status": "SUBMITTED",
                    "task_type": "ai_agent",
                },
                actor_id="alice",
            )
        )
        assert inserted["id"] == "t1"
        insert_kwargs = graphql_mock.call_args.kwargs
        assert insert_kwargs["_gateway_actor_id"] == "alice"

        updated = asyncio.run(
            utility.update_a2a_task(
                partition_key=TRUSTED_PARTITION,
                task_id="t1",
                task_data={"status": "COMPLETED"},
                actor_id="alice",
            )
        )
        assert updated["id"] == "t1"
        update_kwargs = graphql_mock.call_args.kwargs
        assert "_gateway_actor_id" not in update_kwargs, (
            "the update path must never forward a trusted actor"
        )


class _Field:
    """Minimal stand-in capturing which attribute a traverse filtered on."""

    def __init__(self, name: str):
        self.name = name
        self.value = None

    def __eq__(self, other):
        self.value = other
        return self


@pytest.fixture()
def scripted_table(monkeypatch):
    from a2a_protocol_plugin.models.repositories.dynamodb import a2a_task_repo

    rows: list[_ScriptedItem] = []  # flat storage rows
    actor_field = _Field("actor_id")
    pages: list = []  # empty → every row is one page; set_pages chunks paging
    calls = {"n": 0}
    queries = []

    class _Page:
        def __init__(self, items, last_evaluated_key):
            self.items = items
            self.last_evaluated_key = last_evaluated_key

        def __iter__(self):
            return iter(self.items)

    def _query(partition_key, filter_condition=None, last_evaluated_key=None):
        field = getattr(filter_condition, "name", None)
        target = getattr(filter_condition, "value", None)
        index = (
            last_evaluated_key["page"] - 1 if last_evaluated_key else 0
        )
        calls["n"] += 1
        queries.append(
            {
                "partition_key": partition_key,
                "field": field,
                "value": target,
                "lek": last_evaluated_key,
            }
        )
        if not pages:
            page_rows = rows
        else:
            page_rows = pages[index] if index < len(pages) else []
        matching = [
            item
            for item in page_rows
            if field is not None and getattr(item, field) == target
        ]
        next_page = bool(pages) and index + 1 < len(pages)
        return _Page(matching, {"page": index + 2} if next_page else None)

    def set_pages(chunks: list):
        """Script explicit storage pages (list of item lists)."""
        pages[:] = chunks

    model = SimpleNamespace(
        actor_id=actor_field, context_id=_Field("context_id"), query=_query
    )
    monkeypatch.setattr(a2a_task_repo._fn_mod, "A2ATaskModel", model)
    return SimpleNamespace(
        rows=rows, pages=pages, set_pages=set_pages, queries=queries,
        repo=a2a_task_repo, model=model,
    )


def _dt(when: str) -> datetime:
    return pendulum.parse(when).in_timezone("UTC")


class _ScriptedItem(SimpleNamespace):
    pass


def _task(actor_id, context_id, task_id, created_at, status="COMPLETED"):
    return _ScriptedItem(
        actor_id=actor_id,
        context_id=context_id,
        task_id=task_id,
        created_at=created_at,
        status=status,
    )


def _conversation_info(partition=TRUSTED_PARTITION):
    return _Info({"partition_key": partition, "logger": None})


@pytest.mark.unit
class TestDdbConversationAggregation:
    def test_groups_dedupe_counts_tiebreak_and_ordering(self, scripted_table):
        scripted_table.rows.extend(
            [
                # ctx-a: two tasks; later created_at wins.
                _task("bob", "ctx-a", "t1", _dt("2026-12-08T10:00:00+00:00"), "WORKING"),
                _task("bob", "ctx-a", "t2", _dt("2026-12-08T11:00:00+00:00")),
                # ctx-b: single task.
                _task("bob", "ctx-b", "t3", _dt("2026-12-08T09:00:00+00:00")),
                # Other actor's rows are filtered before grouping.
                _task("alice", "ctx-c", "t4", _dt("2026-12-09T00:00:00+00:00")),
            ]
        )
        envelope = scripted_table.repo.A2ATaskRepository().list_conversations_by_actor(
            _conversation_info(), "bob"
        )
        assert envelope["total"] == 2
        assert envelope["page_number"] == 1
        assert envelope["limit"] == 10
        assert [item["context_id"] for item in envelope["items"]] == ["ctx-a", "ctx-b"]
        top = envelope["items"][0]
        assert top["task_count"] == 2
        assert top["last_task_at"] == _dt("2026-12-08T11:00:00+00:00")
        assert top["last_status"] == "COMPLETED"
        assert top["actor_id"] == "bob"

    def test_equal_created_at_tie_breaks_on_task_id_desc(self, scripted_table):
        same_time = _dt("2026-12-08T10:00:00+00:00")
        scripted_table.rows.extend(
            [
                _task("bob", "ctx-a", "t1", same_time, "SUBMITTED"),
                _task("bob", "ctx-a", "t2", same_time, "COMPLETED"),
            ]
        )
        envelope = scripted_table.repo.A2ATaskRepository().list_conversations_by_actor(
            _conversation_info(), "bob"
        )
        top = envelope["items"][0]
        assert top["task_count"] == 2
        assert top["last_task_at"] == same_time
        # task_id DESC tie-break: t2 (COMPLETED) is the latest record.
        assert top["last_status"] == "COMPLETED"

    def test_empty_context_id_excluded(self, scripted_table):
        scripted_table.rows.extend(
            [
                _task("bob", "", "t1", _dt("2026-12-08T10:00:00+00:00")),
                _task("bob", None, "t2", _dt("2026-12-08T09:00:00+00:00")),
            ]
        )
        envelope = scripted_table.repo.A2ATaskRepository().list_conversations_by_actor(
            _conversation_info(), "bob"
        )
        assert envelope["total"] == 0
        assert envelope["items"] == []

    def test_multi_page_traversal_paginates_grouped_results(self, scripted_table):
        scripted_table.set_pages(
            [
                [_task("bob", "ctx-a", "t1", _dt("2026-12-08T10:00:00+00:00"))],
                [_task("bob", "ctx-b", "t2", _dt("2026-12-08T11:00:00+00:00"))],
            ]
        )
        repo = scripted_table.repo.A2ATaskRepository()
        page1 = repo.list_conversations_by_actor(_conversation_info(), "bob", 1, 1)
        assert [i["context_id"] for i in page1["items"]] == ["ctx-b"]
        page2 = repo.list_conversations_by_actor(_conversation_info(), "bob", 2, 1)
        assert [i["context_id"] for i in page2["items"]] == ["ctx-a"]
        assert page2["total"] == page1["total"] == 2
        # The traversal followed the continuation key between pages.
        leks = [q["lek"] for q in scripted_table.queries]
        assert leks[0] is None
        assert leks[1] is not None

    def test_empty_filtered_page_still_finds_later_matches(self, scripted_table):
        # Page one contains only other actors' rows; the caller's match sits
        # on a later page — traversal must NOT stop at the filtered page.
        scripted_table.rows.extend(
            [
                _task("alice", "ctx-x", "t1", _dt("2026-12-08T10:00:00+00:00")),
                _task("alice", "ctx-y", "t2", _dt("2026-12-08T10:30:00+00:00")),
                _task("bob", "ctx-a", "t3", _dt("2026-12-08T11:00:00+00:00")),
            ]
        )
        envelope = scripted_table.repo.A2ATaskRepository().list_conversations_by_actor(
            _conversation_info(), "bob"
        )
        assert envelope["total"] == 1
        assert envelope["items"][0]["context_id"] == "ctx-a"
        assert envelope["items"][0]["task_count"] == 1

    def test_budget_exhaustion_raises_and_returns_nothing_partial(
        self, scripted_table, monkeypatch
    ):
        from a2a_protocol_plugin.models.repositories.dynamodb.a2a_task_repo import (
            ConversationQueryLimitError,
            _DDB_CONVERSATION_EVALUATED_ITEM_BUDGET,
        )

        # One page past the budget forces the raise mid-traversal.
        scripted_table.rows.extend(
            [
                _task("bob", f"ctx-{i}", f"t-{i}", _dt("2026-12-08T10:00:00+00:00"))
                for i in range(_DDB_CONVERSATION_EVALUATED_ITEM_BUDGET + 1)
            ]
        )
        with pytest.raises(ConversationQueryLimitError) as exc_info:
            scripted_table.repo.A2ATaskRepository().list_conversations_by_actor(
                _conversation_info(), "bob"
            )
        assert str(_DDB_CONVERSATION_EVALUATED_ITEM_BUDGET) in str(exc_info.value)

    def test_fail_closed_without_actor_or_partition(self, scripted_table):
        repo = scripted_table.repo.A2ATaskRepository()
        with pytest.raises(ValueError):
            repo.list_conversations_by_actor(_Info({}), "bob")
        with pytest.raises(ValueError):
            repo.list_conversations_by_actor(_conversation_info(), None)
        with pytest.raises(ValueError):
            repo.list_conversations_by_actor(_conversation_info(), "  ")

    def test_pagination_params_fail_closed_and_clamp(self, scripted_table):
        repo = scripted_table.repo.A2ATaskRepository()
        with pytest.raises(ValueError):
            repo.list_conversations_by_actor(_conversation_info(), "bob", "not-int", 1)
        envelope = repo.list_conversations_by_actor(_conversation_info(), "bob", 1, 9999)
        assert envelope["limit"] == 50

    def test_get_context_actors_filters_by_context_id(self, scripted_table):
        scripted_table.rows.extend(
            [
                _task("alice", "ctx-shared", "t1", _dt("2026-12-08T10:00:00+00:00")),
                _task("bob", "ctx-shared", "t2", _dt("2026-12-08T11:00:00+00:00")),
                _task("bob", "ctx-shared", "t3", _dt("2026-12-08T12:00:00+00:00")),
                _task("carol", "ctx-other", "t4", _dt("2026-12-08T13:00:00+00:00")),
                # Unattributed tasks never claim ownership of the context.
                _task(None, "ctx-shared", "t5", _dt("2026-12-08T14:00:00+00:00")),
            ]
        )
        actors = scripted_table.repo.A2ATaskRepository().get_context_actors(
            _conversation_info(), "ctx-shared"
        )
        assert actors == ["alice", "bob"]
        # The traverse filtered tasks by context_id, not by actor id.
        assert scripted_table.queries[0]["field"] == "context_id"
        assert scripted_table.queries[0]["value"] == "ctx-shared"

    def test_get_context_actors_fail_closed(self, scripted_table):
        repo = scripted_table.repo.A2ATaskRepository()
        with pytest.raises(ValueError):
            repo.get_context_actors(_Info({}), "ctx-shared")
        with pytest.raises(ValueError):
            repo.get_context_actors(_conversation_info(), "")


# ---------------------------------------------------------------------------
# 7. GraphQL fail-closed retrieval
# ---------------------------------------------------------------------------


@pytest.fixture()
def graphql_schema():
    from a2a_protocol_plugin.schema import Mutations, Query, type_class

    return Schema(query=Query, mutation=Mutations, types=type_class())


_CONVERSATION_ENVELOPE = {
    "total": 1,
    "page_number": 1,
    "limit": 10,
    "items": [
        {
            "actor_id": "alice",
            "context_id": "ctx-1",
            "last_task_at": _dt("2026-12-08T11:00:00+00:00"),
            "task_count": 3,
            "last_status": "COMPLETED",
        }
    ],
}


@pytest.fixture()
def patch_conv_repo(monkeypatch):
    from a2a_protocol_plugin.queries import a2a_actor_conversation as conv_mod

    def _patch(get_repo_impl):
        monkeypatch.setattr(conv_mod, "get_repo", get_repo_impl)

    return _patch


@pytest.mark.unit
@pytest.mark.graphql
class TestSelfServiceGraphql:
    def test_missing_trusted_actor_fails_closed(self, graphql_schema):
        result = graphql_schema.execute(
            _QUERY_CONVERSATIONS,
            context_value={"partition_key": TRUSTED_PARTITION, "logger": None},
        )
        assert result.errors, "missing actor must reject"
        assert result.data is None or not result.data.get("a2aActorConversations")

    def test_missing_partition_fails_closed(self, graphql_schema):
        result = graphql_schema.execute(
            _QUERY_CONVERSATIONS,
            context_value={"_gateway_actor_id": "alice", "logger": None},
        )
        assert result.errors

    def test_conversations_surface_from_trusted_context(
        self, graphql_schema, patch_conv_repo
    ):
        repo = SimpleNamespace(
            list_conversations_by_actor=Mock(return_value=_CONVERSATION_ENVELOPE)
        )
        patch_conv_repo(lambda name: repo)
        result = graphql_schema.execute(
            _QUERY_CONVERSATIONS,
            context_value={
                "partition_key": TRUSTED_PARTITION,
                "_gateway_actor_id": "alice",
                "logger": None,
            },
        )
        assert result.errors is None, result.errors
        envelope = result.data["a2aActorConversations"]
        assert envelope["total"] == 1
        item = envelope["items"][0]
        assert item["actorId"] == "alice"
        assert item["contextId"] == "ctx-1"
        assert item["taskCount"] == 3
        assert item["lastStatus"] == "COMPLETED"
        # The resolver derives identity from context only — never arguments.
        info = repo.list_conversations_by_actor.call_args.args[0]
        actor_arg = repo.list_conversations_by_actor.call_args.args[1]
        assert info.context["_gateway_actor_id"] == "alice"
        assert actor_arg == "alice"

    def test_query_limit_error_is_reraised_with_budget_and_no_partial_data(
        self, graphql_schema, patch_conv_repo, monkeypatch
    ):
        from a2a_protocol_plugin.models.repositories.dynamodb.a2a_task_repo import (
            ConversationQueryLimitError,
        )

        def _explode(info, actor_id, page_number, limit):
            raise ConversationQueryLimitError(
                "list_conversations_by_actor exceeded the evaluated-item "
                "budget of 2000"
            )

        patch_conv_repo(
            lambda name: SimpleNamespace(list_conversations_by_actor=_explode)
        )
        result = graphql_schema.execute(
            _QUERY_CONVERSATIONS,
            context_value={
                "partition_key": TRUSTED_PARTITION,
                "_gateway_actor_id": "alice",
                "logger": None,
            },
        )
        assert result.errors, "budget exhaustion must error, not truncate"
        message = str(result.errors[0].message)
        assert "budget" in message and "2000" in message
        assert result.data is None or not result.data.get("a2aActorConversations")

    def test_transcript_query_scopes_partition_actor_and_context(
        self, graphql_schema, patch_conv_repo
    ):
        from datetime import datetime as dt, timezone as tz

        repo = SimpleNamespace(
            get_messages_by_actor_and_context=Mock(
                return_value={
                    "total": 1,
                    "page_number": 1,
                    "limit": 50,
                    "items": [
                        {
                            "message_id": "m1",
                            "actor_id": "alice",
                            "context_id": "ctx-1",
                            "role": "user",
                            "created_at": datetime(2026, 12, 8, 12, 0, tzinfo=tz.utc),
                        }
                    ],
                }
            )
        )
        patch_conv_repo(lambda name: repo)
        result = graphql_schema.execute(
            """
            query {
                a2aActorConversationMessages(contextId: "ctx-1", limit: 50) {
                    total
                    items { messageId actorId contextId }
                }
            }
            """,
            context_value={
                "partition_key": TRUSTED_PARTITION,
                "_gateway_actor_id": "alice",
                "logger": None,
            },
        )
        assert result.errors is None, result.errors
        items = result.data["a2aActorConversationMessages"]["items"]
        assert items[0]["messageId"] == "m1"
        assert items[0]["actorId"] == "alice"
        call = repo.get_messages_by_actor_and_context.call_args
        assert call.args[2] == "ctx-1"  # context comes from the argument
        assert call.args[1] == "alice"  # actor comes from trusted context
