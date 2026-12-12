"""Native DynamoDB operations and optional isolated PostgreSQL integration."""

import copy
import logging
import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace
from uuid import uuid4

import pytest
from a2a.types import Task, TaskStatus

from a2a_protocol_plugin.handlers.a2a_executor import _task_state
from a2a_protocol_plugin.handlers.a2a_jsonrpc_bridge import sdk_response_to_dict
from a2a_protocol_plugin.handlers.async_task_repository import INTENT_KEY, SNAPSHOT_KEY
from a2a_protocol_plugin.handlers.config import Config


@pytest.fixture(params=["dynamodb", "postgresql"])
def repository(request, monkeypatch):
    if request.param == "dynamodb":
        moto = pytest.importorskip("moto")
        from a2a_protocol_plugin.models.dynamodb.a2a_task import A2ATaskModel
        from a2a_protocol_plugin.models.repositories.dynamodb import a2a_task_repo

        class IsolatedTaskModel(A2ATaskModel):
            class Meta(A2ATaskModel.Meta):
                table_name = "async-tasks-" + uuid4().hex
                region = "us-east-1"
                aws_access_key_id = "testing"
                aws_secret_access_key = "testing"
                host = None

        with moto.mock_aws():
            monkeypatch.setattr(a2a_task_repo._fn_mod, "A2ATaskModel", IsolatedTaskModel)
            monkeypatch.setattr(
                a2a_task_repo._fn_mod, "purge_cache",
                lambda: (lambda function: function),
            )
            IsolatedTaskModel.create_table(billing_mode="PAY_PER_REQUEST")
            yield a2a_task_repo.A2ATaskRepository()
        return

    database_url = os.getenv("A2A_ASYNC_TEST_POSTGRES_URL")
    if not database_url:
        pytest.skip("Set A2A_ASYNC_TEST_POSTGRES_URL for isolated PG integration")
    from sqlalchemy import create_engine
    from sqlalchemy.orm import scoped_session, sessionmaker

    from a2a_protocol_plugin.models.postgresql.a2a_task import A2ATaskModel
    from a2a_protocol_plugin.models.repositories.postgresql.a2a_task_repo import (
        A2ATaskPGRepository,
    )

    schema = "a2a_async_test_" + uuid4().hex
    base_engine = create_engine(database_url, connect_args={"connect_timeout": 5})
    with base_engine.begin() as connection:
        connection.exec_driver_sql(f'CREATE SCHEMA "{schema}"')
    engine = base_engine.execution_options(schema_translate_map={None: schema})
    session = scoped_session(sessionmaker(bind=engine))
    monkeypatch.setattr(Config, "DB_BACKEND", "postgresql")
    monkeypatch.setattr(Config, "db_session", session)
    native = A2ATaskPGRepository()
    monkeypatch.setattr(native, "_purge_cache", lambda *arguments: None)
    try:
        A2ATaskModel.__table__.create(engine)
        yield native
        assert not session.registry.has()
    finally:
        session.remove()
        with base_engine.begin() as connection:
            connection.exec_driver_sql(f'DROP SCHEMA "{schema}" CASCADE')
        base_engine.dispose()


def info(partition="ep#tenant-a"):
    return SimpleNamespace(context={
        "partition_key": partition,
        "_gateway_actor_id": "user-a",
        "logger": logging.getLogger("async-repositories"),
    })


def submission(task_id="a2a-async-test-1", partition="ep#tenant-a"):
    task = Task(
        id=task_id, context_id="context-1",
        status=TaskStatus(state=_task_state("SUBMITTED")),
        metadata={"executionMode": "async"},
    )
    return {
        "partition_key": partition, "task_id": task_id,
        "endpoint_id": "ep", "part_id": "tenant-a", "task_type": "async_task",
        "assigned_agent_id": "agent", "context_id": task.context_id,
        "status": "SUBMITTED", "priority": "medium",
        "input_data": {INTENT_KEY: {
            "fingerprint": "fingerprint", "actor_id": "user-a",
            "deadline": 1800000000.5,
        }},
        "output_data": {SNAPSHOT_KEY: sdk_response_to_dict(task)},
        "updated_by": "a2a_async",
    }


def test_atomic_reservation_does_not_overwrite_existing_input(repository):
    row, created = repository.reserve_async(info(), **submission())
    assert created
    assert row["actor_id"] == "user-a"
    duplicate = submission()
    duplicate["input_data"] = {INTENT_KEY: {"fingerprint": "different"}}
    repeated, created = repository.reserve_async(info(), **duplicate)
    assert not created
    assert repeated["input_data"][INTENT_KEY]["fingerprint"] == "fingerprint"


def test_concurrent_reservations_have_one_winner(repository):
    gate = threading.Barrier(6)

    def reserve(index):
        gate.wait(timeout=5)
        return repository.reserve_async(info(), **submission())[1]

    with ThreadPoolExecutor(max_workers=6) as pool:
        results = list(pool.map(reserve, range(6)))
    assert results.count(True) == 1


def test_terminal_transition_cannot_be_resurrected(repository):
    repository.reserve_async(info(), **submission())
    for status, expected in (
        ("WORKING", True), ("CANCELED", True),
        ("COMPLETED", False), ("WORKING", False),
    ):
        changed = repository.save_async(
            info(), task_id="a2a-async-test-1", status=status,
            output_data={"state": status},
        )
        assert changed is expected
    row = repository.get_async(partition_key="ep#tenant-a", task_id="a2a-async-test-1")
    assert row["status"] == "CANCELED"
    assert row["output_data"] == {"state": "CANCELED"}
    assert row["completed_at"] is not None


def test_approval_requires_current_input_interruption(repository):
    original = submission()
    repository.reserve_async(info(), **original)

    def save(status, expected=None):
        return repository.save_async(
            info(), task_id=original["task_id"], status=status,
            output_data={"state": status}, expected_status=expected,
        )

    assert save("INPUT_REQUIRED")
    assert save("WORKING", "INPUT_REQUIRED")
    assert not save("WORKING", "INPUT_REQUIRED")
    assert save("AUTH_REQUIRED")
    assert not save("WORKING", "INPUT_REQUIRED")
    assert save("CANCELED", "AUTH_REQUIRED")
    assert not save("WORKING", "CANCELED")
    stored = repository.get_async(partition_key="ep#tenant-a", task_id=original["task_id"])
    assert stored["output_data"] == {"state": "CANCELED"}


def test_concurrent_terminal_decisions_have_one_winner(repository):
    repository.reserve_async(info(), **submission())
    gate = threading.Barrier(3)

    def finish(status):
        gate.wait(timeout=5)
        return repository.save_async(
            info(), task_id="a2a-async-test-1", status=status,
            output_data={"state": status},
        )

    with ThreadPoolExecutor(max_workers=3) as pool:
        results = list(pool.map(finish, ("CANCELED", "COMPLETED", "FAILED")))
    assert results.count(True) == 1


def test_async_operations_scope_every_read_and_write(repository):
    original = submission()
    repository.reserve_async(info(), **original)
    assert repository.get_async(
        partition_key="ep#other-tenant", task_id=original["task_id"]
    ) is None
    assert not repository.save_async(
        info("ep#other-tenant"), task_id=original["task_id"], status="COMPLETED",
        output_data={"content": "forged"},
    )
    stored = repository.get_async(
        partition_key=original["partition_key"], task_id=original["task_id"]
    )
    assert stored["status"] == "SUBMITTED"
    assert stored["input_data"] == original["input_data"]


def test_progress_replaces_snapshot_and_preserves_work_intent(repository):
    original = submission()
    repository.reserve_async(info(), **original)
    task = copy.deepcopy(original["output_data"][SNAPSHOT_KEY])
    task["status"]["state"] = "TASK_STATE_WORKING"
    assert repository.save_async(
        info(), task_id=original["task_id"], status="WORKING",
        output_data={SNAPSHOT_KEY: task},
    )
    row = repository.get_async(
        partition_key=original["partition_key"], task_id=original["task_id"]
    )
    assert row["input_data"] == original["input_data"]
    assert row["actor_id"] == "user-a"
    assert row["output_data"][SNAPSHOT_KEY] == task


def test_legacy_upsert_cannot_bypass_async_terminal_fence(repository):
    original = submission()
    repository.reserve_async(info(), **original)
    repository.save_async(
        info(), task_id=original["task_id"], status="CANCELED", output_data={}
    )
    with pytest.raises(ValueError, match="lifecycle"):
        repository.insert_update(info(), **original)
    assert repository.get_async(
        partition_key=original["partition_key"], task_id=original["task_id"]
    )["status"] == "CANCELED"


def test_async_gateway_lifecycle_uses_native_repository(repository, monkeypatch):
    from a2a_protocol_plugin.handlers.async_task_repository import AsyncTaskRepository
    from a2a_protocol_plugin.tests.test_async_tasks import Harness

    backend = "postgresql" if repository.__class__.__name__ == (
        "A2ATaskPGRepository"
    ) else "dynamodb"
    current = Harness(monkeypatch)
    monkeypatch.setattr(Config, "DB_BACKEND", backend)
    monkeypatch.setattr(
        "a2a_protocol_plugin.handlers.async_task_repository.get_repo",
        lambda entity: repository,
    )
    current.service.repository = AsyncTaskRepository()
    try:
        accepted = current.send()
        assert "error" not in accepted, accepted
        task_id = accepted["result"]["id"]
        persisted = repository.get_async(
            partition_key="ep#tenant-a", task_id=task_id
        )
        assert persisted["actor_id"] == "user-a"
        assert current.started.wait(1)
        assert "error" in current.observe(task_id, actor="other-user")
        current.release.set()
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline:
            observed = current.observe(task_id)
            assert "error" not in observed, observed
            state = observed["result"]["status"]["state"]
            if state == "TASK_STATE_COMPLETED":
                break
            time.sleep(0.01)
        else:
            pytest.fail(f"Task did not complete: {observed!r}")
        parts = observed["result"]["artifacts"][0]["parts"]
        assert parts[0]["text"] == "finished"
        assert {"data": {"answer": 42}} in parts
        assert current.invocations == 1
    finally:
        current.close()
