# -*- coding: utf-8 -*-
"""PostgreSQL round-trip coverage for actor attribution (plan §7).

Gated the same way as test_postgresql_backend.py: the tests only run when
``db_backend=postgresql`` is configured in tests/.env with a reachable
database. Everything here runs against the real repositories.
"""
from __future__ import annotations

import os

import pytest
from dotenv import load_dotenv

load_dotenv()

pytestmark = pytest.mark.skipif(
    os.getenv("db_backend", "dynamodb").lower() != "postgresql",
    reason="PG integration tests require db_backend=postgresql in tests/.env",
)

from sqlalchemy import text  # noqa: E402

from a2a_protocol_plugin.handlers.config import Config  # noqa: E402
from a2a_protocol_plugin.models.repositories import register_a2a_repos
from silvaengine_daemon.repositories import (  # noqa: E402
    clear_registry,
    get_repo,
)


def _pg_reachable() -> bool:
    import socket

    host = os.getenv("PG_HOST", "localhost")
    port = int(os.getenv("PG_PORT", "5432"))
    try:
        with socket.create_connection((host, port), timeout=2):
            return True
    except OSError:
        return False


pytestmark = [
    pytest.mark.skipif(
        not _pg_reachable(),
        reason="PG integration tests also require a reachable PostgreSQL server",
    )
]

__author__ = "SilvaEngine Team"

_PARTITION_A = "test-endpoint#test-part"


def _pg_url() -> str:
    if os.getenv("DATABASE_URL"):
        return os.getenv("DATABASE_URL")
    return (
        f"postgresql+psycopg2://{os.getenv('PG_USER', 'silvaengine')}:"
        f"{os.getenv('PG_PASSWORD', 'silvaengine')}@"
        f"{os.getenv('PG_HOST', 'localhost')}:{os.getenv('PG_PORT', '5432')}/"
        f"{os.getenv('PG_DB', 'silvaengine')}"
    )


@pytest.fixture()
def db_session():
    """Fresh Config.db_session per test, mirroring test_postgresql_backend."""
    Config.DB_BACKEND = "postgresql"
    Config._initialize_db_session(
        {
            "db_host": os.getenv("PG_HOST", "localhost"),
            "db_port": os.getenv("PG_PORT", "5432"),
            "db_user": os.getenv("PG_USER", "silvaengine"),
            "db_password": os.getenv("PG_PASSWORD", "silvaengine"),
            "db_schema": os.getenv("PG_DB", "silvaengine"),
        }
    )
    clear_registry()
    # clear_registry() resets resolved instances but keeps entity specs;
    # register_a2a_repos() is idempotent and re-arms the backend resolver
    # (Config.DB_BACKEND, set above) after a previous clear.
    register_a2a_repos()
    yield Config.db_session
    try:
        Config.db_session.remove()
    except Exception:
        pass
    try:
        Config.db_session.get_bind().dispose()
    except Exception:
        pass
    Config.db_session = None


@pytest.fixture()
def clean_repos(db_session):
    """Truncate the a2a tables (test databases only) before each test."""
    clear_registry()
    register_a2a_repos()
    from sqlalchemy import create_engine as _ce

    eng = _ce(_pg_url(), pool_pre_ping=True, isolation_level="AUTOCOMMIT")
    with eng.connect() as c:
        database = c.execute(text("SELECT current_database()")).scalar() or ""
        if "test" not in database.lower() and os.getenv(
            "A2A_PG_TEST_ALLOW_TRUNCATE"
        ) != "1":
            eng.dispose()
            pytest.skip(
                f"Refusing to TRUNCATE a2a tables in non-test database "
                f"{database!r}; use a *test* database or set "
                f"A2A_PG_TEST_ALLOW_TRUNCATE=1"
            )
        c.execute(text("SET LOCAL statement_timeout = 10000"))
        for t in ("a2a_messages", "a2a_tasks", "a2a_agents", "a2a_settings"):
            c.execute(text(f"TRUNCATE TABLE {t} RESTART IDENTITY CASCADE"))
    eng.dispose()
    yield


def _info(partition: str, actor: str | None):
    context = {"partition_key": partition, "logger": None}
    if actor is not None:
        context["_gateway_actor_id"] = actor
    return type(
        "Info", (), {"context": context}
    )()


@pytest.mark.integration
class TestActorAttributionPG:
    def test_task_actor_round_trip_and_immutability(self, clean_repos, db_session):
        repo = get_repo("a2a_task")
        created = repo.insert_update(
            _info(_PARTITION_A, "alice"),
            endpoint_id="test-endpoint",
            part_id="test-part",
            task_type="ai_agent",
            status="submitted",
            context_id="ctx-1",
            updated_by="test",
        )
        assert created["actor_id"] == "alice"
        task_id = created["task_id"]

        # Updates (other actor, no actor, or spoof attempt) never transfer.
        updated = repo.insert_update(
            _info(_PARTITION_A, "bob"),
            task_id=task_id,
            status="completed",
            updated_by="test",
        )
        assert updated["actor_id"] == "alice"
        fetched = repo.get(partition_key=_PARTITION_A, task_id=task_id)
        assert fetched is not None

        rows = db_session.execute(
            text("SELECT actor_id FROM a2a_tasks WHERE task_id = :tid"),
            {"tid": task_id},
        ).fetchall()
        assert [r[0] for r in rows] == ["alice"]
        repo.delete(_info(_PARTITION_A, "alice"), task_id=task_id)

    def test_list_conversations_by_actor_groups_scoped(self, clean_repos, db_session):
        repo = get_repo("a2a_task")
        alice = _info(_PARTITION_A, "alice")
        for i, context in enumerate(("ctx-1", "ctx-1", "ctx-2")):
            repo.insert_update(
                alice,
                endpoint_id="test-endpoint",
                part_id="test-part",
                task_type="ai_agent",
                status="completed",
                task_id=f"t-{i}",
                context_id=context,
                updated_by="test",
            )
        repo.insert_update(
            _info(_PARTITION_A, "bob"),
            endpoint_id="test-endpoint",
            part_id="test-part",
            task_type="ai_agent",
            status="completed",
            task_id="t-bob",
            context_id="ctx-3",
            updated_by="test",
        )
        repo.insert_update(
            # Same actor id, different tenant: no cross-partition bleed.
            _info("test-endpoint#other-part", "alice"),
            endpoint_id="test-endpoint",
            part_id="other-part",
            task_type="ai_agent",
            status="completed",
            task_id="t-tenant-b",
            context_id="ctx-9",
            updated_by="test",
        )

        envelope = repo.list_conversations_by_actor(alice, "alice")
        assert envelope["total"] == 2
        counts = {i["context_id"]: i["task_count"] for i in envelope["items"]}
        assert counts == {"ctx-1": 2, "ctx-2": 1}
        assert repo.list_conversations_by_actor(
            _info("test-endpoint#other-part", "alice"), "alice"
        )["total"] == 1
        assert repo.list_conversations_by_actor(alice, "bob")["total"] == 1
        repo.delete(alice, task_id="t-0")
        repo.delete(alice, task_id="t-1")
        repo.delete(alice, task_id="t-2")
        repo.delete(_info(_PARTITION_A, "bob"), task_id="t-bob")
        repo.delete(
            _info("test-endpoint#other-part", "alice"), task_id="t-tenant-b"
        )

    def test_message_actor_round_trip_and_transcript_scope(
        self, clean_repos, db_session
    ):
        repo = get_repo("a2a_message")
        created = repo.insert_update(
            _info(_PARTITION_A, "alice"),
            endpoint_id="test-endpoint",
            part_id="test-part",
            from_agent_id="user",
            to_agent_id="agent",
            message_type="request",
            role="user",
            context_id="ctx-1",
            payload={"content": "hi"},
            status="delivered",
        )
        assert created["actor_id"] == "alice"
        msg_id = created["message_id"]

        repo.insert_update(
            _info(_PARTITION_A, "bob"),
            endpoint_id="test-endpoint",
            part_id="test-part",
            from_agent_id="agent",
            to_agent_id="user",
            message_type="response",
            role="agent",
            context_id="ctx-1",
            payload={"content": "hello"},
            status="delivered",
        )

        rows = db_session.execute(
            text("SELECT actor_id FROM a2a_messages WHERE message_id = :mid"),
            {"mid": msg_id},
        ).fetchall()
        assert [r[0] for r in rows] == ["alice"]

        transcript = repo.get_messages_by_actor_and_context(
            _info(_PARTITION_A, "alice"), "alice", "ctx-1"
        )
        assert transcript["total"] == 1
        assert transcript["items"][0]["message_id"] == msg_id
        assert repo.get_messages_by_actor_and_context(
            _info(_PARTITION_A, "bob"), "bob", "ctx-1"
        )["total"] == 1

        # A later update of alice's row (delivered retry etc.) keeps her.
        repo.insert_update(
            _info(_PARTITION_A, "carol"),
            message_id=msg_id,
            status="delivered",
        )
        rows = db_session.execute(
            text("SELECT actor_id FROM a2a_messages WHERE message_id = :mid"),
            {"mid": msg_id},
        ).fetchall()
        assert [r[0] for r in rows] == ["alice"]
        repo.delete(_info(_PARTITION_A, "alice"), message_id=msg_id)
