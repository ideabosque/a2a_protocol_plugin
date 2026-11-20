"""Tenant isolation for internal GraphQL calls made by SDK worker threads."""

import asyncio
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace

from a2a_protocol_plugin.handlers.a2a_core import A2ACore
from a2a_protocol_plugin.handlers.config import Config


def test_internal_graphql_scopes_and_releases_its_pg_session(monkeypatch):
    calls = []
    session = SimpleNamespace(remove=lambda: calls.append("remove"))
    monkeypatch.setattr(Config, "DB_BACKEND", "postgresql")
    monkeypatch.setattr(Config, "db_session", session)
    monkeypatch.setattr(
        Config,
        "_set_rls_context",
        classmethod(
            lambda cls, partition: calls.append(("tenant", partition))
        ),
    )
    core = A2ACore.__new__(A2ACore)

    def execute(schema, **params):
        calls.append(("execute", params["context"]["partition_key"]))
        return {"data": {"a2aTask": None}}

    monkeypatch.setattr(core, "execute", execute)
    result = core.a2a_core_graphql(
        partition_key="analytics-brief-qa#acceptance", query="{ping}"
    )

    assert result == {"data": {"a2aTask": None}}
    assert calls == [
        ("tenant", "analytics-brief-qa#acceptance"),
        ("execute", "analytics-brief-qa#acceptance"),
        "remove",
    ]


def test_internal_graphql_releases_the_pg_session_on_failure(monkeypatch):
    calls = []
    session = SimpleNamespace(remove=lambda: calls.append("remove"))
    monkeypatch.setattr(Config, "DB_BACKEND", "postgresql")
    monkeypatch.setattr(Config, "db_session", session)
    monkeypatch.setattr(
        Config, "_set_rls_context", classmethod(lambda cls, partition: None)
    )
    core = A2ACore.__new__(A2ACore)

    def execute(schema, **params):
        raise RuntimeError("write failed")

    monkeypatch.setattr(core, "execute", execute)
    try:
        core.a2a_core_graphql(partition_key="tenant#part", query="{ping}")
    except RuntimeError as error:
        assert str(error) == "write failed"
    else:
        raise AssertionError("The persistence failure must not be hidden")
    assert calls == ["remove"]


def test_direct_task_write_scopes_and_releases_its_pg_session(monkeypatch):
    calls = []
    session = SimpleNamespace(remove=lambda: calls.append("remove"))
    monkeypatch.setattr(Config, "DB_BACKEND", "postgresql")
    monkeypatch.setattr(Config, "db_session", session)
    monkeypatch.setattr(
        Config,
        "_set_rls_context",
        classmethod(lambda cls, partition: calls.append(("tenant", partition))),
    )
    core = A2ACore.__new__(A2ACore)

    def execute(schema, **params):
        calls.append(("execute", params["context"]["partition_key"]))
        return {"data": {"insertUpdateA2aTask": {"a2aTask": {"taskId": "task-1"}}}}

    monkeypatch.setattr(core, "execute", execute)
    with ThreadPoolExecutor(max_workers=1) as pool:
        result = pool.submit(
            lambda: asyncio.run(
                core.insert_update_a2a_task(
                    partition_key="analytics-brief-qa#acceptance",
                    task_id="task-1",
                    status="FAILED",
                )
            )
        ).result()

    assert result["data"]["insertUpdateA2aTask"]["a2aTask"]["taskId"] == "task-1"
    assert calls == [
        ("tenant", "analytics-brief-qa#acceptance"),
        ("execute", "analytics-brief-qa#acceptance"),
        "remove",
    ]


def test_internal_graphql_runs_resolvers_on_the_thread_it_scopes(monkeypatch):
    """Under a running loop the arm / execute / remove must share one thread
    that has no running loop, so Graphql.execute resolves in-thread."""
    import threading

    calls = []
    session = SimpleNamespace(
        remove=lambda: calls.append(("remove", threading.get_ident()))
    )
    monkeypatch.setattr(Config, "DB_BACKEND", "postgresql")
    monkeypatch.setattr(Config, "db_session", session)
    monkeypatch.setattr(
        Config,
        "_set_rls_context",
        classmethod(
            lambda cls, partition: calls.append(("tenant", threading.get_ident()))
        ),
    )
    core = A2ACore.__new__(A2ACore)

    def execute(schema, **params):
        try:
            asyncio.get_running_loop()
            loop_running = True
        except RuntimeError:
            loop_running = False
        calls.append(("execute", threading.get_ident(), loop_running))
        return {"data": {}}

    monkeypatch.setattr(core, "execute", execute)

    async def caller():
        result = core.a2a_core_graphql(partition_key="t#p", query="{ping}")
        return result, threading.get_ident()

    result, caller_thread = asyncio.run(caller())

    assert result == {"data": {}}
    (tag1, armed), (tag2, executed, loop_running), (tag3, removed) = calls
    assert (tag1, tag2, tag3) == ("tenant", "execute", "remove")
    assert armed == executed == removed != caller_thread
    assert loop_running is False


def test_pool_reset_accepts_the_sqlalchemy_14_two_argument_call():
    from a2a_protocol_plugin.utils.rls import reset_session_settings

    executed = []

    class Cursor:
        def execute(self, sql):
            executed.append(sql)

        def close(self):
            executed.append("close")

    class Conn:
        def rollback(self):
            executed.append("rollback")

        def cursor(self):
            return Cursor()

        def commit(self):
            executed.append("commit")

    reset_session_settings(Conn(), None)

    assert executed == ["rollback", "RESET ALL", "close", "commit"]
