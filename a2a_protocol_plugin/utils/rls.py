# -*- coding: utf-8 -*-
"""Row-Level Security (RLS) helpers for the A2A Protocol Plugin.

Re-exports ``set_rls_context`` and ``create_rls_policies`` from
``silvaengine_daemon.rls`` with A2A-specific table names, and adds the
fail-closed pool reset the A2A tables need.
"""
from __future__ import print_function

__author__ = "bibow"

import asyncio
import logging
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Callable, Optional

from sqlalchemy import event

from silvaengine_daemon.rls import set_rls_context, create_rls_policies

logger = logging.getLogger(__name__)

# A2A table names for RLS policy creation
_RLS_TABLES = [
    "a2a_agents",
    "a2a_messages",
    "a2a_settings",
    "a2a_tasks",
]


def reset_session_settings(
    dbapi_connection: Any,
    connection_record: Any,
    reset_state: Any = None,
) -> None:
    """Pool ``reset`` receiver: wipe the connection's session settings.

    Runs on checkin so a pooled connection never carries the previous
    request's ``app.tenant_id`` into the next one. Without this, a task
    write that lands on a recycled connection would be evaluated against
    another tenant's RLS context.

    ``reset_state`` is optional because SQLAlchemy 1.4 (still allowed by
    ``pyproject.toml``) fires the ``reset`` event with only two arguments.
    """
    if reset_state is not None and getattr(reset_state, "terminate_only", False):
        return
    try:
        dbapi_connection.rollback()
        cursor = dbapi_connection.cursor()
        try:
            cursor.execute("RESET ALL")
        finally:
            cursor.close()
        dbapi_connection.commit()
    except Exception as exc:  # noqa: BLE001 -- a dirty connection is discarded
        if connection_record is not None:
            connection_record.invalidate(e=exc)
        logger.error("RLS pool reset failed; connection invalidated: %s", exc)


def install_pool_reset(engine: Any) -> None:
    """Install the fail-closed checkin reset on an engine's pool."""
    event.listens_for(engine, "reset")(reset_session_settings)


def restate_tenant(partition_key: Optional[str]) -> None:
    """Re-arm the RLS tenant on this thread's session.

    A repository commits mid-request, which returns the connection to the
    pool where the checkin reset wiped ``app.tenant_id``. Every later
    read or write on this thread must re-state its own tenant, otherwise
    it runs tenantless under FORCE RLS and matches nothing.
    """
    if not partition_key:
        return
    try:
        from ..handlers.config import Config

        session = Config.db_session
        if session is not None:
            set_rls_context(session, partition_key)
    except Exception:
        # Fail closed: an un-armed context matches no rows at all.
        pass


def run_tenant_scoped(partition_key: Optional[str], fn: Callable[[], Any]) -> Any:
    """Run ``fn`` on a thread whose PG session is armed for, and released by, this call.

    DEF-A2A-RLS (2026-11-20): ``Graphql.execute`` runs resolvers on a fresh
    thread whenever an event loop is already running (always, under the async
    executor). Arming and removing the *caller's* session therefore missed the
    thread that actually ran the SQL, left its last transaction open until GC,
    and wiped the caller's own tenant context. With no running loop on the
    thread used here, ``Graphql.execute`` runs the resolvers in-thread, so the
    arm / remove pair below brackets the session that does the work.
    """
    from ..handlers.config import Config

    def _scoped() -> Any:
        is_pg = Config.DB_BACKEND == "postgresql"
        if partition_key and is_pg:
            Config._set_rls_context(partition_key)
        try:
            return fn()
        finally:
            if is_pg and Config.db_session:
                Config.db_session.remove()

    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return _scoped()
    with ThreadPoolExecutor(max_workers=1) as pool:
        return pool.submit(_scoped).result()


__all__ = [
    "set_rls_context",
    "create_rls_policies",
    "install_pool_reset",
    "run_tenant_scoped",
    "reset_session_settings",
    "restate_tenant",
    "_RLS_TABLES",
]
