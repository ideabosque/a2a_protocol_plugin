# -*- coding: utf-8 -*-
"""PostgreSQL repository for A2ATask entity.

Implements the EntityRepository contract using SQLAlchemy queries
against the PostgreSQL A2ATaskModel (table: a2a_tasks).

Secondary indexes:
  idx_a2a_tasks_partition_status
  idx_a2a_tasks_partition_priority

Completion timestamp: when status transitions to a terminal state
(COMPLETED, FAILED, CANCELED, REJECTED), completed_at is set, mirroring
the DynamoDB insert_update_a2a_task behavior.
"""
from __future__ import print_function

__author__ = "bibow"

import traceback
import uuid
from typing import Any, Dict, Optional

import pendulum
from graphene import ResolveInfo
from sqlalchemy import func, distinct

from ....handlers.config import Config
from ....types.a2a_task import A2ATaskListType, A2ATaskType
from ....utils.rls import restate_tenant
from silvaengine_daemon.normalization import normalize_to_json
from silvaengine_daemon.repositories.postgresql.base import normalize_row
from ...postgresql.a2a_task import A2ATaskModel
from silvaengine_daemon.repositories.base import EntityRepository


_TERMINAL_STATUSES = {"COMPLETED", "FAILED", "CANCELED", "REJECTED"}

_MAX_ACTOR_PAGE_LIMIT = 50


def _normalized_actor_id(info: ResolveInfo) -> Optional[str]:
    """Normalize the trusted gateway actor identity (absent/empty -> None)."""
    context = info.context if info is not None else None
    value = context.get("_gateway_actor_id") if context else None
    return str(value or "").strip() or None


def _truncated(value: Any, max_length: int = 255) -> Optional[str]:
    if value is None:
        return None
    return str(value).strip()[:max_length] or None


class A2ATaskPGRepository(EntityRepository):
    """PostgreSQL repository for A2ATask entity."""

    def get_async(self, *, partition_key, task_id):
        try:
            return self.get(partition_key=partition_key, task_id=task_id)
        finally:
            Config.db_session.remove()

    def reserve_async(self, info, **kwargs):
        from sqlalchemy.dialects.postgresql import insert

        partition_key = kwargs["partition_key"]
        session = Config.db_session
        now = pendulum.now("UTC")
        try:
            restate_tenant(partition_key)
            statement = insert(A2ATaskModel).values(
                **kwargs, actor_id=_normalized_actor_id(info),
                created_at=now, updated_at=now,
                created_at_sdk=now, last_modified=now,
            ).on_conflict_do_nothing(
                index_elements=["partition_key", "task_id"]
            ).returning(A2ATaskModel.task_id)
            created = session.execute(statement).scalar_one_or_none() is not None
            session.commit()
            restate_tenant(partition_key)
            row = self.get(partition_key=partition_key, task_id=kwargs["task_id"])
            self._purge_cache(info, partition_key, kwargs["task_id"])
            return row, created
        except Exception:
            session.rollback()
            raise
        finally:
            Config.db_session.remove()

    def save_async(self, info, *, task_id, status, output_data, expected_status=None):
        from ....handlers.async_task_repository import LIVE_STATUSES

        partition_key = info.context["partition_key"]
        session = Config.db_session
        now = pendulum.now("UTC")
        values = {
            "status": status, "output_data": output_data,
            "updated_at": now, "last_modified": now,
        }
        if status in _TERMINAL_STATUSES:
            values["completed_at"] = now
        try:
            restate_tenant(partition_key)
            query = session.query(A2ATaskModel).filter(
                A2ATaskModel.partition_key == partition_key,
                A2ATaskModel.task_id == task_id,
                A2ATaskModel.task_type == "async_task",
                A2ATaskModel.status.in_(LIVE_STATUSES),
            )
            if expected_status is not None:
                query = query.filter(A2ATaskModel.status == expected_status)
            changed = query.update(values, synchronize_session=False)
            session.commit()
            self._purge_cache(info, partition_key, task_id)
            return bool(changed)
        except Exception:
            session.rollback()
            raise
        finally:
            Config.db_session.remove()

    @property
    def entity_type(self) -> str:
        return "a2a_task"

    def get(self, **keys: Any) -> Optional[Dict[str, Any]]:
        partition_key = keys.get("partition_key")
        task_id = keys.get("task_id")
        if not partition_key or not task_id:
            return None
        restate_tenant(partition_key)
        session = Config.db_session
        row = (
            session.query(A2ATaskModel)
            .filter(
                A2ATaskModel.partition_key == partition_key,
                A2ATaskModel.task_id == task_id,
            )
            .first()
        )
        return normalize_row(row) if row else None

    def count(self, **keys: Any) -> int:
        partition_key = keys.get("partition_key")
        task_id = keys.get("task_id")
        if not partition_key or not task_id:
            return 0
        restate_tenant(partition_key)
        session = Config.db_session
        return (
            session.query(A2ATaskModel)
            .filter(
                A2ATaskModel.partition_key == partition_key,
                A2ATaskModel.task_id == task_id,
            )
            .count()
        )

    def list(self, info: ResolveInfo, **filters: Any) -> Any:
        """Return paginated a2a_task list matching the GraphQL connection shape."""
        session = Config.db_session
        partition_key = info.context.get("partition_key")
        restate_tenant(partition_key)

        page_number = filters.get("page_number", 1)
        limit = filters.get("limit", 10)
        status = filters.get("status")
        priority = filters.get("priority")
        task_type = filters.get("task_type")
        assigned_agent_id = filters.get("assigned_agent_id")

        query = session.query(A2ATaskModel)
        if partition_key:
            query = query.filter(A2ATaskModel.partition_key == partition_key)
        if status:
            query = query.filter(A2ATaskModel.status == status)
        if priority:
            query = query.filter(A2ATaskModel.priority == priority)
        if task_type:
            query = query.filter(A2ATaskModel.task_type.ilike(f"%{task_type}%"))
        if assigned_agent_id:
            query = query.filter(
                A2ATaskModel.assigned_agent_id == assigned_agent_id
            )

        total = query.count()
        offset = (page_number - 1) * limit
        rows = (
            query.order_by(A2ATaskModel.updated_at.desc())
            .offset(offset)
            .limit(limit)
            .all()
        )

        a2a_task_list = [self.get_type(info, row) for row in rows]
        return A2ATaskListType(a2a_task_list=a2a_task_list, total=total)

    def insert_update(
        self, info: ResolveInfo, **kwargs: Any
    ) -> Optional[Dict[str, Any]]:
        session = Config.db_session
        logger = info.context.get("logger")
        partition_key = kwargs.get("partition_key") or info.context.get(
            "partition_key"
        )
        task_id = kwargs.get("task_id")

        if str(task_id or "").startswith("a2a-async-"):
            raise ValueError("Async tasks must be updated through their lifecycle")

        if not task_id:
            task_id = str(uuid.uuid4())
            kwargs["task_id"] = task_id

        # DEF-A2A-RLS (2026-11-19): the GraphQL executor runs this resolver
        # on a worker thread whose scoped session is a DIFFERENT session from
        # the one the request thread armed, and the pool hands back a
        # connection whose tenant was wiped on checkin. Re-state the tenant
        # here so the INSERT/UPDATE is evaluated against THIS row's tenant.
        restate_tenant(partition_key)

        try:
            row = (
                session.query(A2ATaskModel)
                .filter(
                    A2ATaskModel.partition_key == partition_key,
                    A2ATaskModel.task_id == task_id,
                )
                .first()
            )
            now = pendulum.now("UTC")
            if row:
                field_map = [
                    "assigned_agent_id",
                    "priority",
                    "input_data",
                    "output_data",
                    "updated_by",
                    "context_id",
                ]
                for field in field_map:
                    if field in kwargs:
                        val = kwargs[field]
                        setattr(row, field, None if val == "null" else val)
                row.updated_at = now
                row.last_modified = now
                # Handle status change with completion timestamp
                if "status" in kwargs:
                    status = str(kwargs["status"]).upper()
                    row.status = status
                    if status in _TERMINAL_STATUSES:
                        row.completed_at = now
            else:
                row = self._create_row(info, **kwargs)
                session.add(row)

            session.commit()
            # DEF-A2A-RLS (2026-11-19): the commit returned the connection to
            # the pool, where the checkin reset wiped the tenant. Re-arm it
            # before reading the row back, or the refresh SELECT runs
            # tenantless and the row is invisible under FORCE RLS.
            restate_tenant(partition_key)
            session.refresh(row)
            result = normalize_row(row)

            self._purge_cache(info, partition_key, task_id)

            return result

        except Exception as e:
            session.rollback()
            if logger:
                logger.error(traceback.format_exc())
            raise e
        finally:
            Config.db_session.remove()

    def _create_row(self, info: ResolveInfo, **kwargs: Any) -> A2ATaskModel:
        partition_key = kwargs.get("partition_key") or info.context.get(
            "partition_key"
        )
        now = pendulum.now("UTC")
        cols: Dict[str, Any] = {
            "partition_key": partition_key,
            "task_id": kwargs["task_id"],
            "endpoint_id": kwargs.get("endpoint_id"),
            "part_id": kwargs.get("part_id"),
            "task_type": kwargs.get("task_type"),
            "assigned_agent_id": kwargs.get("assigned_agent_id"),
            "status": str(kwargs.get("status", "SUBMITTED")).upper(),
            "priority": kwargs.get("priority", "medium"),
            "input_data": kwargs.get("input_data", {}),
            "output_data": kwargs.get("output_data", {}),
            "updated_by": kwargs.get("updated_by", "system"),
            "created_at": now,
            "updated_at": now,
            # A2A v1.0 SDK fields
            "context_id": kwargs.get("context_id"),
            "created_at_sdk": now,
            "last_modified": now,
            # Attribution from trusted gateway context; never from kwargs
            "actor_id": _truncated(_normalized_actor_id(info)),
        }
        return A2ATaskModel(**cols)

    def list_conversations_by_actor(
        self, info: ResolveInfo, actor_id: Any, page_number: int = 1, limit: int = 10
    ) -> Dict[str, Any]:
        """Group attributed tasks by context_id and paginate the conversations."""
        session = Config.db_session
        partition_key = info.context.get("partition_key") if info else None
        actor_id = str(actor_id).strip() if actor_id else ""
        if not partition_key or not str(partition_key).strip() or not actor_id:
            raise ValueError(
                "list_conversations_by_actor requires partition_key and actor_id"
            )

        try:
            page_number = max(int(page_number or 1), 1)
            limit = min(max(int(limit or 10), 1), _MAX_ACTOR_PAGE_LIMIT)
        except (TypeError, ValueError):
            raise ValueError("page_number and limit must be integers")

        restate_tenant(partition_key)
        try:
            ranked = (
                session.query(
                    A2ATaskModel.context_id.label("context_id"),
                    A2ATaskModel.status.label("last_status"),
                    A2ATaskModel.created_at.label("last_task_at"),
                    func.count()
                    .over(partition_by=A2ATaskModel.context_id)
                    .label("task_count"),
                    func.row_number()
                    .over(
                        partition_by=A2ATaskModel.context_id,
                        order_by=[
                            A2ATaskModel.created_at.desc(),
                            A2ATaskModel.task_id.desc(),
                        ],
                    )
                    .label("rn"),
                )
                .filter(
                    A2ATaskModel.partition_key == partition_key,
                    A2ATaskModel.actor_id == actor_id,
                    A2ATaskModel.context_id.isnot(None),
                    A2ATaskModel.context_id != "",
                )
                .subquery()
            )
            total = (
                session.query(func.count())
                .select_from(ranked)
                .filter(ranked.c.rn == 1)
                .scalar()
            ) or 0
            rows = (
                session.query(
                    ranked.c.context_id,
                    ranked.c.last_task_at,
                    ranked.c.task_count,
                    ranked.c.last_status,
                )
                .filter(ranked.c.rn == 1)
                .order_by(ranked.c.last_task_at.desc(), ranked.c.context_id.asc())
                .offset((page_number - 1) * limit)
                .limit(limit)
                .all()
            )
            items = [
                {
                    "actor_id": actor_id,
                    "context_id": row.context_id,
                    "last_task_at": row.last_task_at,
                    "task_count": int(row.task_count or 0),
                    "last_status": row.last_status,
                }
                for row in rows
            ]
            return {
                "total": total,
                "page_number": page_number,
                "limit": limit,
                "items": items,
            }
        finally:
            Config.db_session.remove()

    def get_context_actors(self, info: ResolveInfo, context_id: Any) -> list:
        """Distinct non-null actor_id values of tasks in (partition, context)."""
        session = Config.db_session
        partition_key = info.context.get("partition_key") if info else None
        context_id = str(context_id).strip() if context_id else ""
        if not partition_key or not str(partition_key).strip() or not context_id:
            raise ValueError("get_context_actors requires partition_key and context_id")

        restate_tenant(partition_key)
        try:
            rows = (
                session.query(distinct(A2ATaskModel.actor_id))
                .filter(
                    A2ATaskModel.partition_key == partition_key,
                    A2ATaskModel.context_id == context_id,
                    A2ATaskModel.actor_id.isnot(None),
                    A2ATaskModel.actor_id != "",
                )
                .all()
            )
            return [row[0] for row in rows if row[0]]
        finally:
            Config.db_session.remove()

    def delete(self, info: ResolveInfo, **kwargs: Any) -> bool:
        session = Config.db_session
        logger = info.context.get("logger")
        partition_key = kwargs.get("partition_key") or info.context.get(
            "partition_key"
        )
        task_id = kwargs.get("task_id")

        restate_tenant(partition_key)

        try:
            row = (
                session.query(A2ATaskModel)
                .filter(
                    A2ATaskModel.partition_key == partition_key,
                    A2ATaskModel.task_id == task_id,
                )
                .first()
            )
            if not row:
                return True  # Already deleted

            session.delete(row)
            session.commit()

            self._purge_cache(info, partition_key, task_id)

            return True

        except Exception as e:
            session.rollback()
            if logger:
                logger.error(traceback.format_exc())
            raise e
        finally:
            Config.db_session.remove()

    def _purge_cache(
        self, info: ResolveInfo, partition_key: str, task_id: str
    ) -> None:
        """Purge cascading cache after successful insert_update or delete."""
        if not partition_key or not task_id:
            return
        try:
            from ...dynamodb.cache import purge_entity_cascading_cache

            purge_entity_cascading_cache(
                info.context.get("logger"),
                entity_type="a2a_task",
                context_keys={"partition_key": partition_key},
                entity_keys={"task_id": task_id},
                cascade_depth=3,
            )
        except Exception:
            pass

    def get_type(
        self, info: ResolveInfo, row: Any
    ) -> Optional[A2ATaskType]:
        """Convert a SQLAlchemy row to A2ATaskType."""
        data = normalize_row(row)
        if data is None:
            return None
        return A2ATaskType(**normalize_to_json(data))

    def resolve_single(
        self, info: ResolveInfo, **kwargs: Any
    ) -> Optional[A2ATaskType]:
        """Resolve a single a2a_task by partition_key and task_id."""
        partition_key = info.context.get("partition_key")
        task_id = kwargs.get("task_id")
        if not task_id:
            return None

        restate_tenant(partition_key)

        count = self.count(partition_key=partition_key, task_id=task_id)
        if count == 0:
            return None

        row = (
            Config.db_session.query(A2ATaskModel)
            .filter(
                A2ATaskModel.partition_key == partition_key,
                A2ATaskModel.task_id == task_id,
            )
            .first()
        )
        return self.get_type(info, row) if row else None


__all__ = ["A2ATaskPGRepository"]
