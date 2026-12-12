# -*- coding: utf-8 -*-
"""DynamoDB repository for A2ATask entity."""
from __future__ import print_function

__author__ = "bibow"

from typing import Any, Dict, Optional

from silvaengine_daemon.repositories.base import EntityRepository
from silvaengine_daemon.repositories.dynamodb._base import _normalize

from ...dynamodb import a2a_task as _fn_mod

from datetime import datetime, timezone

_MIN_DATETIME = datetime.min.replace(tzinfo=timezone.utc)


def _dt_sort_key(value: Any) -> datetime:
    """Comparable sort key for nullable created_at values."""
    return value if value else _MIN_DATETIME

_DDB_CONVERSATION_EVALUATED_ITEM_BUDGET = 2000
_MAX_ACTOR_PAGE_LIMIT = 50



class ConversationQueryLimitError(RuntimeError):
    """Traversal exceeded _DDB_CONVERSATION_EVALUATED_ITEM_BUDGET "
    "(2000 evaluated items); refusing to return partial groups or totals."""


def _traverse_actor_filtered_tasks(partition_key: str, actor_id: str):
    """Yield every task in the partition whose actor_id matches, traversing
    ALL DynamoDB pages; raise ConversationQueryLimitError past the budget."""
    evaluated = 0
    last_evaluated_key = None
    while True:
        results = _fn_mod.A2ATaskModel.query(
            partition_key,
            filter_condition=(
                _fn_mod.A2ATaskModel.actor_id == actor_id
            ),
            last_evaluated_key=last_evaluated_key,
        )
        for task in results:
            evaluated += 1
            if evaluated > _DDB_CONVERSATION_EVALUATED_ITEM_BUDGET:
                raise ConversationQueryLimitError(
                    "list_conversations_by_actor exceeded the evaluated-item "
                    f"budget of {_DDB_CONVERSATION_EVALUATED_ITEM_BUDGET}"
                )
            yield task
        last_evaluated_key = results.last_evaluated_key
        if not last_evaluated_key:
            return

def _traverse_context_tasks(partition_key: str, context_id: str):
    """Yield every task in the partition whose context_id matches, traversing
    ALL DynamoDB pages; raise ConversationQueryLimitError past the budget.

    DEF-ATTR-001 fix (2026-12-09): get_context_actors must filter on
    context_id, not actor_id — the earlier actor-filter traversal made the
    continuation-ownership check see an empty actor set for every real
    context, letting a foreign actor continue any attributed conversation.
    """
    evaluated = 0
    last_evaluated_key = None
    while True:
        results = _fn_mod.A2ATaskModel.query(
            partition_key,
            filter_condition=(
                _fn_mod.A2ATaskModel.context_id == context_id
            ),
            last_evaluated_key=last_evaluated_key,
        )
        for task in results:
            evaluated += 1
            if evaluated > _DDB_CONVERSATION_EVALUATED_ITEM_BUDGET:
                raise ConversationQueryLimitError(
                    "get_context_actors exceeded the evaluated-item "
                    f"budget of {_DDB_CONVERSATION_EVALUATED_ITEM_BUDGET}"
                )
            yield task
        last_evaluated_key = results.last_evaluated_key
        if not last_evaluated_key:
            return



def _paginate_params(page_number: Any, limit: Any, default_limit: int):
    try:
        page_number = max(int(page_number or 1), 1)
        limit = min(max(int(limit or default_limit), 1), _MAX_ACTOR_PAGE_LIMIT)
    except (TypeError, ValueError):
        raise ValueError("page_number and limit must be integers")
    return page_number, limit


class A2ATaskRepository(EntityRepository):
    """DynamoDB repository for A2ATask entity."""

    def get_async(self, *, partition_key, task_id):
        try:
            return _normalize(_fn_mod.A2ATaskModel.get(
                partition_key, task_id, consistent_read=True
            ))
        except _fn_mod.A2ATaskModel.DoesNotExist:
            return None

    def reserve_async(self, info, **kwargs):
        import pendulum
        from pynamodb.exceptions import PutError

        model = _fn_mod.A2ATaskModel
        now = pendulum.now("UTC")
        actor = info.context.get("_gateway_actor_id") or None
        row = model(
            **kwargs, actor_id=actor, created_at=now, updated_at=now,
            created_at_sdk=now, last_modified=now,
        )
        try:
            row.save(condition=model.partition_key.does_not_exist())
            _fn_mod.purge_cache()(lambda current_info, **keys: None)(
                info, task_id=kwargs["task_id"]
            )
            return _normalize(row), True
        except PutError as error:
            if error.cause_response_code != "ConditionalCheckFailedException":
                raise
            return self.get_async(
                partition_key=kwargs["partition_key"], task_id=kwargs["task_id"]
            ), False

    def save_async(self, info, *, task_id, status, output_data, expected_status=None):
        import pendulum
        from pynamodb.exceptions import UpdateError
        from ....handlers.async_task_repository import LIVE_STATUSES, TERMINAL_STATUSES

        model = _fn_mod.A2ATaskModel
        row = model(info.context["partition_key"], task_id)
        now = pendulum.now("UTC")
        actions = [
            model.status.set(status), model.output_data.set(output_data),
            model.updated_at.set(now), model.last_modified.set(now),
        ]
        if status in TERMINAL_STATUSES:
            actions.append(model.completed_at.set(now))
        condition = model.status.is_in(*LIVE_STATUSES) & (model.task_type == "async_task")
        if expected_status is not None:
            condition &= model.status == expected_status
        try:
            row.update(actions=actions, condition=condition)
            _fn_mod.purge_cache()(lambda current_info, **keys: None)(
                info, task_id=task_id
            )
            return True
        except UpdateError as error:
            if error.cause_response_code == "ConditionalCheckFailedException":
                return False
            raise
    @property
    def entity_type(self) -> str:
        return "a2a_task"

    def get(self, **keys: Any) -> Optional[Dict[str, Any]]:
        partition_key = keys.get("partition_key")
        task_id = keys.get("task_id")
        if not partition_key or not task_id:
            return None
        count = _fn_mod.get_a2a_task_count(partition_key, task_id)
        if count == 0:
            return None
        return _normalize(_fn_mod.get_a2a_task(partition_key, task_id))

    def count(self, **keys: Any) -> int:
        partition_key = keys.get("partition_key")
        task_id = keys.get("task_id")
        if not partition_key or not task_id:
            return 0
        return _fn_mod.get_a2a_task_count(partition_key, task_id)

    def list(self, info: Any, **filters: Any) -> Any:
        return _fn_mod.resolve_a2a_task_list(info, **filters)

    def insert_update(self, info: Any, **kwargs: Any) -> Optional[Dict[str, Any]]:
        if str(kwargs.get("task_id") or "").startswith("a2a-async-"):
            raise ValueError("Async tasks must be updated through their lifecycle")
        return _fn_mod.insert_update_a2a_task(info, **kwargs)

    def delete(self, info: Any, **kwargs: Any) -> bool:
        return _fn_mod.delete_a2a_task(info, **kwargs)

    def get_type(self, info: Any, instance: Any) -> Any:
        return _fn_mod.get_a2a_task_type(info, instance)

    def resolve_single(self, info: Any, **kwargs: Any) -> Any:
        return _fn_mod.resolve_a2a_task(info, **kwargs)

    def list_conversations_by_actor(
        self, info: Any, actor_id: Any, page_number: int = 1, limit: int = 10
    ) -> Dict[str, Any]:
        """Aggregate attributed tasks by context_id; paginate grouped results."""
        partition_key = info.context.get("partition_key") if info else None
        actor_id = str(actor_id).strip() if actor_id else ""
        if not partition_key or not str(partition_key).strip() or not actor_id:
            raise ValueError(
                "list_conversations_by_actor requires partition_key and actor_id"
            )

        page_number, limit = _paginate_params(page_number, limit, 10)

        groups: Dict[str, Dict[str, Any]] = {}
        for task in _traverse_actor_filtered_tasks(partition_key, actor_id):
            context_id = (getattr(task, "context_id", None) or "").strip()
            if not context_id:
                continue
            group = groups.setdefault(
                context_id,
                {"last_task_at": None, "task_count": 0, "last_status": None, "latest_task_id": None},
            )
            created_at = getattr(task, "created_at", None)
            task_id = getattr(task, "task_id", None)
            group["task_count"] += 1
            # Latest = max created_at, tie-break task_id DESC (larger wins on <=)
            if group["last_task_at"] is None or (created_at, task_id) >= (
                group["last_task_at"],
                group["latest_task_id"],
            ):
                group["last_task_at"] = created_at
                group["latest_task_id"] = task_id
                group["last_status"] = getattr(task, "status", None)

        items = [
            {
                "actor_id": actor_id,
                "context_id": context_id,
                "last_task_at": group["last_task_at"],
                "task_count": group["task_count"],
                "last_status": group["last_status"],
            }
            for context_id, group in groups.items()
        ]
        # last_task_at DESC, then context_id ASC
        items.sort(key=lambda item: item["context_id"])
        items.sort(key=lambda item: _dt_sort_key(item["last_task_at"]), reverse=True)

        total = len(items)
        offset = (page_number - 1) * limit
        return {
            "total": total,
            "page_number": page_number,
            "limit": limit,
            "items": items[offset : offset + limit],
        }

    def get_context_actors(self, info: Any, context_id: Any) -> list:
        """Distinct non-null actor_id values of tasks in (partition, context)."""
        partition_key = info.context.get("partition_key") if info else None
        context_id = str(context_id).strip() if context_id else ""
        if not partition_key or not str(partition_key).strip() or not context_id:
            raise ValueError("get_context_actors requires partition_key and context_id")

        actors = set()
        for task in _traverse_context_tasks(partition_key, context_id):
            actor = (getattr(task, "actor_id", None) or "").strip()
            if actor:
                actors.add(actor)
        return sorted(actors)
