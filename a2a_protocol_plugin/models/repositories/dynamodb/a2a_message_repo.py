# -*- coding: utf-8 -*-
"""DynamoDB repository for A2AMessage entity."""
from __future__ import print_function

__author__ = "bibow"

from typing import Any, Dict, Optional

from silvaengine_daemon.repositories.base import EntityRepository
from silvaengine_daemon.repositories.dynamodb._base import _normalize

from ...dynamodb import a2a_message as _fn_mod
import pendulum


def _created_sort_key(item: Dict[str, Any]) -> str:
    """ISO-8601 sortable key for normalized message created_at values."""
    value = item.get("created_at")
    if value is None:
        return ""
    return str(pendulum.instance(value)) if hasattr(value, "isoformat") else str(value)

_DDB_CONVERSATION_EVALUATED_ITEM_BUDGET = 2000
_MAX_ACTOR_PAGE_LIMIT = 50
_CONVERSATION_LIMIT_MESSAGE = (
    "get_messages_by_actor_and_context exceeded the evaluated-item budget "
    f"of {_DDB_CONVERSATION_EVALUATED_ITEM_BUDGET}"
)


class ConversationQueryLimitError(RuntimeError):
    """Traversal exceeded _DDB_CONVERSATION_EVALUATED_ITEM_BUDGET "
    "(2000 evaluated items); refusing to return partial results or totals."""


def _paginate_params(page_number: Any, limit: Any, default_limit: int):
    try:
        page_number = max(int(page_number or 1), 1)
        limit = min(max(int(limit or default_limit), 1), _MAX_ACTOR_PAGE_LIMIT)
    except (TypeError, ValueError):
        raise ValueError("page_number and limit must be integers")
    return page_number, limit


class A2AMessageRepository(EntityRepository):
    """DynamoDB repository for A2AMessage entity."""

    @property
    def entity_type(self) -> str:
        return "a2a_message"

    def get(self, **keys: Any) -> Optional[Dict[str, Any]]:
        partition_key = keys.get("partition_key")
        message_id = keys.get("message_id")
        if not partition_key or not message_id:
            return None
        count = _fn_mod.get_a2a_message_count(partition_key, message_id)
        if count == 0:
            return None
        return _normalize(_fn_mod.get_a2a_message(partition_key, message_id))

    def count(self, **keys: Any) -> int:
        partition_key = keys.get("partition_key")
        message_id = keys.get("message_id")
        if not partition_key or not message_id:
            return 0
        return _fn_mod.get_a2a_message_count(partition_key, message_id)

    def list(self, info: Any, **filters: Any) -> Any:
        return _fn_mod.resolve_a2a_message_list(info, **filters)

    def insert_update(self, info: Any, **kwargs: Any) -> Optional[Dict[str, Any]]:
        return _fn_mod.insert_update_a2a_message(info, **kwargs)

    def delete(self, info: Any, **kwargs: Any) -> bool:
        return _fn_mod.delete_a2a_message(info, **kwargs)

    def get_type(self, info: Any, instance: Any) -> Any:
        return _fn_mod.get_a2a_message_type(info, instance)

    def resolve_single(self, info: Any, **kwargs: Any) -> Any:
        return _fn_mod.resolve_a2a_message(info, **kwargs)

    def get_messages_by_actor_and_context(
        self,
        info: Any,
        actor_id: Any,
        context_id: Any,
        page_number: int = 1,
        limit: int = 50,
    ) -> Dict[str, Any]:
        """Authorized transcript: partition + actor + context, created_at ASC."""
        partition_key = info.context.get("partition_key") if info else None
        actor_id = str(actor_id).strip() if actor_id else ""
        context_id = str(context_id).strip() if context_id else ""
        if not partition_key or not str(partition_key).strip() or not actor_id:
            raise ValueError(
                "get_messages_by_actor_and_context requires partition_key and actor_id"
            )
        if not context_id:
            raise ValueError("get_messages_by_actor_and_context requires context_id")

        page_number, limit = _paginate_params(page_number, limit, 50)

        messages = []
        evaluated = 0
        last_evaluated_key = None
        while True:
            results = _fn_mod.A2AMessageModel.query(
                partition_key,
                filter_condition=(
                    _fn_mod.A2AMessageModel.actor_id == actor_id,
                    _fn_mod.A2AMessageModel.context_id == context_id,
                ),
                last_evaluated_key=last_evaluated_key,
            )
            for message in results:
                evaluated += 1
                if evaluated > _DDB_CONVERSATION_EVALUATED_ITEM_BUDGET:
                    raise ConversationQueryLimitError(_CONVERSATION_LIMIT_MESSAGE)
                messages.append(_normalize(message))
            last_evaluated_key = results.last_evaluated_key
            if not last_evaluated_key:
                break


        messages.sort(
            key=lambda item: (
                _created_sort_key(item),
                str(item.get("message_id") or ""),
            )
        )

        total = len(messages)
        offset = (page_number - 1) * limit
        return {
            "total": total,
            "page_number": page_number,
            "limit": limit,
            "items": messages[offset : offset + limit],
        }