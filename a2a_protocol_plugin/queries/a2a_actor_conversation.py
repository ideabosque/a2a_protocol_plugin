#!/usr/bin/python
__author__ = "bibow"

from typing import Any

from graphene import ResolveInfo

from silvaengine_daemon.repositories import get_repo

from ..types.a2a_actor_conversation import (
    A2AActorConversationList,
    A2AActorConversationMessageList,
    get_a2a_actor_conversation_list,
    get_a2a_actor_conversation_message_list,
)

# Fail-closed self-service queries are NOT cached: no @method_cache, no cache
# entity config. Pagination/limit values are clamped inside the repositories.
try:
    from ..models.repositories.dynamodb.a2a_task_repo import (
        ConversationQueryLimitError as TaskConversationQueryLimitError,
    )
except Exception:
    TaskConversationQueryLimitError = RuntimeError  # Defensive: budget class optional.

try:
    from ..models.repositories.dynamodb.a2a_message_repo import (
        ConversationQueryLimitError as MessageConversationQueryLimitError,
    )
except Exception:
    MessageConversationQueryLimitError = RuntimeError  # Defensive: budget class optional.


def _request_context(info: ResolveInfo) -> dict[str, Any]:
    context = getattr(info, "context", None) or {}
    if not isinstance(context, dict):
        context = getattr(context, "__dict__", {}) or {}
    return context


def _log_rejection(info: ResolveInfo, query: str) -> None:
    context = _request_context(info)
    try:
        context.get("logger").error(
            "%s rejected: missing trusted partition_key/_gateway_actor_id "
            "in request context.",
            query,
        )
    except Exception:
        pass


def _trusted_actor_context(info: ResolveInfo, query: str) -> tuple[str, str]:
    """Derive partition and actor from trusted context; never from arguments."""
    context = _request_context(info)
    partition_key = str(context.get("partition_key") or "").strip()
    actor_id = str(context.get("_gateway_actor_id") or "").strip()
    if not partition_key or not actor_id:
        _log_rejection(info, query)
        raise ValueError(
            f"{query} requires a trusted partition_key and gateway actor in the "
            "request context; refusing to broaden the read."
        )
    return partition_key, actor_id


def resolve_a2a_actor_conversations(
    info: ResolveInfo, **kwargs: dict[str, Any]
) -> A2AActorConversationList:
    _partition_key, actor_id = _trusted_actor_context(
        info, "a2aActorConversations"
    )
    repo = get_repo("a2a_task")
    try:
        payload = repo.list_conversations_by_actor(
            info, actor_id, kwargs.get("page_number"), kwargs.get("limit")
        )
    except TaskConversationQueryLimitError as exception:
        raise ValueError(str(exception)) from exception
    return get_a2a_actor_conversation_list(info, payload)


def resolve_a2a_actor_conversation_messages(
    info: ResolveInfo, **kwargs: dict[str, Any]
) -> A2AActorConversationMessageList:
    _partition_key, actor_id = _trusted_actor_context(
        info, "a2aActorConversationMessages"
    )
    context_id = str(kwargs.get("context_id") or "").strip()
    if not context_id:
        raise ValueError("a2aActorConversationMessages requires context_id")
    repo = get_repo("a2a_message")
    try:
        payload = repo.get_messages_by_actor_and_context(
            info,
            actor_id,
            context_id,
            kwargs.get("page_number"),
            kwargs.get("limit"),
        )
    except MessageConversationQueryLimitError as exception:
        raise ValueError(str(exception)) from exception
    return get_a2a_actor_conversation_message_list(info, payload)
