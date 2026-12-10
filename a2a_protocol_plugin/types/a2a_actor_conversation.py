#!/usr/bin/python
__author__ = "bibow"

from typing import Any

from graphene import DateTime, Int, List, ObjectType, String

from .a2a_message import A2AMessageType


class A2AActorConversationType(ObjectType):
    """One aggregated conversation attributed to the authenticated actor."""

    actor_id = String()
    context_id = String()
    last_task_at = DateTime()
    task_count = Int()
    last_status = String()


class A2AActorConversationList(ObjectType):
    """Paginated conversation list: one row per context_id."""

    total = Int()
    page_number = Int()
    limit = Int()
    items = List(A2AActorConversationType)


class A2AActorConversationMessageList(ObjectType):
    """Authorized transcript envelope: partition + actor + context scoped."""

    total = Int()
    page_number = Int()
    limit = Int()
    items = List(A2AMessageType)


def get_a2a_actor_conversation_type(
    info: Any, actor_conversation: dict[str, Any]
) -> A2AActorConversationType:
    """Map a repository conversation item dict onto its GraphQL type."""
    return A2AActorConversationType(**actor_conversation)


def get_a2a_actor_conversation_list(
    info: Any,
    actor_conversations: dict[str, Any],
) -> A2AActorConversationList:
    """Map the repository conversation envelope onto its GraphQL type."""
    return A2AActorConversationList(
        total=actor_conversations.get("total"),
        page_number=actor_conversations.get("page_number"),
        limit=actor_conversations.get("limit"),
        items=[
            get_a2a_actor_conversation_type(info, item)
            for item in actor_conversations.get("items") or []
            if item
        ],
    )


def get_a2a_actor_conversation_message_list(
    info: Any,
    a2a_messages: dict[str, Any],
) -> A2AActorConversationMessageList:
    """Map the repository transcript envelope onto its GraphQL type."""
    # Repository item dicts may carry extra model attributes; keep only the
    # fields the GraphQL type exposes.
    fields = A2AMessageType._meta.fields.keys()
    return A2AActorConversationMessageList(
        total=a2a_messages.get("total"),
        page_number=a2a_messages.get("page_number"),
        limit=a2a_messages.get("limit"),
        items=[
            A2AMessageType(
                **{key: value for key, value in item.items() if key in fields}
            )
            for item in a2a_messages.get("items") or []
            if item
        ],
    )
