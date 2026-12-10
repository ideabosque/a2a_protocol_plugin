"""add actor_id to a2a_tasks and a2a_messages

Persist the authenticated requesting actor on task and message records.
Attribution is set on insert from trusted gateway context and is immutable on
update; existing rows stay NULL (no backfill). Adds supporting indexes for
conversation discovery and transcript reads:

  idx_a2a_tasks_partition_actor_created   (partition_key, actor_id, created_at)
  idx_a2a_messages_partition_actor_context (partition_key, actor_id, context_id)

Revision ID: 0008
Revises: 0007
Create Date: 2026-12-09
"""
import sqlalchemy as sa
from alembic import op


revision = "0008"
down_revision = "0007"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("a2a_tasks", sa.Column("actor_id", sa.String(255), nullable=True))
    op.add_column("a2a_messages", sa.Column("actor_id", sa.String(255), nullable=True))
    op.create_index(
        "idx_a2a_tasks_partition_actor_created",
        "a2a_tasks",
        ["partition_key", "actor_id", "created_at"],
    )
    op.create_index(
        "idx_a2a_messages_partition_actor_context",
        "a2a_messages",
        ["partition_key", "actor_id", "context_id"],
    )


def downgrade() -> None:
    op.drop_index(
        "idx_a2a_messages_partition_actor_context", table_name="a2a_messages"
    )
    op.drop_index(
        "idx_a2a_tasks_partition_actor_created", table_name="a2a_tasks"
    )
    op.drop_column("a2a_messages", "actor_id")
    op.drop_column("a2a_tasks", "actor_id")
