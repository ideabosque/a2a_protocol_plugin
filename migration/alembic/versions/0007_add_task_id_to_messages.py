"""add task_id to a2a_messages

The message model and conversation-history join use task_id, but revisions
through 0006 did not create the column. Add the optional relationship without
rewriting or backfilling existing messages.

Revision ID: 0007
Revises: 0006
Create Date: 2026-11-19
"""
import sqlalchemy as sa
from alembic import op


revision = "0007"
down_revision = "0006"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("a2a_messages", sa.Column("task_id", sa.String(), nullable=True))
    op.create_index(
        "idx_a2a_messages_partition_task",
        "a2a_messages",
        ["partition_key", "task_id"],
    )


def downgrade() -> None:
    op.drop_index("idx_a2a_messages_partition_task", table_name="a2a_messages")
    op.drop_column("a2a_messages", "task_id")
