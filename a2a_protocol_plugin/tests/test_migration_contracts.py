"""Keep the persisted message schema aligned with its production model."""
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
from unittest.mock import patch


def load_revision():
    path = (
        Path(__file__).resolve().parents[2]
        / "migration"
        / "alembic"
        / "versions"
        / "0007_add_task_id_to_messages.py"
    )
    spec = spec_from_file_location("a2a_migration_0007", path)
    module = module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_revision_0007_adds_the_message_task_relationship():
    migration = load_revision()
    assert migration.revision == "0007"
    assert migration.down_revision == "0006"

    with patch.object(migration.op, "add_column") as add_column, patch.object(
        migration.op, "create_index"
    ) as create_index:
        migration.upgrade()

    column = add_column.call_args.args[1]
    assert add_column.call_args.args[0] == "a2a_messages"
    assert column.name == "task_id"
    assert column.nullable is True
    create_index.assert_called_once_with(
        "idx_a2a_messages_partition_task",
        "a2a_messages",
        ["partition_key", "task_id"],
    )


def test_revision_0007_downgrade_removes_only_its_own_schema():
    migration = load_revision()
    with patch.object(migration.op, "drop_index") as drop_index, patch.object(
        migration.op, "drop_column"
    ) as drop_column:
        migration.downgrade()

    drop_index.assert_called_once_with(
        "idx_a2a_messages_partition_task", table_name="a2a_messages"
    )
    drop_column.assert_called_once_with("a2a_messages", "task_id")
