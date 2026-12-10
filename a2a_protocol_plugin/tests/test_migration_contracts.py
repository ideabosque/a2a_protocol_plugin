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


_MIGRATIONS = Path(__file__).resolve().parents[2] / "migration" / "alembic" / "versions"


def load_actor_revision():
    path = _MIGRATIONS / "0008_add_actor_id_to_a2a_records.py"
    spec = spec_from_file_location("a2a_migration_0008", path)
    module = module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _added_index(calls, name):
    for call in calls:
        if call.args[0] == name:
            return call
    raise AssertionError(f"no create_index call for {name}")


def test_revision_0008_adds_nullable_actor_columns_and_indexes():
    migration = load_actor_revision()
    assert migration.revision == "0008"
    assert migration.down_revision == "0007"

    with patch.object(migration.op, "add_column") as add_column, patch.object(
        migration.op, "create_index"
    ) as create_index:
        migration.upgrade()

    assert {call.args[0] for call in add_column.call_args_list} == {
        "a2a_tasks",
        "a2a_messages",
    }
    for call in add_column.call_args_list:
        column = call.args[1]
        assert column.name == "actor_id"
        assert column.nullable is True

    tasks_index = _added_index(
        create_index.call_args_list, "idx_a2a_tasks_partition_actor_created"
    )
    assert tasks_index.args[1] == "a2a_tasks"
    assert tasks_index.args[2] == ["partition_key", "actor_id", "created_at"]
    messages_index = _added_index(
        create_index.call_args_list, "idx_a2a_messages_partition_actor_context"
    )
    assert messages_index.args[1] == "a2a_messages"
    assert messages_index.args[2] == ["partition_key", "actor_id", "context_id"]
    assert create_index.call_count == 2


def test_revision_0008_downgrade_drops_indexes_then_columns():
    migration = load_actor_revision()
    from unittest.mock import MagicMock

    with patch.object(migration, "op") as op:
        migration.downgrade()

    executed = [call[0] for call in op.mock_calls]
    op.drop_index.assert_any_call(
        "idx_a2a_messages_partition_actor_context", table_name="a2a_messages"
    )
    op.drop_index.assert_any_call(
        "idx_a2a_tasks_partition_actor_created", table_name="a2a_tasks"
    )
    op.drop_column.assert_any_call("a2a_messages", "actor_id")
    op.drop_column.assert_any_call("a2a_tasks", "actor_id")
    # Both indexes must be dropped before either column.
    assert executed == ["drop_index", "drop_index", "drop_column", "drop_column"]
