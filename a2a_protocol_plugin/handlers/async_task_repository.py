"""Atomic persistence for asynchronous A2A tasks on both repositories."""

from __future__ import annotations

from decimal import Decimal
from types import SimpleNamespace
from typing import Any

from silvaengine_daemon.repositories import get_repo

from .a2a_jsonrpc_bridge import sdk_response_to_dict
from .config import Config

__author__ = "SilvaEngine Team"

SNAPSHOT_KEY = "_a2a_async_task"
INTENT_KEY = "_a2a_async_intent"
LIVE_STATUSES = ("SUBMITTED", "WORKING", "INPUT_REQUIRED", "AUTH_REQUIRED")
TERMINAL_STATUSES = ("COMPLETED", "FAILED", "CANCELED", "REJECTED")


def _snapshot_numbers(value: Any) -> Any:
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, dict):
        return {key: _snapshot_numbers(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_snapshot_numbers(item) for item in value]
    return value


def task_from_snapshot(snapshot: dict) -> Any:
    from a2a.types import Task
    from google.protobuf.json_format import ParseDict

    snapshot = _snapshot_numbers(snapshot)
    if hasattr(Task, "model_validate"):
        return Task.model_validate(snapshot)
    return ParseDict(snapshot, Task())


class AsyncTaskRepository:
    def _info(self, partition: str, actor: str = "") -> Any:
        return SimpleNamespace(context={
            "partition_key": partition,
            "_gateway_actor_id": actor,
            "logger": Config.logger,
        })

    def reserve(self, partition: str, actor: str, task: Any, intent: dict) -> tuple:
        endpoint, _, part = partition.partition("#")
        return get_repo("a2a_task").reserve_async(
            self._info(partition, actor),
            partition_key=partition,
            task_id=task.id,
            endpoint_id=endpoint,
            part_id=part,
            task_type="async_task",
            assigned_agent_id=intent["agent_id"],
            context_id=task.context_id,
            status="SUBMITTED",
            priority="medium",
            input_data={INTENT_KEY: intent},
            output_data={SNAPSHOT_KEY: sdk_response_to_dict(task)},
            updated_by="a2a_async",
        )

    def get(self, partition: str, task_id: str) -> dict | None:
        return get_repo("a2a_task").get_async(
            partition_key=partition, task_id=task_id
        )

    def save(self, partition: str, task: Any, *, expected_status: str | None = None) -> bool:
        from .a2a_taskstore import _task_state_name

        return get_repo("a2a_task").save_async(
            self._info(partition), task_id=task.id,
            expected_status=expected_status,
            status=_task_state_name(task.status.state),
            output_data={SNAPSHOT_KEY: sdk_response_to_dict(task)},
        )
