"""Asynchronous execution for persistent A2A daemon processes.

Work intent and a public task are committed together before acceptance. Running
backend calls remain process-owned: expired work is failed on observation, never
blindly re-invoked after a restart.
"""

from __future__ import annotations

import asyncio
import copy
import hashlib
import json
import logging
import math
import os
import threading
import time
from types import SimpleNamespace
from typing import Any
from uuid import uuid4

from a2a.types import Artifact, Task, TaskStatus
from a2a.utils.errors import (
    InvalidParamsError,
    TaskNotCancelableError,
    TaskNotFoundError,
    UnsupportedOperationError,
)
from silvaengine_daemon.async_runtime import AsyncRuntime, run_blocking

from .a2a_executor import (
    ActiveExternalRun, _agent_parts_message, _extract_input_parts, _task_state,
)
from .a2a_jsonrpc_bridge import sdk_response_to_dict
from .async_task_repository import (
    INTENT_KEY,
    LIVE_STATUSES,
    SNAPSHOT_KEY,
    AsyncTaskRepository,
    task_from_snapshot,
)
from .config import Config

__author__ = "SilvaEngine Team"

PREFIX = "a2a-async-"


def validate_legacy_task_id(request: Any, context: Any) -> None:
    if context.state.get("operation") == "approval_response":
        return
    task_data = context.state.get("task_data") or {}
    if not isinstance(task_data, dict):
        task_data = {}
    candidates = [request.message.task_id] + [
        task_data.get(key) for key in ("task_id", "taskId", "id")
    ]
    if any(str(value or "").startswith(PREFIX) for value in candidates):
        raise InvalidParamsError(message="Async task IDs are reserved for task observation")


def _option(settings: dict, name: str, default: Any) -> Any:
    return settings.get(name, settings.get(name.lower(), os.getenv(name, default)))


def _duration(settings: dict, name: str, default: float, *, allow_zero: bool = False) -> float:
    try:
        value = float(_option(settings, name, default))
    except (ValueError, TypeError) as error:
        raise ValueError(f"{name} must be a finite duration") from error
    if allow_zero and value == 0:
        return value
    if not math.isfinite(value) or value <= 0 or value > 86400:
        raise ValueError(f"{name} must be greater than 0 and at most 86400 seconds")
    return value


def _agent_id(state: dict) -> str | None:
    return (
        state.get("agent_uuid") or state.get("agentId") or state.get("agent_id")
        or getattr(Config, "a2a_default_agent_uuid", None)
    )


def _enabled(settings: dict) -> bool:
    return str(_option(settings, "A2A_ASYNC_TASKS_ENABLED", False)).lower() in {
        "true", "1", "yes", "on",
    }


class AsyncTaskService:
    def __init__(
        self, *, executor: Any, settings: dict, logger: logging.Logger,
        repository: Any = None,
    ) -> None:
        self.executor = executor
        self.executor.async_tasks = self
        self.settings = settings
        self.logger = logger
        self.repository = repository or AsyncTaskRepository()
        self.enabled = _enabled(settings)
        self.auto_wait_seconds = _duration(
            settings, "A2A_ASYNC_AUTO_WAIT_SECONDS", 0, allow_zero=True
        )
        self.execution_timeout = _duration(settings, "A2A_TASK_EXECUTION_TIMEOUT", 600)
        self.cancel_grace = _duration(settings, "A2A_TASK_CANCEL_GRACE", 10)
        self.queue_timeout = _duration(settings, "A2A_TASK_QUEUE_TIMEOUT", 60)
        self.max_tasks = int(_option(settings, "A2A_ASYNC_MAX_TASKS", 32))
        if self.max_tasks < 1 or self.max_tasks > 1024:
            raise ValueError("A2A_ASYNC_MAX_TASKS must be between 1 and 1024")
        allowed = _option(settings, "A2A_ASYNC_AGENT_ALLOWLIST", [])
        self.allowlist = set(
            item.strip() for item in allowed.split(",") if item.strip()
        ) if isinstance(allowed, str) else set(allowed)
        self.owner = uuid4().hex
        self.runtime: AsyncRuntime | None = None
        self._active: dict[str, asyncio.Task] = {}
        self._progress: dict[str, _ProgressSink] = {}
        self._accept_lock = asyncio.Lock()
        self._closed = False
        if self.enabled:
            if os.getenv("AWS_LAMBDA_FUNCTION_NAME"):
                raise ValueError("Process async execution is unavailable in AWS Lambda")
            self.runtime = AsyncRuntime(name="a2a-task-worker")

    def should_auto_wait(self, request: Any, context: Any) -> bool:
        return (
            self.enabled and self.auto_wait_seconds > 0
            and not request.message.task_id
            and not getattr(request.configuration, "return_immediately", False)
            and context.state.get("operation", "message_response")
            in ("task_execution", "message_response")
            and _agent_id(context.state) in self.allowlist
        )

    async def submit_with_auto_wait(self, request: Any, context: Any) -> Any:
        deadline = time.monotonic() + self.auto_wait_seconds
        accepted = await self.submit(request, context)
        finished = await self.runtime.call(self._wait_for_worker(accepted.id, deadline))
        task = await self.observe(accepted.id, context)
        if (
            finished and task.status.state == _task_state("COMPLETED")
            and task.status.HasField("message")
        ):
            return task.status.message
        return task

    async def _wait_for_worker(self, task_id: str, deadline: float) -> bool:
        worker = self._active.get(task_id)
        if worker is None or worker.done():
            return True
        remaining = max(0.0, deadline - time.monotonic())
        done, _ = await asyncio.wait({worker}, timeout=remaining)
        return worker in done

    async def submit(self, request: Any, context: Any) -> Any:
        if not self.enabled or not self.runtime or self._closed:
            raise UnsupportedOperationError(message="Asynchronous task execution is disabled")
        message = copy.deepcopy(request.message)
        state = dict(context.state)
        operation = state.get("operation", "message_response")
        if operation not in ("task_execution", "message_response"):
            raise UnsupportedOperationError(message="This operation does not support async tasks")
        agent = _agent_id(state)
        if not agent or agent not in self.allowlist:
            raise UnsupportedOperationError(message="The agent is not enabled for async tasks")
        partition = str(state.get("partition_key") or "")
        actor = str(state.get("_gateway_actor_id") or "")
        if not partition or not str(message.message_id or "").strip():
            raise InvalidParamsError(message="partition_key and messageId are required")
        if not any(getattr(part, "text", "").strip() for part in message.parts):
            raise InvalidParamsError(message="A non-empty text message is required")
        if message.task_id:
            raise InvalidParamsError(
                message="Start a new async task with messageId and contextId, without taskId"
            )
        scope = [partition, actor, str(agent), message.message_id]
        identity = hashlib.sha256(json.dumps(scope).encode()).hexdigest()
        task_id = PREFIX + identity
        original_context = str(
            message.context_id or state.get("thread_uuid") or state.get("context_id") or ""
        )
        context_id = original_context or "ctx-" + identity
        stream_value = state.get("stream", True)
        streaming = str(stream_value).lower() not in ("false", "0", "no", "off", "")
        if not getattr(Config, "a2a_streaming_enabled", True):
            streaming = False
        parts = sdk_response_to_dict(message).get("parts", [])
        invocation = {
            "parts": parts,
            "context_id": original_context,
            "thread_uuid": state.get("thread_uuid"),
            "run_uuid": state.get("run_uuid"),
            "streaming": streaming,
            "show_reasoning": state.get("show_reasoning"),
        }
        fingerprint = hashlib.sha256(
            json.dumps(invocation, sort_keys=True, separators=(",", ":")).encode()
        ).hexdigest()
        message.task_id = task_id
        message.context_id = context_id
        task = Task(
            id=task_id, context_id=context_id,
            status=TaskStatus(state=_task_state("SUBMITTED")),
            history=[message],
            metadata={"executionMode": "async", "taskType": "async_task"},
        )
        now = time.time()
        intent = {
            **invocation, "task_id": task_id, "agent_id": str(agent),
            "actor_id": actor, "message_id": str(message.message_id),
            "fingerprint": fingerprint,
            "context_id": context_id, "owner": self.owner,
            "accepted_at": now,
            "queue_deadline": now + self.queue_timeout,
            "deadline": now + self.queue_timeout + self.execution_timeout,
        }
        authorization = state.get("_gateway_authorization")
        return await self.runtime.call(
            self._accept(partition, actor, task, intent, authorization)
        )

    async def _accept(
        self, partition: str, actor: str, task: Any, intent: dict,
        authorization: str | None,
    ) -> Any:
        async with self._accept_lock:
            return await self._accept_locked(partition, actor, task, intent, authorization)

    async def _accept_locked(
        self, partition: str, actor: str, task: Any, intent: dict,
        authorization: str | None,
    ) -> Any:
        if self._closed:
            raise UnsupportedOperationError(message="Async task service is stopping")
        existing = await run_blocking(self.repository.get, partition, task.id)
        if existing:
            return await self._duplicate(partition, existing, intent)
        if len(self._active) >= self.max_tasks:
            raise UnsupportedOperationError(message="Async task capacity exhausted; retry later")
        row, created = await run_blocking(
            self.repository.reserve, partition, actor, task, intent
        )
        if not row:
            raise RuntimeError("Async task reservation failed")
        if not created:
            return await self._duplicate(partition, row, intent)
        if self._closed:
            await self._finish(
                partition, task, "FAILED", error="worker_shutdown"
            )
            raise UnsupportedOperationError(message="Async task service is stopping")
        worker_task = copy.deepcopy(task)
        sink = _ProgressSink(self, partition, worker_task, intent)
        self._progress[task.id] = sink
        await sink.publish_status("SUBMITTED")
        worker = asyncio.create_task(self._work(partition, worker_task, intent, authorization))
        self._active[task.id] = worker
        worker.add_done_callback(lambda completed: self._worker_done(task.id, completed))
        return task

    def _worker_done(self, task_id: str, worker: asyncio.Task) -> None:
        self._active.pop(task_id, None)
        self._progress.pop(task_id, None)
        if not worker.cancelled() and worker.exception():
            error = worker.exception()
            self.logger.error(
                "Async task %s failed during persistence or cleanup",
                task_id, exc_info=(type(error), error, error.__traceback__),
            )

    async def _duplicate(self, partition: str, row: dict, intent: dict) -> Any:
        previous = (row.get("input_data") or {}).get(INTENT_KEY) or {}
        if previous.get("fingerprint") != intent["fingerprint"]:
            raise InvalidParamsError(message="messageId was reused with different input")
        return await self._observe_row(partition, row)

    async def observe(self, task_id: str, context: Any) -> Any:
        partition = str(context.state.get("partition_key") or "")
        row = await run_blocking(self.repository.get, partition, task_id)
        self._authorize(row, context)
        return await self._observe_row(partition, row)

    def _authorize(self, row: dict | None, context: Any) -> None:
        if not row or row.get("task_type") != "async_task":
            raise TaskNotFoundError(message="Task not found")
        intent = (row.get("input_data") or {}).get(INTENT_KEY) or {}
        actor = str(context.state.get("_gateway_actor_id") or "")
        if intent.get("actor_id", "") != actor:
            raise TaskNotFoundError(message="Task not found")

    async def _observe_row(self, partition: str, row: dict) -> Any:
        task = task_from_snapshot(row["output_data"][SNAPSHOT_KEY])
        intent = row["input_data"][INTENT_KEY]
        if row["status"] in LIVE_STATUSES and time.time() >= intent["deadline"]:
            await self._finish(
                partition, task, "FAILED", error="execution_deadline_exceeded",
                remote_stop_confirmed=False,
            )
            row = await run_blocking(self.repository.get, partition, task.id)
            task = task_from_snapshot(row["output_data"][SNAPSHOT_KEY])
        return task

    async def resolve_approval(
        self, task_id: str, context: Any, approved: bool, reason: str,
    ) -> bool:
        observed = await self.observe(task_id, context)
        if (
            not self.runtime or self._closed
            or observed.status.state != _task_state("INPUT_REQUIRED")
        ):
            return False
        return await self.runtime.call(
            self._resolve_local(observed, context.state["partition_key"], approved, reason)
        )

    async def _resolve_local(
        self, observed: Any, partition: str, approved: bool, reason: str,
    ) -> bool:
        sink = self._progress.get(observed.id)
        if not sink or sink.partition != partition:
            return False
        return await sink.resolve_approval(observed, approved, reason)

    async def cancel(self, task_id: str, context: Any) -> Any:
        partition = str(context.state.get("partition_key") or "")
        row = await run_blocking(self.repository.get, partition, task_id)
        self._authorize(row, context)
        if row["status"] not in LIVE_STATUSES:
            raise TaskNotCancelableError(message="Task is already terminal")
        task = task_from_snapshot(row["output_data"][SNAPSHOT_KEY])
        changed = await self._finish(
            partition, task, "CANCELED", cancellation_requested=True,
            remote_stop_confirmed=False,
        )
        if not changed:
            raise TaskNotCancelableError(message="Task completed before cancellation")
        if self.runtime and not self._closed:
            await self.runtime.call(self._cancel_local(task_id))
        row = await run_blocking(self.repository.get, partition, task_id)
        return task_from_snapshot(row["output_data"][SNAPSHOT_KEY])

    async def _cancel_local(self, task_id: str) -> None:
        worker = self._active.get(task_id)
        if worker:
            worker.cancel()

    async def _stop_backend(self, task_id: str) -> None:
        try:
            await asyncio.wait_for(
                self.executor._cancel_external_run(task_id), self.cancel_grace
            )
        except Exception:
            self.logger.warning("Backend stop unconfirmed for async task %s", task_id)

    async def _work(
        self, partition: str, task: Any, intent: dict, authorization: str | None,
    ) -> None:
        work = None
        monitor = None
        abandoned = threading.Event()
        try:
            sink = self._progress[task.id]
            if time.time() >= intent["queue_deadline"]:
                await self._finish(partition, task, "FAILED", error="queue_deadline_exceeded")
                return
            self._status(task, "WORKING")
            if not await run_blocking(self.repository.save, partition, task):
                return
            await sink.publish_status("WORKING")
            work = asyncio.create_task(
                self._invoke(partition, task, intent, authorization, sink, abandoned)
            )
            monitor = asyncio.create_task(self._watch(partition, task.id))
            done, _ = await asyncio.wait(
                (work, monitor), timeout=self.execution_timeout,
                return_when=asyncio.FIRST_COMPLETED,
            )
            if work in done:
                result = work.result()
                if (result.metadata or {}).get("banyanos_continuation"):
                    await self._finish(
                        partition, task, "FAILED",
                        error="backend_continuation_requires_native_backend_observation",
                    )
                else:
                    await self._finish(
                        partition, task,
                        "FAILED" if result.error else (
                            "CANCELED" if (result.metadata or {}).get("canceled")
                            else "COMPLETED"
                        ),
                        result=result,
                        **({"error": (
                            "unsupported_async_backend"
                            if (result.metadata or {}).get("async_error_code")
                            == "unsupported_async_backend" else "backend_execution_failed"
                        )} if result.error else {}),
                    )
            else:
                abandoned.set()
                if monitor in done:
                    monitor.result()
                await self._finish(
                    partition, task, "FAILED",
                    error="execution_deadline_exceeded", remote_stop_confirmed=False,
                )
                await self._stop_backend(task.id)
        except asyncio.CancelledError:
            abandoned.set()
            await self._finish(
                partition, task, "FAILED", error="worker_shutdown",
                remote_stop_confirmed=False,
            )
            await self._stop_backend(task.id)
        except Exception:
            abandoned.set()
            self.logger.exception("Async task execution failed: %s", task.id)
            await self._finish(partition, task, "FAILED", error="execution_failed")
            await self._stop_backend(task.id)
        finally:
            abandoned.set()
            for pending in (work, monitor):
                if pending and not pending.done():
                    pending.cancel()
            if work or monitor:
                await asyncio.gather(
                    *(pending for pending in (work, monitor) if pending),
                    return_exceptions=True,
                )
            self.executor._unregister_external_run(task.id)
            with self.executor._external_runs_lock:
                self.executor._pending_run_cancels.discard(task.id)

    async def _watch(self, partition: str, task_id: str) -> None:
        while True:
            await asyncio.sleep(0.5)
            row = await run_blocking(self.repository.get, partition, task_id)
            if not row or row["status"] not in LIVE_STATUSES:
                return

    async def _invoke(
        self, partition: str, task: Any, intent: dict, authorization: str | None,
        sink: Any, abandoned: threading.Event,
    ) -> Any:
        from .a2a_ai_agent_utility import (
            execute_ai_agent_non_streaming, execute_ai_agent_streaming,
        )

        registration_lock = threading.Lock()

        def register_run(task_id, run_id, handler, stream_event):
            with registration_lock:
                late = abandoned.is_set()
                if not late:
                    self.executor._on_external_run_id(
                        task_id, run_id, handler, stream_event
                    )
            if late:
                self.executor._stop_registered_run(
                    ActiveExternalRun(
                        task_id=task_id, run_id=run_id,
                        handler=handler, stream_event=stream_event,
                    )
                )

        arguments = {
            "partition_key": partition,
            "agent_uuid": intent["agent_id"],
            "user_query": "\n".join(
                part.get("text", "") for part in intent["parts"] if "text" in part
            ),
            "task_id": task.id, "context_id": task.context_id,
            "thread_uuid": intent.get("thread_uuid"),
            "run_uuid": intent.get("run_uuid"),
            "show_reasoning": intent.get("show_reasoning"),
            "actor_id": intent["actor_id"],
            "forwarded_authorization": authorization,
            "on_run_id": register_run,
            "worker_setup": True,
        }
        input_files, input_data_parts = _extract_input_parts(
            SimpleNamespace(message=task.history[0])
        )
        arguments["input_files"] = input_files
        arguments["input_data_parts"] = input_data_parts
        try:
            if intent["streaming"]:
                return await execute_ai_agent_streaming(
                    **arguments, event_queue=None, event_sink=sink,
                    stream_timeout=self.execution_timeout,
                )
            return await execute_ai_agent_non_streaming(**arguments)
        finally:
            with registration_lock:
                abandoned.set()

    def _status(self, task: Any, name: str, message: Any = None) -> None:
        status = TaskStatus(state=_task_state(name))
        if message is not None:
            status.message.CopyFrom(message)
        task.status.CopyFrom(status)

    async def _finish(
        self, partition: str, task: Any, state: str, result: Any = None,
        **diagnostics: Any,
    ) -> bool:
        final = copy.deepcopy(task)
        message = None
        if result is not None:
            successful = state == "COMPLETED"
            message = _agent_parts_message(
                text=result.content, files=result.output_files if successful else None,
                data_parts=[result.output_data] if successful and result.output_data else None,
                context_id=task.context_id,
            )
            message.task_id = task.id
            if result.metadata:
                message.metadata.update(result.metadata)
            del final.artifacts[:]
            if message.parts:
                final.artifacts.append(Artifact(
                    artifact_id="response", parts=list(message.parts)
                ))
                final.history.append(message)
        self._status(final, state, message)
        if "pendingApproval" in final.metadata:
            del final.metadata["pendingApproval"]
        final.metadata.update(diagnostics)
        sink = self._progress.get(task.id)
        saved = await run_blocking(self.repository.save, partition, final)
        if saved and sink:
            await sink.publish_status(state)
        return saved

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        if self.runtime:
            self.runtime.close(timeout=self.cancel_grace + 2)


class _ProgressSink:
    def __init__(
        self, service: AsyncTaskService, partition: str, task: Any, intent: dict,
    ) -> None:
        self.service = service
        self.partition = partition
        self.task = task
        self.actor_id = intent["actor_id"]
        self.agent_id = intent["agent_id"]
        self.message_id = intent["message_id"]
        self.terminal = False
        self.last_save = 0.0
        self._lock = asyncio.Lock()

    async def _publish(self, event: dict) -> None:
        if not self.actor_id or self.terminal:
            return
        try:
            from silvaengine_daemon.sse import sse_manager

            await sse_manager.send_task_event(
                self.partition, self.actor_id, self.task.id,
                self.agent_id, self.message_id, event,
            )
        except Exception:
            self.service.logger.debug(
                "Live task event delivery failed: %s", self.task.id,
                exc_info=True,
            )

    async def publish_status(self, state: str) -> None:
        await self._publish({"type": "task_status", "state": state.lower()})
        if state not in LIVE_STATUSES:
            self.terminal = True

    async def artifact(self, text: str, metadata: dict | None = None) -> None:
        from .a2a_ai_agent_utility import _is_reasoning_meta

        artifact: dict[str, Any] = {"type": "text", "text": text}
        if metadata:
            artifact["metadata"] = metadata
        await self._publish({"type": "task_artifact", "artifact": artifact})
        if _is_reasoning_meta(metadata):
            return
        async with self._lock:
            if not self.task.artifacts:
                self.task.artifacts.append(Artifact(
                    artifact_id="response",
                    parts=[{"text": ""}],
                ))
            self.task.artifacts[0].parts[0].text += text
            now = time.monotonic()
            if now - self.last_save >= 0.25:
                await run_blocking(self.service.repository.save, self.partition, self.task)
                self.last_save = now

    async def status(self, state: str) -> None:
        if state in ("INPUT_REQUIRED", "AUTH_REQUIRED"):
            async with self._lock:
                if state == "AUTH_REQUIRED" and "pendingApproval" in self.task.metadata:
                    del self.task.metadata["pendingApproval"]
                self.service._status(self.task, state)
                if await run_blocking(self.service.repository.save, self.partition, self.task):
                    await self.publish_status(state)

    async def permission(self, details: Any) -> None:
        async with self._lock:
            self.task.metadata["pendingApproval"] = details
            self.service._status(self.task, "INPUT_REQUIRED")
            if not await run_blocking(self.service.repository.save, self.partition, self.task):
                return
            await self._publish({"type": "task_permission", "details": details})
            await self.publish_status("INPUT_REQUIRED")

    async def resolve_approval(self, observed: Any, approved: bool, reason: str) -> bool:
        async with self._lock:
            if (
                self.task.status.state != _task_state("INPUT_REQUIRED")
                or "pendingApproval" not in self.task.metadata
                or "pendingApproval" not in observed.metadata
                or self.task.metadata["pendingApproval"] != observed.metadata["pendingApproval"]
            ):
                return False
            if not await self.service.executor._resolve_external_approval(
                self.task.id, approved, reason
            ):
                return False
            resumed = copy.deepcopy(self.task)
            self.service._status(resumed, "WORKING")
            del resumed.metadata["pendingApproval"]
            if await run_blocking(
                self.service.repository.save, self.partition, resumed,
                expected_status="INPUT_REQUIRED",
            ):
                self.task.CopyFrom(resumed)
                await self.publish_status("WORKING")
            return True


def async_service(server: Any) -> AsyncTaskService:
    service = getattr(server, "async_tasks", None)
    if service is None:
        raise UnsupportedOperationError(message="Asynchronous task execution is unavailable")
    return service
