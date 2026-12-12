# Asynchronous and long-running tasks

Implemented on `feature/async-support`, December 11, 2026.

Explicit `configuration.returnImmediately: true` submissions return a persisted
A2A `Task` before invoking the handler. A process-owned worker loop continues the
work after the request loop closes. `tasks/get` returns the authoritative task
snapshot, including incremental response artifacts, interruption states, final
files, structured data, and safe failure diagnostics.

Install the companion `silvaengine_daemon` changes on
`codex/async-task-runtime`, containing `async_runtime.py`, alongside this plugin.
Both PostgreSQL and DynamoDB use the existing task table:
the initial task and execution intent are created atomically, and conditional
updates prevent a late result from replacing a terminal decision. No schema
migration is required.

## Configuration

Async acceptance is disabled by default. Configure these server settings or
environment variables:

| Setting | Default | Meaning |
| --- | --- | --- |
| `A2A_ASYNC_TASKS_ENABLED` | `false` | Enable process-owned async submissions. |
| `A2A_ASYNC_AGENT_ALLOWLIST` | empty | Explicit published agent IDs, as a list or comma-separated string. |
| `A2A_ASYNC_AUTO_WAIT_SECONDS` | `0` | Seconds to wait for an ordinary new `message/send` before returning a Task. Zero disables automatic selection. |
| `A2A_TASK_EXECUTION_TIMEOUT` | `600` | Total execution budget, including handler setup and persistence. Tokens do not extend it. |
| `A2A_TASK_QUEUE_TIMEOUT` | `60` | Maximum delay between committing intent and starting execution. |
| `A2A_TASK_CANCEL_GRACE` | `10` | Maximum wait for backend cancellation and cleanup. |
| `A2A_ASYNC_MAX_TASKS` | `32` | Maximum active tasks per process; overload is rejected before reservation. |

Server settings take precedence over the environment; lowercase setting names
are accepted. Durations must be finite, positive, and at most 86,400 seconds,
except that the automatic wait also accepts zero.
Clients cannot increase these budgets through request metadata.

Enable only handlers verified for this execution profile. Synchronous and
asynchronous `ask_model` methods are supported, with or without token output.
Native queued backend continuations require their own observation adapter;
Banyanos and remote A2A queued executions should continue to use their existing
backend-specific lifecycle.

## Submission and observation

```json
{
  "jsonrpc": "2.0",
  "id": "request-1",
  "method": "message/send",
  "params": {
    "configuration": {"returnImmediately": true},
    "message": {
      "messageId": "unique-client-message-1",
      "role": "ROLE_USER",
      "parts": [{"text": "Perform the long-running analysis."}]
    },
    "metadata": {
      "operation": "task_execution",
      "agent_uuid": "published-agent-id",
      "stream": true
    }
  }
}
```

The initial result has an `id`, `contextId`, and `TASK_STATE_SUBMITTED`.
Poll `tasks/get` with `params: {"id": "<returned task id>"}`. The artifact named
`response` is a replaceable snapshot: replace its displayed contents when a
new snapshot arrives. Do not append an entire snapshot as another token.

`stream` selects the handler output mode independently of immediate return.
For non-streaming handlers, the final artifact may be the first output.
Async progress is available through owner-authorized snapshots and private
live streams. The legacy partition broadcast never carries these events.

With async enabled and `A2A_ASYNC_AUTO_WAIT_SECONDS=15`, an allowlisted
agent starts one persisted task for each new chat request. If it succeeds
within 15 seconds the caller receives the final Message. Otherwise the caller
receives the Task and can poll `tasks/get` or respond to a pending approval.
The wait expiring does not cancel or restart work. `returnImmediately: true`
skips the wait. Omitted and false values both use the configured wait.
The execution, queue and cancellation limits remain independent.

## Live task streaming

For automatic handoff, open the authenticated task SSE stream before submitting
`message/send`. Use the new message ID and published agent ID.

```text
GET /{endpoint_id}/a2a_sse?message_id={messageId}&agent_id={agentId}
GET /{endpoint_id}/a2a_sse?task_id={taskId}
```

The stream emits task status, answer artifacts, separately tagged reasoning
artifacts, and approval requests. After submission returns a Task, clients can
also subscribe with `task_id`. Delivery is scoped to the authenticated actor,
tenant partition, agent, and message/task identity. A task stream is live-only
and closes after a terminal status. If the bounded client queue overflows, it
emits `stream_gap` and closes. Reconnect and recover the authoritative
snapshot using the owner-authorized `tasks/get`. Use the same `Part-Id` and
authenticated `user_id` or `sub` on all requests. The gateway, daemon and
plugin need matching task streaming support in the same process.

Task events do not enter the shared SSE replay history. The existing general
partition stream remains unchanged. A caller without a trusted gateway user
ID can still poll tasks, but cannot open a task-scoped stream.

With a zero wait, disabled async, or an agent outside the allowlist, ordinary
requests retain blocking behavior. `message/stream` stays unchanged. Explicit
async submissions to a disabled service still return a typed error.

The public ID is scoped by trusted tenant, actor, published agent, and
`messageId`. Identical retries return the same task without another invocation.
Reusing that identity with different parts, conversation, streaming mode, or
reasoning settings is rejected. Start subsequent turns with a new `messageId`
and the returned `contextId`; do not supply a previous `taskId`. Async task IDs
are reserved against writes through legacy message execution.

The trusted actor must also match for reads, cancellation, and approval
resolution. Raw forwarded authorization remains transient worker context and
is never stored in the work intent. A credential that expires during a backend
call can still cause that call to fail; there is no delegated credential renewal
service in this increment.

## Cancellation, deadlines, and process lifecycle

`tasks/cancel` atomically commits `CANCELED`, then cancels local observation and
requests backend termination. A cancellation on another process is noticed by
the owning worker's bounded polling loop. The response explicitly records
`remote_stop_confirmed: false`: a public cancellation is not proof that an
external process stopped. A handler's `cancel_run` return value is honored.

Streaming handlers publish their existing run-ID chunks for cancellation and
approval routing. Non-streaming custom handlers can call the transient
`context["on_run_id"](backend_run_id)` callback and cooperate with
`context["cancel_event"]`; without a backend reference, remote shutdown cannot
be confirmed.

Execution timeout persists `FAILED` with `execution_deadline_exceeded`, attempts
a bounded backend stop, and fences later output. The execution budget replaces
the legacy stream-drain budget in async mode, including during continuous output.
Approval/auth interruptions remain visible and share that overall budget.
An async tool permission appears as `INPUT_REQUIRED` with `metadata.pendingApproval`.
Send `approval_response` with `approval_task_id` and `approved` to the owning
process. Once the handler accepts the decision, the task returns to `WORKING`
and clears `pendingApproval` unless it already finished or changed interruption.
Declining a tool can also resume the agent so it can respond to the denial.
`A2AProtocolServer.close()` cancels active workers, persists shutdown failures
where storage is available, and closes the managed loop.

This profile requires a persistent process and is rejected in AWS Lambda.
Work intent and results survive process loss, but active backend calls do not
automatically resume. After the recorded acceptance/execution deadline,
`tasks/get` converts orphaned work to `FAILED` without invoking the backend
again. A crash between reservation and dispatch has the same conservative
failure policy. Distributed leases, restart-safe dispatch/reconciliation,
and an event outbox remain separate delivery phases; this profile does not
claim those guarantees.

## Validation

```powershell
$env:PYTHONPATH = "..\silvaengine_daemon;."
python -m pytest a2a_protocol_plugin/tests/test_async_tasks.py -q -o addopts=
python -m pytest a2a_protocol_plugin/tests/test_async_repositories.py -q -o addopts=
```

The repository suite runs actual DynamoDB operations in Moto (a development
dependency). Set `A2A_ASYNC_TEST_POSTGRES_URL` to additionally exercise PostgreSQL.
Its PostgreSQL fixture creates and removes a unique temporary schema and does
not truncate or modify existing application tables. Tests cover concurrent
reservations, competing terminal updates, tenant filtering, task teardown,
output preservation, capacity, cancellation, deadlines, and shutdown.
