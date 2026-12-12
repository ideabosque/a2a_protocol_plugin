# a2a_protocol_plugin

Implements SilvaEngine's Agent-to-Agent (A2A) protocol endpoints using the official
A2A SDK. Shared gateway dispatch, partitioning, persistence primitives, GraphQL,
serialization, async helpers, and SSE infrastructure come from `silvaengine_daemon`.
Authentication is handled by the gateway.

Agent handlers connect A2A tasks to core SilvaEngine agents, Hermes, OpenClaw,
goose, pi and omp. The pi and omp handlers communicate with the HTTP/SSE
sidecar in `docker-a2a-gateway/pi`, which runs the agent in RPC mode (pi or
omp) and retains session files for conversation resume. Queued steering and
follow-up requests leave the original
caller's run open; only its owning request closes the live session process.

Handlers may return structured application output alongside their reply:

```python
{
    "content": "Please review the proposed request.",
    "output_data": {"proposal": {"proposalId": "example", "proposalVersion": "1"}},
    "metadata": {},
}
```

The bridge preserves an explicit `output_data` dictionary from the handler's
final result. The executor stores its keys in the task's `outputData` alongside
the reply's `content`, and returns the structured output as an A2A data part.
Streaming carries the final structured output in the same SDK message as the
accumulated text. Plain replies keep their existing `{"content": ...}` storage
shape. Failed or canceled turns do not expose structured output.

This transport does not parse proposal objects from chat text or request
metadata. Application handlers validate their own output contract; consumers
still verify the emitting task's ownership and the exact proposal version
before acting. Task identity, tenant, agent and lifecycle remain executor-owned.

See [development guidance](AGENTS.md), the [development plan](docs/DEVELOPMENT_PLAN.md),
the [long-running tasks and SSE delivery plan](docs/LONG_RUNNING_TASKS_DEVELOPMENT_PLAN.md),
and the [pi integration plan](docs/PI_INTEGRATION_PLAN.md),
the [omp integration plan](docs/OMP_INTEGRATION_PLAN.md).

Explicit asynchronous submissions and process-owned long-running execution are
available behind `A2A_ASYNC_TASKS_ENABLED` and an agent allowlist. See
[asynchronous task configuration and guarantees](docs/ASYNC_TASKS.md) for
submission examples, snapshot polling, cancellation, deadlines, and the
process-restart limitations.
