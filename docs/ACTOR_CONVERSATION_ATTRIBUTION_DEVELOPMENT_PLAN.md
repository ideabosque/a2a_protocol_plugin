# Actor Conversation Attribution Development Plan

Updated: 2026-12-09. Status: **implemented on feature/actor-conversation-attribution** —
unit + PostgreSQL integration (migration up/down, attribution round-trips, aggregation)
and gateway goose E2E (`docker-a2a-gateway` `tests/goose/test_actor_attribution_live.py`,
21/21) verified 2026-12-10; pre-rollout caveats in §8 remain.

## 1. Outcome

Persist the authenticated requesting actor on A2A task and message records, and
provide a self-service query for that actor's attributed conversations. Actor
identity must come from the gateway's trusted context.

The A2A `contextId` remains the conversation key. Backend session/thread mappings
remain tenant-scoped in `a2a_settings`; this enhancement does not introduce a
second conversation identifier or replace backend history.

Current persistence can trace a conversation when its `contextId` is known, but
cannot answer the reverse question: "which conversations belong to this user?"
The JSON-RPC entry point in `a2a_protocol_plugin/main.py` already captures
`_gateway_actor_id` from trusted gateway context. This plan extends that identity
into durable task/message attribution and authorized retrieval.

`actor_id` identifies the requester responsible for a record. On an agent
response, it identifies the requester for that turn, not the responding agent.
Existing agent identifiers retain their meaning.

## 2. Identity and security rules

- Source identity from trusted gateway context: `user_id`, falling back to
  `user.sub`. Treat the resulting ID as an opaque string; normalize an absent or
  empty value to null in persistence.
- Client-supplied metadata, GraphQL arguments, raw authorization headers,
  `thread_uuid`, and `contextId` cannot establish or override actor identity.
  Authentication remains the gateway's responsibility.
- Set `_gateway_actor_id` and `partition_key` after merging untrusted request
  data. Apply the same identity contract to JSON-RPC and GraphQL entry points;
  do not assume the JSON-RPC context builder also runs for GraphQL.
- Scope every read/write by the trusted `partition_key`. Self-service reads
  additionally require the trusted actor. Fail closed when either is missing;
  a missing actor must never remove the actor predicate.
- Assign attribution at record creation and keep it immutable. Updates, retries,
  SDK saves, cancellation, and background completion must neither replace nor
  clear it. A later authenticated request must not claim an unattributed row.
- Flows currently permitted without an end-user identity may create unattributed
  records. They receive no self-service history access through this enhancement.
- Existing rows remain unattributed and excluded from self-service discovery.
  Do not infer ownership from backend session IDs, message contents, or a
  caller's knowledge of a record identifier.
- Cross-actor administrative access requires an explicit gateway-authorized
  policy. An `actorId` argument or membership in the same tenant is not such a
  policy. Adding an administrative impersonation API is outside this phase.

Before exposing self-service access, define the authorization boundary for
conversation continuation and transcript reads. A caller-supplied `contextId`
does not prove ownership. New private conversations must reject another actor's
attempt to reuse their attributed context within the same partition. Historical
unattributed or mixed-actor contexts must not be silently claimed or returned as
an actor's complete private transcript. Shared conversations require a separate
authorization design.

## 3. Persistence changes

### Tasks: `a2a_tasks` / DynamoDB `a2a-tasks`

- Add nullable `actor_id`.
- Add PostgreSQL index `idx_a2a_tasks_partition_actor_created` on
  `(partition_key, actor_id, created_at)`.
- Store the trusted actor on the first successful task insert, including an
  insert performed by the SDK task store.
- Preserve the stored actor on every update, including updates without a
  request context. Enforce this in the repository write path, not only in the
  executor. Concurrent creation/retry handling must not overwrite attribution.
- Add the nullable DynamoDB attribute and support it in both repository
  implementations, row normalization, and GraphQL output types.

### Messages: `a2a_messages` / DynamoDB `a2a-messages`

- Add nullable `actor_id`.
- Add PostgreSQL index `idx_a2a_messages_partition_actor_context` on
  `(partition_key, actor_id, context_id)`.
- Store the same actor on both user messages and agent responses in that turn.
- Preserve it on updates. For task-linked asynchronous responses, use the
  persisted task's attribution rather than the identity of a polling worker.
- Add the nullable DynamoDB attribute, repository support, normalization, and
  GraphQL output field.

### Migration

- The migration head at review is `0007_add_task_id_to_messages.py`. Recheck it
  during implementation; use `0008_add_actor_id_to_a2a_records` if still next.
- Add both PostgreSQL columns and indexes, with a tested downgrade. Existing
  rows remain null; no automatic backfill.
- Update both backend models and repositories together. No new table is
  proposed, and existing PostgreSQL RLS remains partition-based. Actor checks
  belong in authorized access paths; these columns do not add actor-level RLS.
- Preserve PostgreSQL session cleanup in `finally` blocks, including new
  resolver paths that establish tenant context.

## 4. Runtime propagation

Audit all creation and update paths before changing persistence contracts:

| Path | Required behavior |
| --- | --- |
| `main.py` and `handlers/a2a_server.py` context construction | Reassert trusted identity after metadata merging; verify every exposed entry path. |
| `handlers/a2a_taskstore.py`: `DynamoDBA2ATaskStore.save(task, context)` | Read the trusted actor from `ServerCallContext.state` on insert; preserve the stored actor on subsequent SDK saves. This store serves both backends. |
| `handlers/a2a_executor.py`: `A2ADaemonExecutor` | Carry the same actor through initial task persistence and all subsequent status writes. Do not rely on the executor being the first task writer. |
| `handlers/a2a_ai_agent_utility.py` | Carry attribution through `execute_ai_agent_non_streaming`, `execute_ai_agent_streaming`, `_persist_user_message`, and `_persist_thread_run_message`. |
| `handlers/a2a_core.py`, `handlers/a2a_utility.py`, and task/message mutations | Preserve trusted context through wrappers and repository calls; never accept an actor override from request arguments. |
| Legacy task/message operations and deferred completion workers | Inventory each write path; either propagate trusted attribution or explicitly retain null for a flow with no authenticated actor. |

Keep request identity request-scoped. Do not store it on shared `Config`, a
shared handler, or the task-store instance. Workers completing an existing task
must load its actor using the trusted partition and task ID.

If handlers need identity, assign `_gateway_actor_id` after metadata
normalization. SDK task metadata and backend responses are not trusted actor
sources. Reject foreign-actor task/context reuse before invoking a backend or
writing messages; persistence checks alone occur too late to protect history.

## 5. Retrieval API

### GraphQL contract

- Add read-only nullable `actor_id` fields to task/message GraphQL types, subject
  to the access policy of the containing query.
- Do not add `actor_id` or `_gateway_actor_id` mutation arguments. Internal
  writes derive attribution from trusted context.
- Actor filtering is an internal repository capability. For self-service task
  and message lists, resolvers inject the authenticated actor; callers cannot
  select a different one.
- Existing CRUD surfaces are administrative in purpose. Confirm their gateway
  authorization before reuse. Preserve explicitly authorized administrative
  behavior; do not expose tenant-wide CRUD as a self-service history API.

Add a conversation lookup, tentatively `a2a_actor_conversations` in Python and
`a2aActorConversations` with the project's Graphene camel-case convention:

```graphql
a2aActorConversations(
  pageNumber: Int
  limit: Int
): A2AActorConversationList
```

This is a schema sketch. The query has no actor selector; the resolver derives
both actor and partition from trusted context. Validate pagination parameters
and set a bounded maximum page size.

Each returned item includes:

- `actor_id`
- `context_id`
- `last_task_at`
- `task_count`
- `last_status`

### Grouping and pagination

- Filter tasks by trusted `partition_key + actor_id` before aggregation.
- Exclude null/empty `context_id`; group by conversation key.
- Define `last_task_at` as the latest task `created_at` in that group, and
  `task_count` as the number of matching tasks. This measures task submission,
  not the time of the last token or status update.
- Take `last_status` from that latest task, using `task_id` as a deterministic
  tie-breaker for equal creation timestamps.
- Order conversations by `last_task_at` descending, then `context_id` ascending,
  and paginate the grouped results. Never paginate raw tasks before grouping.
- Return `total` as the number of matching conversations, not tasks. Document
  that page-number pagination can shift when new tasks arrive.

Discovery is based on retained, attributed tasks. Historical unattributed rows,
message-only contexts, and conversations whose tasks have been deleted are not
included. Do not promise complete backend conversation history.

### Transcript and ownership checks

Selecting a conversation does not authorize every message with the same
`context_id`. A self-service transcript must constrain partition, actor, and
context together. Apply equivalent ownership checks to any task/message detail
path exposed to the same users so that knowing an ID cannot bypass the list
filter. Resolve how unattributed and mixed-actor contexts are handled before
enabling continuation or transcript access.

## 6. Repository contracts

Both backends must support:

- Create task/message with trusted attribution, including null.
- Preserve attribution atomically on updates and retried inserts.
- Filter task/message records by partition and actor before pagination.
- Group conversations by partition and actor with consistent ordering/counts.
- Retrieve an authorized transcript by partition, actor, and context.

Use `silvaengine_daemon.repositories.get_repo(...)`; resolvers and handlers must
not import backend models. Define the conversation aggregation method on both
repositories rather than branching on backend type in a resolver.

PostgreSQL should group and paginate in SQL. Validate the proposed indexes
against representative queries before finalizing the migration.

For an initial small-history DynamoDB release, a partition-key query with actor
filtering is acceptable only with an explicit evaluated-item/read-cost budget.
Filtering still reads other actors' records within that partition. Traverse
underlying DynamoDB pages before computing complete groups; an empty filtered
page does not establish that there are no matches.

If the budget is reached, return a documented query-limit error. Never return
partial groups or an inaccurate `total` as if complete. Select and record the
budget and supported tenant-history size before release, and measure evaluated
items, consumed capacity, and latency. If representative histories exceed the
agreed budget or latency target, an actor-oriented GSI with a tenant-qualified
key becomes a release prerequisite. A GSI alone does not solve conversation
aggregation or stable pagination; validate those costs separately.

Start the new self-service query uncached. If caching is introduced, its key
must include partition, actor, and pagination inputs, with authorization
performed before cache access. Review existing `@method_cache` list paths
before exposing actor-scoped variants. Update `CACHE_ENTITY_CONFIG_*` and
`CACHE_RELATIONSHIPS_*` when adding cache dependencies, including invalidation
after task creation, status changes, and deletion.

## 7. Tests

### Focused regression coverage

| Area | Required assertions |
| --- | --- |
| Trusted identity | JSON-RPC and GraphQL use gateway identity; spoofed metadata and mutation arguments cannot set or change attribution; missing identity never broadens self-service reads. |
| SDK task store | Initial SDK inserts persist actor; later SDK saves, context-free updates, and retries retain it; shared store instances do not leak identity between requests. |
| Execution | Streaming and non-streaming paths attribute initial tasks, terminal states, user messages, and agent replies consistently. Cover failure and cancellation as well as success. |
| Deferred work | Completion without an end-user request uses persisted task attribution and the correct tenant; worker identity cannot replace it. |
| Immutability | Same-actor updates retain identity; a different actor cannot transfer ownership; null historical attribution cannot be claimed; concurrent creation preserves one valid initial attribution. |
| Authorization | Actor A cannot enumerate, read, or continue actor B's private conversation in the same tenant; the same actor ID in another tenant grants no access; guessed IDs and shared context strings do not bypass checks. |
| Aggregation | Repeated contexts yield one row; counts, timestamps, latest status, tie-breakers, exclusions, and multi-page results match across backends. |
| DynamoDB limits | Multiple storage pages, empty filtered pages, and budget exhaustion cannot produce silently incomplete results. |
| Cache isolation | Any reused cached access path isolates actors and tenants; status changes and deletion invalidate affected cached results. |
| Migration and compatibility | Nullable fields, indexes, upgrade/downgrade, old rows without the attribute, existing GraphQL clients, and protocol response contracts remain valid. |

Use scripted handlers for deterministic streaming/non-streaming tests. Exercise
the actual SDK save path and repository boundaries; executor mocks alone do not
prove initial attribution or authorization.

Extend the existing executor, task-store, authorization-context, migration,
message-response, and PostgreSQL test areas. Add DynamoDB repository coverage
using the suite's supported local test infrastructure. Keep new pytest markers
registered.

### Gateway integration and test scripts

In `C:\Users\bibo7\gitrepo\docker-a2a-gateway`, plan an authenticated end-to-end
scenario with two actors in one tenant and the same actor ID in a second tenant:

1. Submit streaming and non-streaming turns and record their task/context IDs.
2. Verify persisted attribution, own-conversation discovery, and transcript
   access through gateway routes.
3. Attempt metadata spoofing, foreign-actor lookup, guessed-ID access, and
   foreign-context continuation; verify denial before backend execution.
4. Complete a deferred task and verify attribution remains the submitter's.
5. Verify existing authorized administrative flows still behave as documented.

Enhance the gateway test scripts and its repository-level testing documentation
with required identities, tenant fixtures, commands, expected results, and
cleanup. Plugin-only test documentation is insufficient for this integration.
Confirm the applicable gateway instructions and existing script names during
implementation; changes outside this plan are a separate implementation step.

### Validation evidence

Run focused tests first, followed by applicable executor, repository, protocol,
and message-response regressions. PostgreSQL integration and migration
upgrade/downgrade require a configured database; live gateway tests require the
existing opt-in flags and test credentials. Record passed, failed, skipped, and
blocked checks separately. An unavailable backend is not evidence of parity.

## 8. Delivery sequence

1. **Settle contracts:** inventory write/read paths; verify trusted GraphQL
   context; agree on self-service versus administrative authorization,
   continuation rules, pagination, and DynamoDB budgets.
2. **Add persistence:** implement both backend models/repositories and the
   PostgreSQL migration; verify immutable attribution and legacy-row behavior.
3. **Propagate identity:** cover SDK task-store creation, executor writes,
   streaming/non-streaming bridges, legacy operations, and deferred completion.
4. **Add authorized retrieval:** implement conversation aggregation, output
   types, transcript checks, and any actor-safe cache changes.
5. **Validate integration:** extend plugin tests and gateway scripts; run both
   backend checks and authenticated end-to-end scenarios.
6. **Document and roll out:** update plugin and gateway testing/deployment
   guidance; apply additive schema changes before deploying code that requires
   them. Enable self-service access only after authorization and capacity
   acceptance checks pass.

Each implementation step includes its focused tests. Completion requires
evidence for both backends, spoofing/cross-actor denial, first-insert attribution,
and unchanged existing client contracts. Reverting application code should not
require immediately dropping the additive columns; coordinate any later
database downgrade with all readers and writers.

## 9. Explicit non-goals

- No historical identity reconstruction or fabricated backfill.
- No cross-tenant actor enumeration.
- No replacement of backend-owned session history.
- No client-supplied identity support.
- No user-profile or identity-directory implementation.
- No changes to A2A wire methods, gateway SSE connection handling, or long-task
  scheduling. This attribution work must cover those execution paths where
  present without redesigning their transport.
- No shared-conversation membership or ownership-transfer feature.
