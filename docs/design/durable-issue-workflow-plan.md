# Durable Issue Workflow Plan

**Status:** **CURRENT source (not live/deployment evidence):** GitHub Actions
Ready reconciliation, authoritative GitHub Projects GraphQL polling,
HMAC-verified Projects webhook delivery triggers, gateway task-database schema
v10, and task-capability handling are source-visible. **APPROVED V1 TARGET:**
the decision record is not implementation proof; V1 is **NOT IMPLEMENTED /
NOT LIVE**. Provider-neutral intake and PR callbacks are deferred from MVP.

This plan records source-backed current behavior and target scope from
[durable-issue-workflow.md](durable-issue-workflow.md). It does not claim a
live runtime run or deployment.

## Capability Disposition

| Capability | Disposition | Evidence/status |
| --- | --- | --- |
| GitHub Actions OIDC Ready reconciliation/retry | Implemented | `.github/workflows/drain.yaml` manually invokes the read-only Project reconciliation API or retries a failed task. Issue lifecycle events no longer spawn tasks. |
| GitHub Project `Ready` reconciliation | Implemented in source | `orchestrator/gateway/ready_reconciliation.py` reads a configured Project/status field with GraphQL, retains item snapshots, and admits one parent task per repository/issue. The gateway poller defaults to 60 seconds. Revocation enqueues a durable cancellation; the supervisor confirms Job/Pod quiescence before completing it. Project selection/credentials and polling latency remain operator/product boundaries. |
| GitHub Projects webhook | Implemented as a reconciliation trigger | HMAC verification and delivery identification precede authoritative GraphQL reconciliation. Polling remains authoritative; this is not PR-feedback intake. |
| Immutable task revisions | Implemented in source | Task-source, task-plan-entry, and plan-set revisions are immutable. The current workflow produces one task-plan entry; multi-domain aggregation is not implemented. |
| Preflight before worker dispatch | Exact revision barrier enforced; evaluator unresolved | Worker reservation requires `ACCEPT` bound to the exact plan-set and source revisions; no verdict is synthesized. V1 evaluator identity, criteria, and authorization remain open. |
| Quality before publication/completion | Exact revision barrier enforced | Quality evidence is bound to the exact validated patch and source revision. Write-token issuance, PR publication, and completion require matching `PASS`. |
| Issue role selection | Implemented | `orchestrator/gateway/security.py` assigns `doc` for case-insensitive `Documentation`, otherwise `coder`; caller cannot choose the role. |
| Durable task execution | Implemented | Gateway task records and the resident supervisor/LangGraph source define task authority and execution. Checkpoints support resume; DB owns results and lifecycle. |
| GitHub branch/PR publication and reviewer request | Implemented behind Quality | `orchestrator/supervisor/candidate_workflow.py` publishes through CodeHost GitHub APIs and requests configured reviewers only after the gateway verifies Quality `PASS`; there is no merge operation. |
| GitHub label/comment synchronization | Not implemented | Gateway-owned task state is `queued`/`running`/`completed`/`failed`; it does not synchronize labels or ingest PR comments. |
| Provider-neutral inbound event adapter | Deferred from MVP; not implemented | A GitHub Projects webhook trigger does not provide provider-neutral intake. |
| Provider-neutral PR-comment/review callbacks | Deferred from MVP; not implemented | No external PR review/comment callback or triage is implemented. |
| Provider-neutral `github-service` | Target/unknown | Name for a future adapter boundary; implementation and routes are not selected by this plan. |
| Separation of EventProvider and CodeHost | Target architecture | Distinct responsibilities/interfaces; one product such as GitHub may fill both roles. |
| Additional providers | Future target | Not implemented or selected. |
| GitHub Project status projection and parent rollup | Not implemented | Ready reconciliation is read-only; it does not write Project status or maintain parent rollups. |

References to current implementation: [GitHub Actions workflow](../../.github/workflows/drain.yaml),
[Ready reconciliation](../../orchestrator/gateway/ready_reconciliation.py),
[gateway role validation](../../orchestrator/gateway/security.py),
[task lifecycle](../../orchestrator/gateway/task_store.py),
[task API](../../orchestrator/gateway/task_api.py), and
[PR publication](../../orchestrator/supervisor/candidate_workflow.py).

## Future Flow (Deferred From MVP; Open)

1. An **EventProvider** delivers an issue or other explicitly accepted event.
   Its adapter authenticates and normalizes the provider payload.
2. The adapter records/enqueues a durable task using the yet-to-be-defined
   event and task identity rules.
3. The task database remains authoritative for durable execution status and
   results; LangGraph runs CodeFactory code work.
4. A separate **CodeHost** role creates/updates the branch and pull request.
5. PR comment/review events from the CodeHost return through the adapter and
   re-enter workflow processing as normalized events.

EventProvider and CodeHost may be the same product, including GitHub, but their
interfaces, credentials, and responsibilities remain distinct. The target
does not assume one provider or host per installation. The current GitHub
Projects reconciliation and manual Actions OIDC dispatch are not the target
adapter. The eventual target excludes legacy,
compatibility, and mock-mode implementations; none of that target constraint
means a provider-neutral implementation already exists.
The future PR callback route must remain separate from task worker broker/result
and supervisor control-plane routes; its exact path is **UNKNOWN**.

## Decisions Required Before Implementation

These are deliberately unresolved; this plan does not select or infer their
answers:

- **Event allowlist:** accepted inbound issue/event types and outbound PR
  comment/review event types; filtering and label interaction.
- **Authentication and credentials:** signature/identity verification,
  authorization, scopes, storage, rotation, and EventProvider-versus-CodeHost
  credential separation.
- **Canonical contract and identity:** normalized event envelope, provider
  identity mapping, task/thread identity, event identity, and PR identity.
- **Delivery semantics:** deduplication, ordering, replay, retry, failure
  acknowledgment, reconciliation, and behavior after partial failure.
- **Provider/CodeHost mapping:** cardinality, configuration ownership, and how
  inbound provider events select a repository host.
- **Comment/review/merge authority:** which actors/events can affect workflow,
  what transitions they authorize, and whether merge is ever in scope. Current
  implementation does not merge.
- **PR uniqueness:** stable PR key and guarantees across duplicate events,
  retries, task attempts, and host API failures.
- **Actions intake retirement:** cutover, in-flight task handling, rollback,
  and safeguards against missed or duplicate intake.
- **Label role policy:** continued or changed meaning of `Documentation`,
  and any future labels. Current behavior is case-insensitive
  `Documentation` → `doc`; labels do not determine Ready eligibility.

The approved V1 target specifies one parent per issue, with retry outcomes as
revisions; that is not a claim about current retry implementation. The
GitHub-specific Ready source path does not implement automatic Judge
handling for material issue edits, `In Progress` projection, multi-step Project
coordination, parent rollup, or PR-comment/review intake. Revocation detection
is polling-based and delayed up to the configured interval; cancellation is
complete only after Job/Pod quiescence. These boundaries must not be inferred
from the provider-neutral flow.

## Scope And Validation Record

This authorized slice changes documentation only. It does not change source,
tests, chart configuration, GitHub configuration, deployment, or cluster
resources. No tests or live Project poll are claimed.
