# Durable Issue Workflow

**Status:** **CURRENT source (not live/deployment evidence):** GitHub Actions
Ready reconciliation/retry, authoritative GitHub Projects GraphQL polling,
HMAC-verified Projects webhook delivery triggers, gateway task-database schema
v10, and supervisor-signed RS256 task capabilities are source-visible.
**APPROVED V1 TARGET:** a decision record, not implementation proof; V1 is
**NOT IMPLEMENTED / NOT LIVE**. Provider-neutral intake and PR callbacks are
deferred from MVP.

This document distinguishes source-verified behavior from the target event
architecture. It does not claim live runtime acceptance. The implementation
update plan and open decisions are in
[durable-issue-workflow-plan.md](durable-issue-workflow-plan.md).

## Current GitHub Workflow

The manually dispatched GitHub Actions workflow is the current temporary
intake trigger; its retirement/cutover is not implemented. The current source
path is **GitHub Actions OIDC Ready reconciliation →
GitHub Projects GraphQL read → durable task admission → resident LangGraph
execution → GitHub branch/PR and configured reviewer request**:

1. [The drain workflow](../../.github/workflows/drain.yaml) is manually
   dispatched with either `reconcile_ready` or `retry`. Issue `opened`,
   `reopened`, and `assigned` events do not create tasks. A recurring poll also
   runs in the gateway when Project settings and a read token are configured;
   its interval defaults to 60 seconds and is operator-configurable. A GitHub
   Projects webhook HMAC-verifies and identifies a delivery, then triggers
   authoritative GraphQL reconciliation. Polling remains authoritative; the
   webhook is optional acceleration, not PR-feedback intake.
2. Ready reconciliation reads the configured Project and single-select status
   field through GraphQL queries only. The status field's exact `Ready` value is
   the sole eligibility signal. Project ID, field ID, read-only token access,
   and who may set or revoke Ready remain under Issue Manager authority. The
   gateway does not mutate Project status.
3. The gateway stores immutable issue/Project snapshots and the latest
   project-item observation in task-database schema v10. It admits a Ready issue
   through the existing task store and its unique repository/issue parent-task key.
   Duplicate polls reuse the same task; reopened or materially changed issues
   retain a new snapshot linked to that task rather than creating another
   parent. Database schema v10 is not the separate `/api/v1` route version.
4. The supervisor claims queued tasks and runs the existing durable LangGraph
   workflow. The graph/checkpoint supports execution resume; task records
   remain authoritative for lifecycle and results.
5. Gateway validation reads the issue from GitHub and assigns role `doc` when
   a label is `Documentation` (case-insensitive), otherwise `coder`. Callers
   cannot choose the role.
6. Successful code work is published to a deterministic branch and pull
   request, and reviewers are requested according to configured reviewer
   policy. CodeFactory does not merge the pull request.
7. After a successful poll observes a not-Ready, archived, or absent item it is durably recorded as
   `not-ready`/`removed` and cannot admit a new task. Queued and running tasks
   are failed with a `ready-revoked` event; active worker Jobs receive durable
   deletion requests. The supervisor polls Job and task/attempt-labeled Pod
   state and keeps cancellation pending until the Job is absent or terminating
   with no active Pods. Retries remain blocked until then. A previously created PR URL is retained and no PR
   update/close/merge operation is issued after revocation.
8. The gateway records immutable task-source, task-plan-entry, and plan-set
   revisions. The current workflow produces one task-plan entry; multi-domain
   aggregation is not implemented. The supervisor holds the task in `queued`
   until Preflight `ACCEPT` matches the exact plan-set and source revisions.
   No default verdict is created; evaluator policy remains unresolved. The
   Judge records Quality evidence for the exact validated patch and source
   revision; write-token issuance, PR publication, and completion require
   matching `PASS` evidence.
   Task states remain `queued`, `running`, `completed`, or `failed`. There is no
   per-task credential lifecycle, cleanup operation, or label/comment
   synchronization.
9. Human PR comment/review intake and triage are not implemented and are
   deferred from MVP. The Projects webhook only triggers reconciliation; it
   does not ingest PR feedback. No external feedback can start a retry or code
   change.

Relevant current-source references: [drain workflow](../../.github/workflows/drain.yaml),
[Ready provider and reconciliation](../../orchestrator/gateway/ready_reconciliation.py),
[role validation](../../orchestrator/gateway/security.py),
[task lifecycle](../../orchestrator/gateway/task_store.py),
[task API](../../orchestrator/gateway/task_api.py), and
[PR publication](../../orchestrator/supervisor/candidate_workflow.py). Setup
and deployment constraints are in [new-repository setup](../operations/new-repo-setup.md).

## Future Provider-Neutral Flow (Deferred From MVP; Open)

The target separates the source of events from the system that hosts code:

- **EventProvider** is responsible for delivering inbound issue/events and
  forwarding CodeHost-originated PR-comment/review events back to CodeFactory.
  A provider adapter verifies and normalizes provider-specific input into a
  canonical event contract.
- **`github-service`** is a **TARGET/UNKNOWN** provider-neutral name for the
  adapter boundary, not an implemented component or route.
- **CodeHost** is responsible for repository operations such as branch and PR
  creation. It may be the same product as EventProvider (for example, GitHub),
  but these are separate roles and must not be assumed to share an interface,
  identity, credential, or lifecycle.
- The task database remains the durable execution record, and LangGraph
  performs CodeFactory code work. Results and later provider events enter the
  workflow through the adapter rather than provider-specific workflow logic.

The approved V1 target specifies one parent task per issue and retry outcomes
as revisions. Current source task/retry behavior is not proof of that target.
The target sequence is: **EventProvider issue/event → provider adapter
(verification and normalization) → task database → LangGraph code work →
CodeHost branch/PR → PR-comment/review event → provider adapter →
workflow**.

Inbound intake and outbound PR-comment/review callbacks through a
provider-neutral adapter are **not implemented**. The current GitHub Actions
OIDC workflow remains the implemented intake path; the target does not silently
replace it. Additional providers are a future extension. The eventual target
must not retain legacy/compatibility paths or mock-mode implementations, but
that is a target constraint, not a claim about current code.
The PR callback route is separate from Actions intake, worker broker/result
routes, and supervisor control-plane routes; its name and contract are **UNKNOWN**.

## Explicitly Open Decisions

No choices are made here for the following items; they are required before
implementing the provider-neutral adapter or retiring the current intake:

- Which inbound and outbound event types are allowlisted, and how event
  filtering relates to issue labels.
- Authentication, signature verification, credential scope, rotation, and
  separation of EventProvider and CodeHost credentials.
- Canonical event envelope, provider-specific identity mapping, and stable
  task/thread/PR identity.
- Deduplication, replay, ordering, retry, failure acknowledgment, and any
  reconciliation behavior.
- Provider-to-CodeHost mapping, including whether one EventProvider may map to
  multiple CodeHosts or vice versa.
- Which comments/reviews are actionable, who may issue them, what authority
  they grant, and whether/when merge actions are permitted. Current behavior
  does not merge PRs.
- PR identity and uniqueness rules across retries, provider events, and
  CodeHost operations.
- Safe retirement of GitHub Actions issue intake, including the cutover and
  prevention of duplicate or missed tasks.
- Label policy for role selection and lifecycle semantics. Current behavior
  assigns the `doc` role for the case-insensitive `Documentation` label; labels
  do not determine Ready eligibility.

GitHub Project `Ready` reconciliation is a separate GitHub-specific source
path, not the provider-neutral EventProvider adapter described here. Polling
means upstream revocation is observed only on the configured interval; the
current default is 60 seconds. Live Project credentials/configuration, automatic Judge handling for material
edits, `In Progress` projection, and parent rollup remain outside this
implementation slice. The issue body is retained exactly, including embedded
attachment links, but separately attached asset bytes and Project-provided
Ready actor/transition timestamp are not available in the current snapshot.

This document records workflow scope only. Editing it does not change source,
GitHub configuration, deployment, or runtime behavior.
