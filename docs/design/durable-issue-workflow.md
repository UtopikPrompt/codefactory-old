# Durable Issue Workflow

**Status:** **CURRENT source:** GitHub Actions manual Ready reconciliation/retry,
read-only GitHub Projects GraphQL polling, gateway-owned SQLite v7, and
supervisor-signed RS256 task capabilities are source-visible. They are not
evidence of a live or released deployment.
**TARGET/UNKNOWN:** the provider-neutral bidirectional event adapter and PR
callback service described below are not implemented.

This document distinguishes source-verified behavior from the target event
architecture. It does not claim live runtime acceptance. The implementation
update plan and open decisions are in
[durable-issue-workflow-plan.md](durable-issue-workflow-plan.md).

## Current GitHub Workflow

The current source path is **GitHub Actions OIDC Ready reconciliation →
GitHub Projects GraphQL read → durable task admission → resident LangGraph
execution → GitHub branch/PR and configured reviewer request**:

1. [The drain workflow](../../.github/workflows/drain.yaml) is manually
   dispatched with either `reconcile_ready` or `retry`. Issue `opened`,
   `reopened`, and `assigned` events no longer create tasks. A recurring poll
   also runs in the gateway when Project settings and a read token are
   configured; its interval defaults to 60 seconds and is operator-configurable.
2. Ready reconciliation reads the configured Project and single-select status
   field through GraphQL queries only. The status field's exact `Ready` value is
   the sole eligibility signal. Project ID, field ID, read-only token access,
   and who may set or revoke Ready remain under Issue Manager authority. The
   gateway does not mutate Project status.
3. The gateway stores immutable issue/Project snapshots and the latest
   project-item observation in SQLite v7. It admits a Ready issue through the
   existing task store and its unique repository/issue parent-task key.
   Duplicate polls reuse the same task; reopened or materially changed issues
   retain a new snapshot linked to that task rather than creating another
   parent.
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
8. The supervisor persists the plan and holds the task in `queued` until an
   explicit Preflight `ACCEPT` matches that plan digest. No default verdict is
   created; evaluator identity/criteria remain unconfigured, so tasks remain
   queued until a trusted gate caller records a verdict. The supervisor Judge
   records Quality evidence for the exact validated patch; write-token
   issuance, publication, and completion require matching `PASS` evidence.
   Task states remain `queued`, `running`, `completed`, or `failed`. There is no
   per-task credential lifecycle, cleanup operation, or label/comment
   synchronization.
9. Human PR comment intake is not implemented. The caller-supplied feedback
   disposition endpoint was removed because it lacked provider context and
   participant authorization; v7 retains existing records only as redacted
   audit references. No external feedback can start a retry or code change.

Relevant current-source references: [drain workflow](../../.github/workflows/drain.yaml),
[Ready provider and reconciliation](../../orchestrator/gateway/ready_reconciliation.py),
[role validation](../../orchestrator/gateway/security.py),
[task lifecycle](../../orchestrator/gateway/task_store.py),
[task API](../../orchestrator/gateway/task_api.py), and
[PR publication](../../orchestrator/supervisor/candidate_workflow.py). Setup
and deployment constraints are in [new-repository setup](../operations/new-repo-setup.md).

## Target Provider-Neutral Bidirectional Event Flow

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
