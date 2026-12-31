# Management agent interactions

**Status:** **CURRENT source**; this is a source-backed view, not a live
deployment claim. **TARGET/UNKNOWN:** provider-neutral
`github-service` and PR callback telemetry are not represented.

The gateway task database is schema v10. The Management task detail view
projects the stored source revision, plan-set revision, and revision-bound
Preflight/Quality evidence. The task audit ledger/API exist, but a complete
audit-history UI is not established; this page is not a substitute for the
ledger.

Expand a task in **Management → Tasks** to see **Agent interactions** above
the existing execution, failure and configuration details. It refreshes with
the task every ten seconds. The view is read-only and requires the same
management authentication as task details.

## What the view actually knows

- **Supervisor:** whether a durable plan exists, not its contents.
- **Preflight / Quality:** the recorded verdict and its exact source/plan-set
  or patch binding when available. A current task workflow has one plan entry;
  this view does not represent multi-domain plan aggregation.
- **Supervisor → worker:** the latest stored Kubernetes job name, not pod
  health or confirmation of a running coder.
- **Coder / worker → supervisor:** a retained candidate/candidate-failed
  callback and its sandbox validation status. Individual model calls are not
  tracked. The terminal supervisor result replaces the worker result, so a
  completed task can correctly show no retained worker result.
- **Task role:** the role selected from the authoritative GitHub issue labels
  and persisted with the task snapshot. The `documentation` label routes to the
  documentation worker; otherwise tasks use the coder. Candidate events name
  the selected worker role.
- **Judge → supervisor:** a persisted numeric review score in `[0, 1]`, when
  present in the terminal result. No acceptance threshold or pass/fail decision
  is inferred from this number.
- **Retry guidance:** latest closed-vocabulary failure source, attempt number,
  and allowlisted review topics (tests, correctness, security, scope,
  patch-integrity). Human PR comment intake is not connected.
- **Outcome:** task state and the existing Human review pull-request link.
  Completion is not human approval or merge.

The gateway `/api/v1/tasks/{id}` includes `coordination.plan_recorded`
and `coordination.retry_guidance`, projected from existing durable `plan` and
`retry_feedback` columns. The management adapter revalidates that projection
and adds `coordination.judge_score` from the existing result. No database
migration or new runtime event is needed for this projection.
Only fixed stage/topic vocabularies, a bounded integer attempt, a boolean
and a bounded numeric score are added to the management response. Raw plans,
prompts, model reviews, exception payloads, patches, credentials and endpoint
configuration are not added.

The task detail page's gate evidence is a projection of persisted records, not
an independent evaluator or an approval control. Preflight acceptance is bound
to the exact plan-set and source revisions; Quality is bound to the exact
validated patch and source revision. Publication and completion require
matching Quality `PASS`. This source behavior is not evidence that V1 as a
whole, a live deployment, or a complete audit interface exists.

This is a **snapshot, not an ordered event history**. Requeue clears a candidate
result but can retain a previous job and feedback. Attempts can span those
records; no timestamps, durations, in-flight judge status, worker identity or
per-attempt handoff history are fabricated. Missing/malformed telemetry is
shown as not recorded. API errors use the existing retry state rather than
displaying a false empty interaction history.
Manual retries can inherit diagnostic guidance from their `retry_of` task; the
saved attempt number can therefore refer to the original task. The retired
caller-supplied feedback endpoint is not a PR-comment integration.

## Documentation tasks

The gateway fetches and validates GitHub issue metadata before assigning a role.
Only the case-insensitive `documentation` issue label selects `doc`; a role in
the intake payload cannot override that decision. Retries inherit the original
persisted role. The documentation worker uses the coder model and endpoint,
receives repository-read, candidate-edit and sandbox-validation tools, and is
restricted to `docs/**/*.md` plus the approved root guides (`README.md`,
`CONTRIBUTING.md`, `CHANGELOG.md`, `SECURITY.md`, and `CODE_OF_CONDUCT.md`).
The supervisor independently checks candidate paths before review and
publication. Documentation candidates still pass the pinned repository
validation policy, judge review, and supervisor-only human-review PR flow.

## Model and prompt revisions

Management → Models can draft and validate coder/judge model IDs plus bounded
worker, planner and judge guidance. Apply requires the loaded config hash and
the same authenticated, same-origin Management request checks as other writes.
The gateway validates a fixed role/field allowlist, records the operator and
timestamp, and atomically advances the active revision only when the expected
hash still matches. Prompt guidance cannot change catalog tools, roles, file
limits, credentials, task authority or response contracts; agent definitions
remain read-only. Endpoints, context settings, compute arguments and inference
pod rollouts are not managed here.

The gateway stores immutable config revisions in the durable task SQLite
database on the existing task-state volume. Each newly accepted task pins the
active version and hash in its task row; the supervisor reads that exact
revision for planning, worker dispatch and judging. Running tasks keep their
original snapshot. No Helm-owned ConfigMap is written and applying a revision
does not restart inference pods.

Helm provides the initial config seed only. Once the database has been seeded,
subsequent chart values do not replace the active UI-managed model or prompt
revision. Use Management for those live changes and include the task-state
database in the existing backup/retention plan so task snapshots remain
available. ConfigMap reads remain only for tasks pinned before this revision
store was introduced.

## Local checks

From the repository root, using the service test environment:

```sh
python3 -m pytest \
  orchestrator/gateway/test_task_opaque_ids.py \
  orchestrator/shared/test_functional.py \
  -q --basetemp=.pytest-tmp
```

The retained suite exercises portal authentication and HTTP behavior, the
Helm-rendered TLS/readiness contract, and the gateway's complete task lifecycle.
