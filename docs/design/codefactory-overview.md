# Code Factory Thinktank Overview

**Session:** Code Factory Thinktank, 2026-12-27  
**Source authority:** Read-only Thinktanks CodeFactory decision record
(session documents `ReadMe.md`, `Summary.md`, `Decisions.md`, and `Thoughts.md`)

This document distinguishes current source, the approved V1 decision record,
and work that remains open or deferred. Approval of the V1 direction is not
implementation or deployment evidence; V1 is **NOT IMPLEMENTED / NOT LIVE**.

## Supplied decisions — resolved but not inferred

| Decision | Status | Repository implementation boundary |
| --- | --- | --- |
| CF-D01 Intake and decomposition | **APPROVED V1 TARGET / PARTIALLY IMPLEMENTED IN SOURCE** | Current Ready reconciliation admits a durable task and records source revisions. The V1 decision is one parent per issue, with retries represented as revisions. Polling is authoritative; an optional webhook may accelerate discovery. Current implementation does not implement V1 retry-as-revisions behavior or multi-domain aggregation. |
| CF-D02 Preflight before execution | **APPROVED V1 TARGET / PARTIALLY IMPLEMENTED IN SOURCE** | Current worker reservation requires `ACCEPT` bound to the exact plan-set and source revisions. Current workflow produces one task-plan entry; multi-domain aggregation is not implemented. V1 evaluator identity, criteria, and authorization remain open. |
| CF-D03 Quality before publication | **APPROVED V1 TARGET / PARTIALLY IMPLEMENTED IN SOURCE** | Current publication and completion require `PASS` bound to the exact validated patch and source revision. V1 evaluator policy/independence and remaining acceptance detail are not established by this implementation. |
| CF-D04 Human feedback returns | **APPROVED V1 TARGET / NOT IMPLEMENTED** | No external PR review/comment callback or triage exists. V1 feedback authority and provider routing remain open; automatic rework is not implemented. |

## Core module boundaries

The repository currently contains:

- **Issue Gateway boundary:** GitHub Actions OIDC and the GitHub Projects
  webhook can trigger reconciliation. The webhook HMAC-verifies and identifies
  a delivery, then triggers authoritative GraphQL reconciliation; polling is
  authoritative. Task state is gateway-owned SQLite schema v10.
- **Agents:** resident LangGraph supervisor, bounded worker Jobs, and a judge
  candidate-review path.
- **Model Gateway boundary:** current supervisor configuration routes inference
  endpoints directly. A provider-neutral Model Gateway is **CF-P16 / NOT
  IMPLEMENTED**.
- **Management:** projected task state, configuration, and task audit records.
  The audit ledger/API exist; a full audit UI is not established.

GitHub Actions intake, direct GitHub publication, and PR callbacks are separate
paths. They must not be presented as provider-neutral `github-service`
implementation.

## Current source evidence (not V1 completion)

Gateway SQLite schema v10 includes:

- immutable task-source, task-plan-entry, and plan-set revisions;
- `preflight` verdicts bound to exact plan-set and source revisions, and
  `quality` verdicts bound to the exact patch and source revision;
- provider issue snapshots and latest Ready-item reconciliation state;
- pending Ready-revocation cancellation requests and their audit outcomes;
- append-only audit records for task, gate, and revocation decisions.

The current workflow produces one task-plan entry. Multi-domain plan
aggregation is not implemented. These source facts do not establish a live
deployment.
The manually dispatched GitHub Actions workflow is the current temporary
intake trigger; its retirement/cutover is not implemented.

Ready items enter the existing task/supervisor path. The supervisor persists a
plan entry and plan-set revision, then leaves the task queued until Preflight
accepts the exact plan-set and source revisions; no verdict is synthesized
when no trusted gate caller records one. The Judge records Quality evidence for
the exact validated patch and source revision before publication. Ready
removal is durably observed; queued/running tasks are stopped at the gateway
boundary and active Jobs remain pending until the supervisor confirms Job/Pod
quiescence. Polling is authoritative; a verified Projects webhook can
accelerate a GraphQL reconciliation but does not replace polling and is not PR
feedback intake.

## Approved V1 target, open decisions, and deferrals

The V1 decision record sets one parent task per issue and treats retries as
revisions. That behavior is not evidence of current implementation. Full
domain-plan aggregation and evaluator policy remain open.

Provider-neutral intake, PR callbacks/feedback triage, multitenancy, Model
Gateway implementation, Temporal, and merge/close actions are deferred from
the MVP. The GitHub Projects webhook is only a reconciliation trigger, not a
provider-neutral adapter or PR callback. No V1 implementation or live
acceptance is claimed.

Role boundaries are:

- Developer/Project Manager: issue and PR decisions, with no internal agent,
  gate, retry, or inference-routing authority.
- Platform Administrator: module, credential, cluster, runtime, and operational
  controls, enforced by APIs and separately audited.

## Cross-repository links

- Current workflow and boundaries: [Durable Issue Workflow](durable-issue-workflow.md)
- Current source and implementation gaps: [Durable Issue Workflow Plan](durable-issue-workflow-plan.md)
- Infrastructure context: [infra-codefactory architecture](../../../infra-codefactory/docs/design/codefactory-infrastructure-architecture.md)
- Inference context: [inference-platform design](../../../inference-platform/docs/design/inference-in-codefactory-context.md)
- Organization deployment: [infra-codefactory organization rollouts](../../../infra-codefactory/docs/organization-rollouts.md)

