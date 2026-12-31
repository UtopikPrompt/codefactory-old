# Code Factory Thinktank Overview

**Session:** Code Factory Thinktank, 2026-12-27  
**Source authority:** `/home/user/sources/thinktanks/CodeFactory/`
(session documents `ReadMe.md`, `Summary.md`, `Decisions.md`, and `Thoughts.md`)

This document distributes the session decisions into implementation boundaries.
It does not approve or implement any `CF-P` proposal.

## Supplied decisions — resolved but not inferred

| Decision | Status | Repository implementation boundary |
| --- | --- | --- |
| CF-D01 Intake and decomposition | **DESIGN DECISION RESOLVED / PARTIALLY IMPLEMENTED** | Read-only GitHub Projects `Ready` reconciliation admits one durable parent task per issue. Revocation creates durable cancellation requests; the supervisor waits for Job/Pod quiescence. Project selection, polling latency, issue-change assessment, and domain-plan aggregation remain open. |
| CF-D02 Preflight before execution | **DESIGN DECISION RESOLVED / PARTIALLY IMPLEMENTED** | Worker reservation now requires `ACCEPT` for the exact immutable plan digest. Preflight evaluator identity, criteria, and authorization remain unresolved; without a verdict, tasks stay queued. |
| CF-D03 Quality before publication | **DESIGN DECISION RESOLVED / PARTIALLY IMPLEMENTED** | The supervisor Judge records PASS/REVISE evidence bound to the exact validated patch; write-token issuance, PR metadata updates, and completion require matching PASS evidence. Evaluator independence/policy remain open. |
| CF-D04 Human feedback returns | **DESIGN DECISION RESOLVED / NOT IMPLEMENTED** | No external review/comment intake exists. Caller-supplied disposition storage was removed; automatic rework remains disabled until participant authority and provider routing are resolved. |

## Core module boundaries

The repository currently contains:

- **Issue Gateway boundary:** GitHub Actions OIDC manual Ready reconciliation
  reads GitHub Projects with GraphQL and records project-item/issue snapshots
  in gateway-owned SQLite v7.
- **Agents:** resident LangGraph supervisor, bounded worker Jobs, and a judge
  candidate-review path.
- **Model Gateway boundary:** current supervisor configuration routes inference
  endpoints directly. A provider-neutral Model Gateway is **CF-P16 / NOT
  IMPLEMENTED**.
- **Management:** projected task state, configuration, and task audit records.

GitHub Actions intake, direct GitHub publication, and PR callbacks are separate
paths. They must not be presented as provider-neutral `github-service`
implementation.

## MVP records implemented in this source

Gateway SQLite v7 now records:

- provider issue snapshots, retained revision digests, and latest Ready-item
  reconciliation state;
- `preflight` and `quality` verdict records bound to plan or patch digests;
- pending Ready-revocation cancellation requests and their audit outcomes;
- append-only audit links for task, gate, and revocation decisions, plus
  redacted references to archived feedback/module records.

These are source implementations, not evidence of live cluster readiness.

Ready items enter the existing queued-task/supervisor path. The supervisor
persists a plan, then leaves the task queued until Preflight accepts that exact
plan digest; no verdict is synthesized when no evaluator is configured. The
Judge records exact-patch Quality evidence before publication. Ready removal is durably observed; queued/running tasks are stopped at the
gateway boundary and active Jobs remain pending until the supervisor confirms
Job/Pod quiescence. The 60-second polling interval bounds detection only
approximately; it is not an immediate provider notification.

## Proposals

The following entries remain proposals:

- CF-P01–CF-P22, including domain planning, gate contracts, state ownership,
  human role boundaries, retry/rework policy, repository merge policy, the
  ready authority, the external Model Gateway, and Kubernetes/runtime topology.
- Temporal/Dapr/Kubernetes Jobs remains **not yet selected**.
- PR comment/webhook provider callbacks remain **CF-P04 / CF-P12 / NOT
  IMPLEMENTED**.
- Merge, close, review-thread resolution, and project status reconciliation
  remain prohibited Code Factory actions.

Role boundaries are:

- Developer/Project Manager: issue and PR decisions, with no internal agent,
  gate, retry, or inference-routing authority.
- Platform Administrator: module, credential, cluster, runtime, and operational
  controls, enforced by APIs and separately audited.

## Cross-repository links

- Infrastructure context: [infra-codefactory architecture](../../../infra-codefactory/docs/design/codefactory-infrastructure-architecture.md)
- Inference context: [inference-platform design](../../../inference-platform/docs/design/inference-in-codefactory-context.md)
- Organization deployment: [infra-codefactory organization rollouts](../../../infra-codefactory/docs/organization-rollouts.md)

