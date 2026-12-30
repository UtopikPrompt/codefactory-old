# Code Factory Thinktank Overview

**Session:** Code Factory Thinktank, 2026-12-27  
**Source authority:** `/home/user/sources/thinktanks/CodeFactory/`
(session documents `ReadMe.md`, `Summary.md`, `Decisions.md`, and `Thoughts.md`)

This document distributes the session decisions into implementation boundaries.
It does not approve or implement any `CF-P` proposal.

## Supplied decisions — resolved but not inferred

| Decision | Status | Repository implementation boundary |
| --- | --- | --- |
| CF-D01 Intake and decomposition | **DESIGN DECISION RESOLVED / NOT IMPLEMENTED** | Gateway tasks, issue snapshots, and immutable task authority exist. GitHub Projects `Ready` admission and domain-plan aggregation remain open. |
| CF-D02 Preflight before execution | **DESIGN DECISION RESOLVED / NOT IMPLEMENTED** | `preflight`/`quality` verdict records are implemented as revision-bound management-authorized records; independent evaluator policy remains open. |
| CF-D03 Quality before publication | **DESIGN DECISION RESOLVED / NOT IMPLEMENTED** | Quality verdict records bind to the exact candidate patch. Existing publication is the separate GitHub PR path. |
| CF-D04 Human feedback returns | **DESIGN DECISION RESOLVED / NOT IMPLEMENTED** | Feedback records and bounded in-scope rework markers are implemented; provider webhook callbacks and merge/close behavior remain outside scope. |

## Core module boundaries

The repository currently contains:

- **Issue Gateway boundary:** GitHub Actions OIDC issue intake and provider snapshots
  are recorded in gateway-owned SQLite v3.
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

Gateway SQLite v3 now records:

- provider issue snapshots and retained revision digests;
- `preflight` and `quality` verdict records bound to plan or patch digests;
- human feedback records and an in-scope rework marker;
- module registrations and API/configuration digests;
- append-only audit links for task, gate, feedback, and module decisions.

These are source implementations, not evidence of live cluster readiness.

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

