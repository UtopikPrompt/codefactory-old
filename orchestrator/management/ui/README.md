# Code Factory Management UI

**CURRENT SOURCE (not live/deployment evidence):** this React UI presents
gateway-backed task details, interaction snapshots, revision-bound Preflight
and Quality evidence, and read-only GitHub Projects reconciliation controls.
The task database is schema v10.

## Evidence and boundaries

- Task details project the exact source and plan-set revisions and available
  gate evidence. The current workflow produces one task-plan entry; multi-domain
  aggregation is not implemented.
- Interaction details are a snapshot, not an ordered event history. Missing
  events or telemetry are not inferred.
- The task audit ledger/API exist, but a complete audit-history UI is not
  established.
- The GitHub Projects webhook only triggers authoritative GraphQL
  reconciliation. Polling remains authoritative; this is not PR
  comment/review intake.
- No provider-neutral intake, PR callback/feedback triage, multitenancy, or
  Model Gateway implementation is represented here. These are deferred from
  the MVP.
- UI/source evidence does not establish V1 completion, a live deployment, or
  runtime behavior.

See [Management agent interactions](../../../docs/operations/management-interactions.md),
[Durable Issue Workflow](../../../docs/design/durable-issue-workflow.md), and
[Code Factory Thinktank Overview](../../../docs/design/codefactory-overview.md)
for the source-backed boundaries and approved V1 decision status.
