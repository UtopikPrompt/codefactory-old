# Contributing

This repository owns Code Factory application behavior: task intake,
supervision, worker execution, task capability signing, model routing
expectations, internal metrics, and the application Helm chart.

The chart may expose environment inputs, but it does not own cluster selection,
namespace creation, node placement, storage binding, TLS/ingress termination,
Kubernetes Secret creation, RBAC outside the application workload, or release
authorization. Those responsibilities belong to
[`infra-codefactory`](https://github.com/UtopikLab/infra-codefactory).

Inference services are consumed through the versioned
[integration contract](docs/design/inference-integration.md). Contract changes
must be coordinated with
[`inference-platform`](https://github.com/UtopikLab/inference-platform) and
infra; do not implement runtime fallback endpoints or compatibility aliases.

Kubernetes credentials are externally provisioned references. Code Factory
must not create, rotate, or delete application Secrets at task runtime.
