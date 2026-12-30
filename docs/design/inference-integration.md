# Inference Integration

Code Factory consumes the inference-platform
[contract version 1.0.0](https://github.com/UtopikLab/inference-platform/blob/main/docs/design/inference-integration-contract.md).

## Required routes

- `supervisor.config.coder-url`: the OpenAI-compatible
  `inference-p40` Service URL ending in `:8000/v1`
- `supervisor.config.worker-inference-endpoints`: one or more coder URLs;
  models must match `coder-model`
- `supervisor.config.judge-url`: the OpenAI-compatible
  `inference-cpu` Service URL ending in `:8000/v1`
- router health: `/health` (process health, not model-loaded readiness)

The chart schema rejects unsupported endpoint shapes. Infra selects the
namespace and validates the rendered UtopikLab profile against the contract
before release. Changing profile names, port, path, or role semantics requires a
major inference contract version and coordinated chart pins.

No fallback endpoint, mutable model gateway alias, or legacy profile name is
part of this integration.
