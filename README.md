# codefactory

Application source for the Code Factory task orchestration system. This
repository owns the gateway, management UI/API, supervisor, worker, and the
`orchestrator` Helm chart.

## Documentation status

- **CURRENT:** source-verified read-only GitHub Projects Ready reconciliation,
  gateway-owned task-state v7, RS256 capabilities, and an externally provisioned
  `secretRefs.taskCapability` key pair. The supervisor alone has the private
  key; the gateway has only the public key.
- **CURRENT source:** the task-capability implementation is releasable from
  clean commits and its OCI artifacts are selected by immutable digest. No live
  deployment or runtime compatibility is implied by source alone.
- **TARGET/UNKNOWN:** provider-neutral `github-service` adaptation and inbound
  PR-comment/review callbacks. Their routes and contracts are not implemented or
  inferred here. GitHub-specific Ready intake and direct GitHub API publication
  remain separate from that target.
- **THINKTANK MVP:** see [Code Factory thinktank overview](docs/design/codefactory-overview.md)
  for the CF-D01–CF-D04 record, gate/feedback/module/audit implementation scope,
  and proposal statuses.

- Runtime components: `orchestrator/`
- Application chart: `helm/orchestrator/`
- Inference consumer contract: `docs/design/inference-integration.md`
- Infrastructure selection and deployment operations: the
	[infra-codefactory repository](https://github.com/UtopikLab/infra-codefactory)

The repository split does not itself publish artifacts, change a cluster, or
perform a deployment cutover.

The chart has no mutable image defaults. Gateway, supervisor, worker, and
management images must be digest-only `repository@sha256:...` references.
Tracked image values must be independently verified immutable registry
digests. Helm validation rejects tags and separate image digest overlays.

## CI Pipeline

CI runs one functional suite with no service matrix or repository-wide lint.
It covers the real gateway lifecycle and security boundary, portal
HTTP/authentication, chart-rendered TLS and readiness, and one OpenAI-compatible
inference request/response. The suite also renders the chart with the pinned
image values, so publication remains gated on the release contract.

Run the retained suite directly:

```sh
python3 -m pytest \
  orchestrator/gateway/test_task_opaque_ids.py \
  orchestrator/shared/test_functional.py \
  -q --basetemp=.pytest-tmp
```

Code Factory separately validates and builds four service images. Image publication
requires `GHCR_PUBLISH_ENABLED=true`; chart publication separately requires
`HELM_CHART_PUBLISH_ENABLED=true`. Image publication remains restricted to
main-branch pushes or manual runs on main. Main-branch image builds publish the
`dev` tag; the short-SHA, full-SHA, and `latest` tags are retained. Image
coordinates, build behavior, and source revision labels are unchanged.

Both repositories use the same chart publication policy after their functional
suite succeeds: push or manual runs on main or version tags are
eligible, with publication still opt-in. Tags must be exact SemVer versions
with an optional leading `v`; prerelease identifiers follow SemVer and numeric
identifiers cannot have leading zeroes. Release versions are immutable and
existing releases are never overwritten. The infra Dev profile pins the exact
prerelease version `0.0.0-dev`, which main republishes after source verification.
This is distinct from the mutable OCI `dev` alias, which main updates to the
verified source digest. Tag releases never move `dev`.
Main also retains the immutable source chart `0.0.0-sha.<full-commit>`.
Every publication retains that commit-addressed source chart; an existing source
version is reused only if its revision annotation matches the requested commit.
Source commit and registry digest are verified before updating the `dev` alias
or reporting successful publication. Infra consumes the OCI chart repository and
exact version configured for the environment, using `helm pull --version`.
Product release-manifest JSON and intermediate chart/image manifest artifacts
are no longer generated; chart coordinates and test-result artifacts are unchanged.
Tag runs publish charts only, not images.
Inference uses its locked NVIDIA chart dependency and upstream runtime image;
it has no container-build job.

## Release Namespace

Helm's `--namespace` is authoritative for all chart resources and RBAC
ServiceAccount subjects. There is no top-level `namespace` chart value.
`namespaces.create` defaults to `true` for standalone installs; setting it to
`false` omits the Namespace resource. Infra uses `false` and requires the
selected namespace to be preprovisioned separately; routine deployment never
passes `--create-namespace` or adopts an existing namespace. A chart-created
namespace is retained on uninstall, not backed up or automatically adopted.

Inference endpoint URLs are application configuration, not release namespace
selectors. Set the supported `supervisor.config` URLs for the actual inference
namespace; moving this release does not relocate another release or rewrite
those endpoints.

## Worker Inference Pool

`supervisor.config.worker-inference-endpoints` explicitly lists the inference
URLs available to worker Jobs and the model alias each serves. Every alias must
match `coder-model`; the effective `coder-url` must be a pool member, and the
pool must contain one or two distinct URLs. `worker-parallelism` independently
bounds concurrent task attempts from one to two; a single load-balanced Service
can serve both attempts when it has multiple backend replicas. The default is
one endpoint and one task at a time. The UtopikLab dev profile uses one GPU
coder Service URL with two GPU replicas and opts into two concurrent tasks.
`judge-url` remains independent: dev reviews continue to use the CPU judge
endpoint. Endpoint selection is round-robin across configured URLs per task
dispatch; a task still creates one worker Job, one candidate, and follows the
existing judge and publication path.

Task-state storage defaults to a chart-created 1Gi PVC or uses
`gateway.persistence.existingClaim`. For explicitly approved static local storage,
set `gateway.persistence.pv.create: true` with a PV `name`, `nodeName`, and normalized
absolute `path`, matching `gateway.persistence.volumeName`, `accessMode: ReadWriteOnce`,
`storageClassName: ""`, an empty `existingClaim` and the approved `size`. The PV is
prebound to the release namespace's `orchestrator-task-state` claim with `Delete`;
neither resource has Helm's keep policy, so uninstalling the release removes both.
Whether the node directory is removed on reclaim depends on the PV volume plugin;
verify that before approving any data removal. The directory must already be verified on
the selected node and writable by UID/GID 1001. Chart rendering does not verify or
create that directory. Infra additionally requires the independent target-level
`codefactoryStorageBootstrap: create-only` authorization and rejects adoption,
replacement and storage drift. Do not substitute a dynamically provisioned class.

Focused namespace checks:

```sh
python3 -m pytest orchestrator/shared/test_functional.py -q --basetemp=.pytest-tmp
helm lint helm/orchestrator --values helm/orchestrator/example.values.yaml
```