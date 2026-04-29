# dagster-nomad-plus-agent

**Preview release** — Dagster+ hybrid agent backed by HashiCorp Nomad.

This package provides a `NomadUserCodeLauncher` that registers a Dagster+
agent against a Nomad cluster: each Dagster code location becomes a Nomad
`service`-type job running the gRPC code-server, and each run becomes a
`batch`-type Nomad job. Mirrors the design of the K8s, ECS, and Docker
agents that ship with `dagster-cloud`.

This repo is for early testers. Once the API stabilizes, the agent will
land in a regular `dagster-cloud` release.

## Install

```sh
pip install "dagster-nomad-plus-agent @ git+https://github.com/cnolanminich/dagster-nomad-plus-agent@v0.1.0"
```

This pulls in `dagster-cloud`, `dagster-nomad-plus` (the OSS run launcher
+ HTTP client), and `httpx`.

## Configure

Drop a `dagster.yaml` next to where you'll run the agent:

```yaml
instance_class:
  module: dagster_cloud.instance
  class: DagsterCloudAgentInstance

dagster_cloud_api:
  agent_token:
    env: DAGSTER_CLOUD_AGENT_TOKEN
  deployments:
    - data-eng-dev

agent_queues:
  include_default_queue: false
  additional_queues:
    - testing-nomad

user_code_launcher:
  module: dagster_nomad_plus_agent
  class: NomadUserCodeLauncher
  config:
    address:
      env: NOMAD_ADDR
    namespace: default
    region: global
    service_provider: nomad
    code_server_grpc_port: 4000
    deployment_startup_timeout: 300
    server_resources:
      cpu: 500
      memory: 1024
    run_resources:
      cpu: 500
      memory: 1024
```

See `examples/dagster.yaml` for a fuller example with TLS, Vault, and Consul.

## Run

```sh
export DAGSTER_CLOUD_AGENT_TOKEN=...
export NOMAD_ADDR=http://localhost:4646
dagster-cloud agent run /path/to/dir/containing/dagster_yaml
```

Or via Docker (see `Dockerfile`):

```sh
docker build -t dagster-nomad-plus-agent .
docker run --rm \
  -e DAGSTER_CLOUD_AGENT_TOKEN \
  -e NOMAD_ADDR=http://host.docker.internal:4646 \
  -v $PWD/dagster.yaml:/workspace/dagster.yaml:ro \
  --add-host=host.docker.internal:host-gateway \
  dagster-nomad-plus-agent
```

## Two execution modes

- **Programmatic** (default): the agent builds a full Nomad Job JSON per
  code-server / per run and POSTs to `/v1/jobs`. Resources, env, Vault,
  Consul service registration, and constraints all flow through from
  `dagster.yaml`.
- **Parameterized**: you pre-register a parameterized HCL job in Nomad.
  The agent dispatches against it via `/v1/job/{id}/dispatch` with the
  Dagster run command as the payload. Useful when HCL is the source of
  truth for job specs in your org.

Set `job_spec_mode: parameterized` and `parameterized_run_job_id: ...`
in the launcher config to switch.

## Known limitations (preview)

- Per-location `container_context.nomad: {...}` blocks in
  `workspace.yaml` aren't yet recognized by the published `dagster-cloud`
  schema validator. Until that fix lands in a `dagster-cloud` release,
  set defaults at the agent level (`run_resources`, `run_meta`, etc.)
  rather than per-location. Most testers won't need this.
- TLS server-name (SNI) override is accepted in config but not yet wired
  through to httpx — set `verify` via `ca_cert` and rely on the URL
  hostname for SNI.

## Reporting issues

This is a preview, so bugs are expected — file them at
https://github.com/cnolanminich/dagster-nomad-plus-agent/issues with
your `dagster.yaml`, the relevant agent log lines, and (if a job spec
went wrong) the raw Nomad job JSON.
