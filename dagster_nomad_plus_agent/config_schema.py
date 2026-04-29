"""Config schema for the Dagster+ Nomad agent.

Exports two dicts paralleling the ECS / K8s schemas:

- ``SHARED_NOMAD_CONFIG`` — fields the ``NomadUserCodeLauncher`` consumes
  plus the nested container-context-equivalent fields (env vars, consul,
  vault, constraints, etc.). Shared with ``NomadContainerContext`` so
  runtime overrides on the workspace.yaml side stay in sync.

- ``NOMAD_CONTAINER_CONTEXT_CONFIG`` — the subset of ``SHARED_NOMAD_CONFIG``
  that is also valid under ``container_context.nomad.*`` for per-location
  or per-tag overrides.

Matches ECS ``workspace/config_schema/ecs.py`` in shape so the config
reference docs can be rendered with the same generator.
"""

from dagster import (
    Array,
    BoolSource,
    Enum,
    EnumValue,
    Field,
    IntSource,
    Noneable,
    Permissive,
    Shape,
    StringSource,
)

_RESOURCES = Permissive(
    {
        "cpu": Field(IntSource, is_required=False, description="CPU in MHz."),
        "memory": Field(IntSource, is_required=False, description="Memory in MiB."),
        "memory_max": Field(IntSource, is_required=False),
        "cores": Field(IntSource, is_required=False),
        "disk": Field(IntSource, is_required=False),
    }
)

_TLS = Shape(
    {
        "ca_cert": Field(StringSource, is_required=False),
        "client_cert": Field(StringSource, is_required=False),
        "client_key": Field(StringSource, is_required=False),
        "server_name": Field(StringSource, is_required=False),
        "insecure_skip_verify": Field(BoolSource, is_required=False, default_value=False),
    }
)

_CONSTRAINT = Shape(
    {
        "attribute": Field(StringSource, is_required=True),
        "operator": Field(StringSource, is_required=False, default_value="="),
        "value": Field(StringSource, is_required=False),
    }
)

_AFFINITY = Shape(
    {
        "attribute": Field(StringSource, is_required=True),
        "operator": Field(StringSource, is_required=False, default_value="="),
        "value": Field(StringSource, is_required=False),
        "weight": Field(IntSource, is_required=False, default_value=50),
    }
)

_VAULT = Shape(
    {
        "policies": Field(Array(StringSource), is_required=False),
        "namespace": Field(StringSource, is_required=False),
        "role": Field(StringSource, is_required=False),
        "change_mode": Field(StringSource, is_required=False),
    }
)

_CONSUL = Shape(
    {
        "service_name": Field(StringSource, is_required=False),
        "tags": Field(Array(StringSource), is_required=False),
        "partition": Field(StringSource, is_required=False),
        "checks": Field(Array(Permissive()), is_required=False),
    }
)

_JOB_SPEC_MODE = Enum(
    "NomadJobSpecMode",
    [EnumValue("programmatic"), EnumValue("parameterized")],
)

NOMAD_CONNECTION_CONFIG = {
    "address": Field(
        StringSource,
        is_required=True,
        description="Nomad HTTP API address (e.g. https://nomad.example.com:4646).",
    ),
    "token": Field(StringSource, is_required=False, description="Nomad ACL token."),
    "region": Field(StringSource, is_required=False),
    "namespace": Field(StringSource, is_required=False),
    "tls": Field(_TLS, is_required=False),
}

NOMAD_JOB_MODE_CONFIG = {
    "job_spec_mode": Field(
        _JOB_SPEC_MODE,
        is_required=False,
        default_value="programmatic",
        description=(
            "How Dagster+ constructs Nomad jobs. ``programmatic`` (default) POSTs a "
            "full Job JSON per run/code-server. ``parameterized`` requires the "
            "operator to pre-register a parameterized HCL job and dispatches against it."
        ),
    ),
    "parameterized_run_job_id": Field(
        StringSource,
        is_required=False,
        description="Pre-registered parameterized Nomad job for runs (parameterized mode).",
    ),
    "parameterized_server_job_id": Field(
        StringSource,
        is_required=False,
        description="Pre-registered parameterized Nomad job for code servers (parameterized mode).",
    ),
}

NOMAD_CONTAINER_CONTEXT_CONFIG = {
    "env_vars": Field(
        Array(StringSource),
        is_required=False,
        description=(
            "Environment variables injected into the launched Nomad task. "
            "``KEY=value`` sets a literal, ``KEY`` passes through from the agent's env."
        ),
    ),
    "meta": Field(Permissive(), is_required=False, description="Additional Nomad job meta."),
    "resources": Field(_RESOURCES, is_required=False),
    "constraints": Field(Array(_CONSTRAINT), is_required=False),
    "affinities": Field(Array(_AFFINITY), is_required=False),
    "vault": Field(_VAULT, is_required=False),
    "consul": Field(_CONSUL, is_required=False),
    "mount_points": Field(Array(Permissive()), is_required=False),
    "sidecar_tasks": Field(Array(Permissive()), is_required=False),
}

SHARED_NOMAD_CONFIG = {
    **NOMAD_CONNECTION_CONFIG,
    **NOMAD_JOB_MODE_CONFIG,
    "env_vars": NOMAD_CONTAINER_CONTEXT_CONFIG["env_vars"],
    "run_resources": Field(_RESOURCES, is_required=False),
    "server_resources": Field(_RESOURCES, is_required=False),
    "run_meta": Field(Permissive(), is_required=False),
    "server_meta": Field(Permissive(), is_required=False),
    "run_sidecar_tasks": Field(Array(Permissive()), is_required=False),
    "server_sidecar_tasks": Field(Array(Permissive()), is_required=False),
    "constraints": Field(Array(_CONSTRAINT), is_required=False),
    "affinities": Field(Array(_AFFINITY), is_required=False),
    "vault": Field(_VAULT, is_required=False),
    "consul": Field(_CONSUL, is_required=False),
    "datacenters": Field(Array(StringSource), is_required=False),
    "node_pool": Field(StringSource, is_required=False),
    "mount_points": Field(Array(Permissive()), is_required=False),
    "server_health_check": Field(Noneable(Permissive()), is_required=False),
    "server_service_name": Field(StringSource, is_required=False),
    "service_provider": Field(
        Enum("NomadServiceProvider", [EnumValue("nomad"), EnumValue("consul")]),
        is_required=False,
        default_value="nomad",
        description="Service discovery provider for code-server gRPC endpoints.",
    ),
    "code_server_image": Field(
        StringSource,
        is_required=False,
        description="Docker image used for code servers if the workspace entry does not specify one.",
    ),
    "code_server_grpc_port": Field(
        IntSource,
        is_required=False,
        default_value=4000,
        description="gRPC port exposed by code-server containers.",
    ),
    "deployment_startup_timeout": Field(
        IntSource,
        is_required=False,
        default_value=300,
        description="Seconds to wait for a new code-server Nomad job to become healthy.",
    ),
    "docker_network": Field(
        StringSource,
        is_required=False,
        description=(
            "Docker network name to attach launched containers to. Use this in dev "
            "setups where the agent and Nomad share a Docker bridge network so the "
            "agent can reach code-server containers via the alloc IP."
        ),
    ),
    "service_host_rewrite": Field(
        Permissive(),
        is_required=False,
        description=(
            "Map of Nomad-SD-returned address -> address the agent should "
            "actually dial. Used in dev when Nomad binds to 127.0.0.1 on the "
            "Mac host but the agent runs in a Docker container that needs "
            "`host.docker.internal` to reach the host. Production: leave empty."
        ),
    ),
}


def validate_nomad_launcher_config(config_value: dict) -> None:
    """Post-parse validation. Raises ``ValueError`` for mode/field mismatches."""
    mode = config_value.get("job_spec_mode", "programmatic")
    if mode == "parameterized":
        if not config_value.get("parameterized_run_job_id"):
            raise ValueError(
                "parameterized_run_job_id is required when job_spec_mode='parameterized'"
            )
    else:
        programmatic_only = {"parameterized_run_job_id", "parameterized_server_job_id"}
        set_keys = programmatic_only & set(config_value)
        if set_keys:
            raise ValueError(
                "The following fields are only valid when job_spec_mode='parameterized': "
                + ", ".join(sorted(set_keys))
            )
