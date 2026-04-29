"""``NomadUserCodeLauncher`` — Dagster+ agent that reconciles code locations
to Nomad jobs and launches runs via ``CloudNomadRunLauncher``.

Design follows ``EcsUserCodeLauncher`` / ``K8sUserCodeLauncher``:
- Each Dagster code location becomes one Nomad ``service``-type job
  running the Dagster gRPC code-server, discoverable either via Nomad
  native service discovery (Nomad 1.3+) or Consul.
- Each Dagster run becomes one Nomad ``batch``-type job created by the
  run launcher (see ``dagster_cloud/workspace/nomad/run_launcher.py``).
- Server handles are identified by Nomad job meta
  (``dagster.io/agent-id``, ``dagster.io/deployment``,
  ``dagster.io/location-hash``) so reconciliation / cleanup can list
  only this agent's workload via ``GET /v1/jobs?meta=true``.
"""

import asyncio
import logging
import time
from collections.abc import Collection, Mapping, Sequence
from typing import Any

from dagster import (
    Field,
    _check as check,
)
from dagster._serdes import ConfigurableClass
from dagster._serdes.config_class import ConfigurableClassData
from dagster._utils.merger import merge_dicts
from dagster_nomad_plus.client import NomadAPIError, NomadClient, NomadJobNotFoundError
from dagster_nomad_plus.job_spec import build_server_job_spec
from typing_extensions import Self

from dagster_cloud.api.dagster_cloud_api import UserCodeDeploymentType
from dagster_cloud.execution.monitoring import CloudContainerResourceLimits
from dagster_nomad_plus_agent.config_schema import (
    SHARED_NOMAD_CONFIG,
    validate_nomad_launcher_config,
)
from dagster_nomad_plus_agent.run_launcher import CloudNomadRunLauncher
from dagster_nomad_plus_agent.service import NomadServerHandle
from dagster_nomad_plus_agent.utils import (
    NOMAD_AGENT_ID_META_KEY,
    NOMAD_DEPLOYMENT_META_KEY,
    NOMAD_LOCATION_HASH_META_KEY,
    NOMAD_LOCATION_META_KEY,
    NOMAD_MANAGED_META_KEY,
    NOMAD_MANAGED_META_VALUE,
    NOMAD_SERVER_TYPE_META_KEY,
    SERVER_TYPE_MULTIPEX,
    SERVER_TYPE_STANDALONE,
    unique_consul_service_name,
    unique_nomad_job_id,
)
from dagster_cloud.workspace.user_code_launcher import (
    DEFAULT_SERVER_PROCESS_STARTUP_TIMEOUT,
    SHARED_USER_CODE_LAUNCHER_CONFIG,
    DagsterCloudGrpcServer,
    DagsterCloudUserCodeLauncher,
    ServerEndpoint,
    UserCodeLauncherEntry,
)
from dagster_cloud.workspace.user_code_launcher.utils import (
    deterministic_label_for_location,
    get_grpc_server_env,
)


class NomadUserCodeLauncher(DagsterCloudUserCodeLauncher[NomadServerHandle], ConfigurableClass):
    """Dagster+ agent user-code launcher backed by HashiCorp Nomad."""

    def __init__(
        self,
        address: str,
        inst_data: ConfigurableClassData | None = None,
        *,
        token: str | None = None,
        region: str | None = None,
        namespace: str | None = None,
        tls: Mapping[str, Any] | None = None,
        job_spec_mode: str = "programmatic",
        parameterized_run_job_id: str | None = None,
        parameterized_server_job_id: str | None = None,
        env_vars: Sequence[str] | None = None,
        run_resources: Mapping[str, Any] | None = None,
        server_resources: Mapping[str, Any] | None = None,
        run_meta: Mapping[str, str] | None = None,
        server_meta: Mapping[str, str] | None = None,
        run_sidecar_tasks: Sequence[Mapping[str, Any]] | None = None,
        server_sidecar_tasks: Sequence[Mapping[str, Any]] | None = None,
        constraints: Sequence[Mapping[str, Any]] | None = None,
        affinities: Sequence[Mapping[str, Any]] | None = None,
        vault: Mapping[str, Any] | None = None,
        consul: Mapping[str, Any] | None = None,
        datacenters: Sequence[str] | None = None,
        node_pool: str | None = None,
        mount_points: Sequence[Mapping[str, Any]] | None = None,
        server_health_check: Mapping[str, Any] | None = None,
        server_service_name: str | None = None,
        service_provider: str = "nomad",
        code_server_image: str | None = None,
        code_server_grpc_port: int = 4000,
        deployment_startup_timeout: int = 300,
        server_process_startup_timeout: int = DEFAULT_SERVER_PROCESS_STARTUP_TIMEOUT,
        docker_network: str | None = None,
        service_host_rewrite: Mapping[str, str] | None = None,
        **kwargs: Any,
    ):
        validate_nomad_launcher_config(
            {
                "job_spec_mode": job_spec_mode,
                **(
                    {"parameterized_run_job_id": parameterized_run_job_id}
                    if parameterized_run_job_id
                    else {}
                ),
                **(
                    {"parameterized_server_job_id": parameterized_server_job_id}
                    if parameterized_server_job_id
                    else {}
                ),
            }
        )

        self._inst_data = inst_data
        self._logger = logging.getLogger("NomadUserCodeLauncher")

        self._address = check.str_param(address, "address")
        self._token = token
        self._region = region
        self._namespace = namespace
        self._tls = dict(tls or {})

        self._job_spec_mode = job_spec_mode
        self._parameterized_run_job_id = parameterized_run_job_id
        self._parameterized_server_job_id = parameterized_server_job_id

        self._env_vars = list(env_vars or [])
        self._run_resources = dict(run_resources or {})
        self._server_resources = dict(server_resources or {})
        self._run_meta = dict(run_meta or {})
        self._server_meta = dict(server_meta or {})
        self._run_sidecar_tasks = list(run_sidecar_tasks or [])
        self._server_sidecar_tasks = list(server_sidecar_tasks or [])
        self._constraints = list(constraints or [])
        self._affinities = list(affinities or [])
        self._vault = dict(vault or {})
        self._consul = dict(consul or {})
        self._datacenters = list(datacenters or [])
        self._node_pool = node_pool
        self._mount_points = list(mount_points or [])
        self._server_health_check = dict(server_health_check) if server_health_check else None
        self._server_service_name = server_service_name
        self._service_provider = service_provider

        self._code_server_image = code_server_image
        self._code_server_grpc_port = int(code_server_grpc_port)
        self._deployment_startup_timeout = int(deployment_startup_timeout)
        self._server_process_startup_timeout = int(server_process_startup_timeout)
        self._docker_network = docker_network
        self._service_host_rewrite = dict(service_host_rewrite or {})

        super().__init__(**kwargs)

        self._run_launcher = CloudNomadRunLauncher(
            address=self._address,
            token=self._token,
            region=self._region,
            namespace=self._namespace,
            tls=self._tls,
            job_spec_mode=self._job_spec_mode,
            parameterized_job_id=self._parameterized_run_job_id,
            image=self._code_server_image,  # default run image too
            env_vars=self._env_vars,
            run_resources=self._run_resources,
            server_resources=self._server_resources,
            run_meta=self._run_meta,
            server_meta=self._server_meta,
            run_sidecar_tasks=self._run_sidecar_tasks,
            server_sidecar_tasks=self._server_sidecar_tasks,
            constraints=self._constraints,
            affinities=self._affinities,
            vault=self._vault,
            consul=self._consul,
            datacenters=self._datacenters,
            node_pool=self._node_pool,
            mount_points=self._mount_points,
            server_health_check=self._server_health_check,
            server_service_name=self._server_service_name,
            service_provider=self._service_provider,
            docker_network=self._docker_network,
        )

    # -- ConfigurableClass ----------------------------------------------

    @property
    def inst_data(self) -> ConfigurableClassData | None:
        return self._inst_data

    @classmethod
    def config_type(cls) -> dict[str, Field]:
        return merge_dicts(SHARED_NOMAD_CONFIG, SHARED_USER_CODE_LAUNCHER_CONFIG)

    @classmethod
    def from_config_value(
        cls, inst_data: ConfigurableClassData, config_value: Mapping[str, Any]
    ) -> Self:
        return cls(inst_data=inst_data, **config_value)

    # -- Base class plumbing --------------------------------------------

    def register_instance(self, instance: Any) -> None:
        super().register_instance(instance)
        self._run_launcher.register_instance(instance)

    @property
    def requires_images(self) -> bool:
        return True

    @property
    def user_code_deployment_type(self) -> UserCodeDeploymentType:
        # Closest existing enum value — Nomad's docker driver spawns
        # standard Docker containers, so the same code paths the
        # control plane uses for the Docker agent apply.
        return UserCodeDeploymentType.DOCKER

    def run_launcher(self) -> CloudNomadRunLauncher:
        return self._run_launcher

    def get_code_server_resource_limits(self) -> CloudContainerResourceLimits:
        return {
            "nomad_resource_limits": {
                "cpu": self._server_resources.get("cpu"),
                "memory": self._server_resources.get("memory"),
                "memory_max": self._server_resources.get("memory_max"),
            }
        }

    # -- Lifecycle ------------------------------------------------------

    def _client(self) -> NomadClient:
        tls = self._tls
        return NomadClient(
            address=self._address,
            token=self._token,
            region=self._region,
            namespace=self._namespace,
            ca_cert=tls.get("ca_cert"),
            client_cert=tls.get("client_cert"),
            client_key=tls.get("client_key"),
            server_name=tls.get("server_name"),
            insecure_skip_verify=bool(tls.get("insecure_skip_verify", False)),
        )

    def _resolve_server_image(self, entry: UserCodeLauncherEntry) -> str:
        image = entry.code_location_deploy_data.image or self._code_server_image
        if not image:
            raise RuntimeError(
                "No Docker image resolved for code server: neither the workspace entry's image "
                "nor the launcher's code_server_image is set."
            )
        return image

    def _build_server_meta(
        self,
        deployment_name: str,
        location_name: str,
        server_type: str,
        timestamp: float,
    ) -> dict[str, str]:
        return {
            NOMAD_MANAGED_META_KEY: NOMAD_MANAGED_META_VALUE,
            NOMAD_AGENT_ID_META_KEY: self._instance.instance_uuid,
            NOMAD_DEPLOYMENT_META_KEY: deployment_name,
            NOMAD_LOCATION_META_KEY: location_name,
            NOMAD_LOCATION_HASH_META_KEY: deterministic_label_for_location(
                deployment_name, location_name
            ),
            NOMAD_SERVER_TYPE_META_KEY: server_type,
            "dagster.io/server-timestamp": str(int(timestamp)),
        }

    def _start_new_server_spinup(
        self,
        deployment_name: str,
        location_name: str,
        desired_entry: UserCodeLauncherEntry,
    ) -> DagsterCloudGrpcServer:
        metadata = desired_entry.code_location_deploy_data
        server_type = (
            SERVER_TYPE_MULTIPEX if metadata.pex_metadata is not None else SERVER_TYPE_STANDALONE
        )

        command = metadata.get_grpc_server_command(metrics_enabled=self.code_server_metrics_enabled)
        image = self._resolve_server_image(desired_entry)
        job_id = unique_nomad_job_id(deployment_name, location_name)
        service_name = self._server_service_name or unique_consul_service_name(
            deployment_name, location_name
        )

        identity_meta = self._build_server_meta(
            deployment_name, location_name, server_type, desired_entry.update_timestamp
        )
        # User-supplied server_meta from config layers on top of agent-managed identity meta.
        meta = {**identity_meta, **self._server_meta}

        # `dagster api grpc` reads where to load code from + which port to
        # bind from DAGSTER_CLI_API_GRPC_* env vars. Without these the
        # CLI exits with code 2 immediately. Mirror what K8s / ECS do.
        # NOTE: we deliberately pass `instance_ref=None` so the code server
        # falls back to a vanilla DagsterInstance. Passing the agent's
        # `DagsterCloudAgentInstance` ref pulls the `dagster_cloud_api`
        # block (with `{env: DAGSTER_CLOUD_AGENT_TOKEN}`) into the user
        # container, which then fails to resolve — and shouldn't have
        # the agent's token anyway. K8s/ECS handle this differently
        # (injecting the token via secrets); for the Nomad smoke test
        # we simply scope the cloud instance to the agent.
        grpc_env = get_grpc_server_env(
            code_location_deploy_data=metadata,
            port=self._code_server_grpc_port,
            location_name=location_name,
            instance_ref=None,
        )
        # Cloud context env from the workspace entry layered on top.
        grpc_env.update(metadata.cloud_context_env or {})
        # The code server falls back to `DagsterInstance.get()` (no
        # instance_ref). That call needs DAGSTER_HOME pointing at an
        # existing directory; /tmp is always present in the slim
        # python image and a stateless gRPC server doesn't persist
        # anything across the container's lifetime that we care about.
        grpc_env.setdefault("DAGSTER_HOME", "/tmp")
        merged_env_vars = [
            *(self._env_vars or []),
            *(f"{k}={v}" for k, v in grpc_env.items()),
        ]

        extra_task_config: dict[str, Any] = {}
        if self._docker_network:
            extra_task_config["network_mode"] = self._docker_network

        spec = build_server_job_spec(
            job_id=job_id,
            image=image,
            command=command,
            grpc_port=self._code_server_grpc_port,
            env_vars=merged_env_vars,
            namespace=self._namespace,
            region=self._region,
            datacenters=self._datacenters,
            node_pool=self._node_pool,
            resources=self._server_resources,
            constraints=self._constraints,
            affinities=self._affinities,
            vault=self._vault or None,
            consul=self._consul or None,
            service_provider=self._service_provider,
            service_name=service_name,
            meta=meta,
            sidecar_tasks=self._server_sidecar_tasks,
            health_check=self._server_health_check,
            mount_points=self._mount_points,
            extra_task_config=extra_task_config or None,
        )

        with self._client() as client:
            client.register_job(spec)
            host, port = self._wait_for_service_address(client, service_name, job_id)

        endpoint = ServerEndpoint(host=host, port=port, socket=None)
        handle = NomadServerHandle(
            job_id=job_id,
            namespace=self._namespace,
            meta=meta,
            create_timestamp=time.time(),
        )
        return DagsterCloudGrpcServer(handle, endpoint, metadata)

    def _wait_for_service_address(
        self, client: NomadClient, service_name: str, job_id: str
    ) -> tuple[str, int]:
        """Block until a code-server's service registers and return its (host, port).

        For ``service_provider='nomad'`` we poll ``/v1/service/{name}``. For
        Consul we trust DNS and return ``<name>.service.consul:<grpc_port>``
        without polling — the operator is responsible for Consul DNS
        forwarding from wherever the agent runs.
        """
        if self._service_provider == "consul":
            return (f"{service_name}.service.consul", self._code_server_grpc_port)

        deadline = time.time() + self._deployment_startup_timeout
        last_err: str | None = None
        while time.time() < deadline:
            try:
                services = client.get_service(service_name)
            except NomadJobNotFoundError:
                services = []
            except NomadAPIError as err:
                last_err = str(err)
                services = []
            if services:
                first = services[0]
                addr = first.get("Address") or first.get("address")
                port = first.get("Port") or first.get("port")
                if addr and port:
                    # Apply optional address rewrite. Used in dev where Nomad
                    # binds to 127.0.0.1 on the Mac host but the agent runs in
                    # a Docker container that needs host.docker.internal to
                    # reach the host. Production can leave this empty.
                    rewritten = self._service_host_rewrite.get(str(addr), str(addr))
                    return (rewritten, int(port))
            time.sleep(1.0)
        raise RuntimeError(
            f"Timed out waiting for Nomad service {service_name!r} (job {job_id}) "
            f"to register. Last error: {last_err}"
        )

    async def _wait_for_new_server_ready(
        self,
        deployment_name: str,
        location_name: str,
        user_code_launcher_entry: UserCodeLauncherEntry,
        server_handle: NomadServerHandle,
        server_endpoint: ServerEndpoint,
    ) -> None:
        deadline = time.time() + self._deployment_startup_timeout
        last_error: str | None = None
        while time.time() < deadline:
            try:
                with self._client() as client:
                    allocs = list(client.get_allocations(server_handle.job_id))
            except NomadJobNotFoundError:
                last_error = (
                    f"Nomad job {server_handle.job_id} disappeared before reaching ready state"
                )
                break
            except NomadAPIError as err:
                last_error = f"Nomad API error during readiness poll: {err}"
                await asyncio.sleep(2.0)
                continue

            for alloc in allocs:
                if alloc.get("ClientStatus") == "running":
                    break
            else:
                await asyncio.sleep(2.0)
                continue
            break
        else:
            raise RuntimeError(
                f"Timed out waiting for Nomad code server {server_handle.job_id} to become ready. "
                f"Last error: {last_error}"
            )

        await self._wait_for_dagster_server_process(
            client=server_endpoint.create_client(),
            timeout=self._server_process_startup_timeout,
            get_timeout_debug_info=lambda: f"Nomad job id: {server_handle.job_id}",
        )

    def _remove_server_handle(self, server_handle: NomadServerHandle) -> None:
        try:
            with self._client() as client:
                client.stop_job(server_handle.job_id, purge=True)
            self._logger.info("Removed Nomad code server job %s", server_handle.job_id)
        except NomadJobNotFoundError:
            self._logger.info("Nomad job %s already removed; ignoring.", server_handle.job_id)
        except NomadAPIError as err:
            self._logger.error("Failed to remove Nomad job %s: %s", server_handle.job_id, err)
            raise

    def _list_agent_managed_jobs(self) -> list[Mapping[str, Any]]:
        with self._client() as client:
            jobs = list(client.list_jobs(meta=True))
        managed: list[Mapping[str, Any]] = []
        agent_id = self._instance.instance_uuid
        for job in jobs:
            meta = job.get("Meta") or {}
            if meta.get(NOMAD_MANAGED_META_KEY) != NOMAD_MANAGED_META_VALUE:
                continue
            if meta.get(NOMAD_AGENT_ID_META_KEY) != agent_id:
                continue
            managed.append(job)
        return managed

    def _handle_from_job(self, job: Mapping[str, Any]) -> NomadServerHandle:
        meta = dict(job.get("Meta") or {})
        create_time = job.get("SubmitTime")
        if isinstance(create_time, (int, float)):
            # Nomad returns SubmitTime in nanoseconds.
            create_ts: float | None = float(create_time) / 1e9
        else:
            create_ts = None
        return NomadServerHandle(
            job_id=str(job["ID"]),
            namespace=self._namespace,
            meta=meta,
            create_timestamp=create_ts,
        )

    def _list_server_handles(self) -> list[NomadServerHandle]:
        return [self._handle_from_job(job) for job in self._list_agent_managed_jobs()]

    def get_agent_id_for_server(self, handle: NomadServerHandle) -> str | None:
        return handle.meta.get(NOMAD_AGENT_ID_META_KEY)

    def get_server_create_timestamp(self, handle: NomadServerHandle) -> float | None:
        return handle.create_timestamp

    def _get_standalone_dagster_server_handles_for_location(
        self, deployment_name: str, location_name: str
    ) -> Collection[NomadServerHandle]:
        return self._handles_for_location(deployment_name, location_name, SERVER_TYPE_STANDALONE)

    def _get_multipex_server_handles_for_location(
        self, deployment_name: str, location_name: str
    ) -> Collection[NomadServerHandle]:
        return self._handles_for_location(deployment_name, location_name, SERVER_TYPE_MULTIPEX)

    def _handles_for_location(
        self, deployment_name: str, location_name: str, server_type: str
    ) -> list[NomadServerHandle]:
        location_hash = deterministic_label_for_location(deployment_name, location_name)
        handles: list[NomadServerHandle] = []
        for job in self._list_agent_managed_jobs():
            meta = job.get("Meta") or {}
            if meta.get(NOMAD_LOCATION_HASH_META_KEY) != location_hash:
                continue
            if meta.get(NOMAD_SERVER_TYPE_META_KEY) != server_type:
                continue
            handles.append(self._handle_from_job(job))
        return handles

    # -- Context manager -------------------------------------------------

    def __exit__(self, exc_type, exc_value, tb):
        super().__exit__(exc_type, exc_value, tb)
        try:
            self._run_launcher.dispose()
        except Exception:
            self._logger.exception("Error disposing CloudNomadRunLauncher")
