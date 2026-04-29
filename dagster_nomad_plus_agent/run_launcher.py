"""``CloudNomadRunLauncher`` — Dagster+ wrapper around ``NomadRunLauncher``.

Thin subclass that stamps deployment/organization/run tags onto jobs so
the Dagster+ agent can filter its own workload, and propagates the
agent's cloud-instance config to run workers so they can re-instantiate
``DagsterCloudAgentInstance`` and report run events back to Dagster+.
"""

import os
from collections.abc import Mapping
from typing import Any

from dagster._core.launcher.base import LaunchRunContext
from dagster_nomad_plus.run_launcher import NomadRunLauncher

from dagster_cloud.instance import DagsterCloudAgentInstance


class CloudNomadRunLauncher(NomadRunLauncher[DagsterCloudAgentInstance]):
    """Run launcher for the Dagster+ Nomad agent."""

    def _cloud_meta(self) -> Mapping[str, str]:
        instance = self._instance
        meta: dict[str, str] = {}
        if instance.organization_name:
            meta["dagster.io/organization"] = instance.organization_name
        if instance.deployment_name:
            meta["dagster.io/deployment"] = instance.deployment_name
        return meta

    def _cloud_env_vars(self) -> list[str]:
        """Env vars run workers need to re-create the cloud instance.

        The serialized ``DAGSTER_INSTANCE_REF`` embedded in
        ``ExecuteRunArgs`` references the cloud-agent class, which on
        instantiation expects ``DAGSTER_CLOUD_AGENT_TOKEN`` and a
        usable ``DAGSTER_HOME``. We propagate the agent's own values
        through to the run worker container.
        """
        env: list[str] = []
        token = os.environ.get("DAGSTER_CLOUD_AGENT_TOKEN")
        if token:
            env.append(f"DAGSTER_CLOUD_AGENT_TOKEN={token}")
        env.append("DAGSTER_HOME=/tmp")
        return env

    def launch_run(self, context: LaunchRunContext) -> None:
        self._inject_run_env()
        self._merge_meta()
        super().launch_run(context)

    def resume_run(self, context: LaunchRunContext) -> None:
        self._inject_run_env()
        self._merge_meta()
        super().resume_run(context)

    def _inject_run_env(self) -> None:
        merged_env: list[str] = list(self.env_vars or [])
        for entry in self._cloud_env_vars():
            if entry not in merged_env:
                merged_env.append(entry)
        self.env_vars = merged_env

    def _merge_meta(self) -> None:
        cloud_meta = dict(self._cloud_meta())
        merged: dict[str, Any] = {**cloud_meta, **dict(self.run_meta)}
        self.run_meta = merged
