"""``NomadServerHandle`` — opaque handle returned for every code server the
``NomadUserCodeLauncher`` manages. Mirrors ``ecs.service.Service`` / K8s
``K8sHandle`` — stores just enough identifying info (job id, meta, create
time) for the reconciliation loop in ``DagsterCloudUserCodeLauncher``.
"""

from collections.abc import Mapping
from typing import NamedTuple


class NomadServerHandle(NamedTuple):
    """Identity of a Nomad job running a Dagster code server."""

    job_id: str
    namespace: str | None
    meta: Mapping[str, str]
    create_timestamp: float | None

    def __str__(self) -> str:
        ns = self.namespace or "default"
        return f"{ns}/{self.job_id}"
