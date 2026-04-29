"""Name / label helpers for the Cloud Nomad agent.

Nomad job IDs allow alphanumerics, ``-``, ``_``, and ``.`` (max 128 chars),
which is wider than K8s DNS labels. We still sanitize aggressively so the
same helpers can derive Consul service names (DNS rules) from the same
inputs.
"""

import re

from dagster_cloud.workspace.user_code_launcher.utils import (
    get_human_readable_label,
    unique_resource_name,
)

_NOMAD_ID_LENGTH_LIMIT = 100
_CONSUL_NAME_LENGTH_LIMIT = 60


def _sanitize_nomad(name: str) -> str:
    return re.sub(r"[^a-z0-9\-_]", "", name.lower()).strip("-_") or "dagster"


def _sanitize_consul(name: str) -> str:
    return re.sub(r"[^a-z0-9-]", "", name.lower()).strip("-") or "dagster"


def unique_nomad_job_id(deployment_name: str, location_name: str) -> str:
    """Deterministic Nomad job ID keyed on (deployment, location)."""
    return unique_resource_name(
        deployment_name,
        location_name,
        length_limit=_NOMAD_ID_LENGTH_LIMIT,
        sanitize_fn=_sanitize_nomad,
    )


def unique_consul_service_name(deployment_name: str, location_name: str) -> str:
    return unique_resource_name(
        deployment_name,
        location_name,
        length_limit=_CONSUL_NAME_LENGTH_LIMIT,
        sanitize_fn=_sanitize_consul,
    )


def get_nomad_human_readable_label(name: str) -> str:
    return get_human_readable_label(
        name,
        length_limit=_NOMAD_ID_LENGTH_LIMIT,
        sanitize_fn=_sanitize_nomad,
    )


# Meta keys that identify an agent-managed code server.
NOMAD_AGENT_ID_META_KEY = "dagster.io/agent-id"
NOMAD_DEPLOYMENT_META_KEY = "dagster.io/deployment"
NOMAD_LOCATION_META_KEY = "dagster.io/location"
NOMAD_LOCATION_HASH_META_KEY = "dagster.io/location-hash"
NOMAD_SERVER_TYPE_META_KEY = "dagster.io/server-type"
NOMAD_MANAGED_META_KEY = "dagster.io/managed"
NOMAD_MANAGED_META_VALUE = "true"

SERVER_TYPE_STANDALONE = "standalone"
SERVER_TYPE_MULTIPEX = "multipex"
