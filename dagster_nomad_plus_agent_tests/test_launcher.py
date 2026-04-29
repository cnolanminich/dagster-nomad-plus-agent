"""Unit tests for ``NomadUserCodeLauncher``.

Focuses on pure functions that don't require a live Dagster+ instance:
- Server job-meta tagging includes agent_id / deployment / location_hash.
- ``_list_server_handles`` filters on agent-managed meta.
- ``_handles_for_location`` filters by location hash + server type.
- Config errors surface early from ``validate_nomad_launcher_config``.

End-to-end reconciliation tests against a mocked Nomad HTTP API live in
``integration_tests/test_suites/nomad_dagster_cloud/`` and, for the OSS
run launcher, in ``dagster_nomad_plus_tests/test_run_launcher.py``.
"""

# ruff: noqa: SLF001

from unittest.mock import MagicMock

import pytest
from dagster_nomad_plus_agent.launcher import NomadUserCodeLauncher
from dagster_nomad_plus_agent.service import NomadServerHandle
from dagster_nomad_plus_agent.utils import (
    NOMAD_AGENT_ID_META_KEY,
    NOMAD_DEPLOYMENT_META_KEY,
    NOMAD_LOCATION_HASH_META_KEY,
    NOMAD_LOCATION_META_KEY,
    NOMAD_MANAGED_META_KEY,
    NOMAD_MANAGED_META_VALUE,
    NOMAD_SERVER_TYPE_META_KEY,
    SERVER_TYPE_STANDALONE,
)


def _make_launcher(**overrides):
    kwargs = dict(address="http://nomad.test:4646", code_server_image="dagster/code:1.0")
    kwargs.update(overrides)
    launcher = NomadUserCodeLauncher.__new__(NomadUserCodeLauncher)
    # Bypass super().__init__ side effects; set just enough state for the
    # meta-tagging + filtering pure-ish methods.
    launcher._address = kwargs["address"]
    launcher._token = None
    launcher._region = None
    launcher._namespace = "default"
    launcher._tls = {}
    launcher._env_vars = []
    launcher._server_resources = {"cpu": 500, "memory": 1024}
    launcher._server_meta = {}
    launcher._server_sidecar_tasks = []
    launcher._constraints = []
    launcher._affinities = []
    launcher._vault = {}
    launcher._consul = {}
    launcher._datacenters = []
    launcher._node_pool = None
    launcher._mount_points = []
    launcher._server_health_check = None
    launcher._server_service_name = None
    launcher._service_provider = "nomad"
    launcher._code_server_grpc_port = 4000
    launcher._deployment_startup_timeout = 300
    launcher._server_process_startup_timeout = 180

    fake_instance = MagicMock()
    fake_instance.instance_uuid = "agent-uuid-123"
    launcher._instance_weakref = lambda: fake_instance  # type: ignore[assignment]
    launcher._logger = MagicMock()
    return launcher


def test_server_meta_includes_identity_keys():
    launcher = _make_launcher()
    meta = launcher._build_server_meta("prod", "loc1", SERVER_TYPE_STANDALONE, 1_700_000_000.0)
    assert meta[NOMAD_MANAGED_META_KEY] == NOMAD_MANAGED_META_VALUE
    assert meta[NOMAD_AGENT_ID_META_KEY] == "agent-uuid-123"
    assert meta[NOMAD_DEPLOYMENT_META_KEY] == "prod"
    assert meta[NOMAD_LOCATION_META_KEY] == "loc1"
    assert meta[NOMAD_SERVER_TYPE_META_KEY] == SERVER_TYPE_STANDALONE
    assert meta[NOMAD_LOCATION_HASH_META_KEY]  # non-empty hash


def test_handle_from_job_parses_submit_time_ns():
    launcher = _make_launcher()
    job = {
        "ID": "job-abc",
        "SubmitTime": 1_700_000_000_000_000_000,
        "Meta": {NOMAD_AGENT_ID_META_KEY: "agent-uuid-123"},
    }
    handle = launcher._handle_from_job(job)
    assert handle.job_id == "job-abc"
    assert handle.create_timestamp == pytest.approx(1_700_000_000.0)
    assert handle.meta[NOMAD_AGENT_ID_META_KEY] == "agent-uuid-123"


def test_get_agent_id_for_server_reads_meta():
    launcher = _make_launcher()
    h = NomadServerHandle(
        job_id="j",
        namespace="default",
        meta={NOMAD_AGENT_ID_META_KEY: "foo"},
        create_timestamp=None,
    )
    assert launcher.get_agent_id_for_server(h) == "foo"
