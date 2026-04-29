import pytest
from dagster_nomad_plus_agent.config_schema import (
    NOMAD_CONTAINER_CONTEXT_CONFIG,
    SHARED_NOMAD_CONFIG,
    validate_nomad_launcher_config,
)


def test_shared_nomad_config_has_connection_keys():
    assert "address" in SHARED_NOMAD_CONFIG
    assert "tls" in SHARED_NOMAD_CONFIG
    assert "namespace" in SHARED_NOMAD_CONFIG
    assert "region" in SHARED_NOMAD_CONFIG


def test_shared_nomad_config_has_consul_and_vault():
    assert "consul" in SHARED_NOMAD_CONFIG
    assert "vault" in SHARED_NOMAD_CONFIG


def test_container_context_is_subset_of_shared():
    # Every container_context key should also be present at the launcher level
    # (launcher config is a superset). The launcher splits per-purpose where
    # the container_context has a single key — ``resources`` → ``run_resources``,
    # ``meta`` → ``run_meta`` / ``server_meta``.
    split_keys = {"resources", "meta", "sidecar_tasks"}
    launcher_keys = set(SHARED_NOMAD_CONFIG) | {"run_resources"}
    for key in NOMAD_CONTAINER_CONTEXT_CONFIG:
        if key in split_keys:
            continue
        assert key in launcher_keys, f"{key} missing from SHARED_NOMAD_CONFIG"


def test_validate_parameterized_requires_job_id():
    with pytest.raises(ValueError, match="parameterized_run_job_id"):
        validate_nomad_launcher_config({"job_spec_mode": "parameterized"})


def test_validate_programmatic_rejects_parameterized_keys():
    with pytest.raises(ValueError, match="only valid when"):
        validate_nomad_launcher_config(
            {
                "job_spec_mode": "programmatic",
                "parameterized_run_job_id": "x",
            }
        )


def test_validate_passes_for_programmatic():
    validate_nomad_launcher_config({"job_spec_mode": "programmatic"})
