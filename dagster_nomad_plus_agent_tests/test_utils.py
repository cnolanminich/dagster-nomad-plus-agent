from dagster_nomad_plus_agent.utils import (
    NOMAD_MANAGED_META_KEY,
    NOMAD_MANAGED_META_VALUE,
    unique_consul_service_name,
    unique_nomad_job_id,
)


def test_unique_nomad_job_id_uses_inputs():
    name = unique_nomad_job_id("prod", "location-one")
    assert "prod" in name
    assert "location-one" in name


def test_unique_nomad_job_id_differs_by_deployment():
    a = unique_nomad_job_id("prod", "loc")
    b = unique_nomad_job_id("staging", "loc")
    assert a != b
    assert "prod" in a and "staging" in b


def test_unique_nomad_job_id_obeys_char_rules():
    raw = unique_nomad_job_id("Deployment WITH spaces", "loc/with/slash")
    assert all(c.isalnum() or c in "-_" for c in raw)
    assert len(raw) <= 100


def test_unique_consul_service_name_obeys_dns():
    name = unique_consul_service_name("prod", "My Location!")
    assert all(c.isalnum() or c == "-" for c in name)
    assert len(name) <= 60


def test_managed_meta_key_value_constants():
    assert NOMAD_MANAGED_META_KEY == "dagster.io/managed"
    assert NOMAD_MANAGED_META_VALUE == "true"
