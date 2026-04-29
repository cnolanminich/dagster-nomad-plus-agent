# Dagster+ Nomad agent image — preview release.
#
# Bakes in:
#   - dagster-cloud (latest published)
#   - dagster-nomad-plus  @ v0.1.0  (Nomad HTTP client + run launcher)
#   - dagster-nomad-plus-agent      (the user-code launcher; this package)
#
# Mount your `dagster.yaml` at /workspace/dagster.yaml.

FROM python:3.12-slim

RUN apt-get update && apt-get install -y --no-install-recommends \
        ca-certificates curl git \
    && rm -rf /var/lib/apt/lists/*

# Install the agent. `git` is required because both packages are still
# distributed via VCS; once published to PyPI this can drop git + the
# direct-reference syntax.
COPY pyproject.toml README.md LICENSE /tmp/dagster-nomad-plus-agent/
COPY dagster_nomad_plus_agent /tmp/dagster-nomad-plus-agent/dagster_nomad_plus_agent
RUN pip install --no-cache-dir /tmp/dagster-nomad-plus-agent && \
    rm -rf /tmp/dagster-nomad-plus-agent

# Smoke-import to fail the build early if the install drifted.
RUN python -c "from dagster_nomad_plus_agent import NomadUserCodeLauncher, CloudNomadRunLauncher; \
from dagster_nomad_plus.client import NomadClient; \
print('imports OK')"

WORKDIR /workspace
ENTRYPOINT ["dagster-cloud", "agent", "run", "/workspace"]
