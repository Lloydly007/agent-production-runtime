# NOTICE and provenance

APR is an independent, clean-room-style Python implementation. It was designed after read-only
study of NETEM Vocabulary Benchmark production code and the D:/NETEM_DSH_Stability workspace,
plus public documentation of mature orchestration systems. No NETEM database, credential,
prompt, generated item, session transcript or private configuration was copied into APR.

## Origin of ideas

- NETEM packages/production scheduler, v3-orchestrator, revision workflow and blind audit
  binding: conceptual source for canonical hashing, immutable artifact claims, review/content
  hash binding and deterministic state advancement. NETEM source code is MIT; APR did not copy
  its implementation.
- DSH stability Supervisor: conceptual source for externally supervised bounded host epochs,
  single-controller locking, drain at boundaries, consecutive-failure circuit breaking and
  keeping backend-specific cache maintenance outside generic core. See research/dsh-stability.md.
- Read-only database audit: research/production-db-evidence.md records evidence of the real
  NETEM v3/v4 control-plane behavior, including historical schema/state residuals that APR's
  design explicitly addresses (fenced lease checks, idempotent completion, unique usage per
  attempt, active WIP tracking, durable outbox adoption).
- Mature systems research: Temporal, Prefect, Dagster, Apache Airflow, Celery, Ray, LangGraph,
  Microsoft AutoGen, OpenAI Agents SDK, OpenAI Codex and DeepSeek Harness were studied only via
  official documentation/repositories; no third-party source code was downloaded, vendored or
  copied. See research/mature-frameworks.md for URLs, license findings and architecture points.

## Data and credentials

All example/simulation sources, knowledge-base concepts, calculator fixture and research
citations are synthetic and generated inside APR for tests. No real credentials, API keys,
tokens, cookies, NETEM session logs, production SQLite copies or real item text are present in
APR runtime directories or framework source. The only live DSH probe used a fresh temporary
HOME/DSH_HOME with no copied profile configuration and no credential; it produced an honest
MISSING_CREDENTIAL failure recorded in evidence/dsh-live-probe.json.

## Third-party components

The only runtime Python dependency is psutil (BSD-3-Clause); see THIRD_PARTY_LICENSES.md.
Python, SQLite and setuptools are supplied by the host environment/toolchain and are not vendored.
DSH is not bundled; the optional adapter launches a separately installed CLI when configured.
