# Testing

The suite lives in `tests/` and runs with pytest. Most tests run on the host venv with no service. Tests that need Redis run against the `tests-redis` container. CI runs the whole suite in Docker on Python 3.11, 3.12 and 3.13.

## Commands

`task` is go-task, reading `taskfile.yaml` at the repository root. `uv sync` does not install it (CI installs it with `arduino/setup-task`). `task --list` lists every task.

| Command                                             | What it runs                                                                                                                                      | Source                                         |
| --------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------- |
| `task setup-dev`                                    | A Python 3.11 venv when `.venv` has none, `uv sync --group dev --group docs --group tests`, then `pre-commit install` (commit and pre-push hooks) | `taskfile.yaml` · `setup-dev`                  |
| `task run-tests`                                    | `docker compose run --rm -T tests`: the whole suite in the test image, against `tests-redis`                                                      | `taskfile.yaml` · `run-tests`                  |
| `task linter`                                       | `ruff format .`, `ruff check --select I --fix .`, `ruff check . --fix`, `mypy src/digitalkin`                                                     | `taskfile.yaml` · `linter`                     |
| `task check`                                        | `linter`, `mypy src/digitalkin` a second time, then `run-tests`                                                                                   | `taskfile.yaml` · `check`                      |
| `task env-template-check`                           | Fails when `.env.exemple` or `.env.minimum` no longer match the settings classes                                                                  | `taskfile.yaml` · `env-template-check`         |
| `uv run pytest tests/path/test_x.py::TestX::test_y` | One test on the host venv                                                                                                                         | `pyproject.toml` · `[tool.pytest.ini_options]` |
| `uv run pytest -m smoke`                            | One marker on the host venv                                                                                                                       | `pyproject.toml` · `[tool.pytest.ini_options]` |

A host run without Redis reports skips. That is expected: see [Why a test skips](#why-a-test-skips).

Python: the project requires `>=3.11` and declares 3.11, 3.12 and 3.13; Ruff targets `py311` (source: `pyproject.toml` · `requires-python`). Ruff and mypy both exclude `tests/`, so nothing lints or type-checks the tests.

### The `tests` container

`task run-tests` builds `docker/Dockerfile.test` and runs `docker/entrypoint-test.sh`.

| Item                       | Value                                                                                                                    | Source                                                   |
| -------------------------- | ------------------------------------------------------------------------------------------------------------------------ | -------------------------------------------------------- |
| Interpreter                | Build arg `PYTHON_VERSION`, default `3.11`                                                                               | `docker-compose.yml` · `tests`; `docker/Dockerfile.test` |
| Dependencies               | Exactly what `uv.lock` pins (`uv export --frozen`, groups `dev` and `tests`), then the project editable with `--no-deps` | `docker/Dockerfile.test`                                 |
| Code                       | The checkout is mounted at `/app`: a run sees the working tree, not the `src/` and `tests/` copied into the image        | `docker-compose.yml` · `tests`; `docker/Dockerfile.test` |
| `TEST_SELECTOR`            | Path given to pytest, default `tests/`                                                                                   | `docker/entrypoint-test.sh`                              |
| `TEST_MARKER`              | Passed to `-m` when set                                                                                                  | `docker/entrypoint-test.sh`                              |
| `PYTEST_ARGS`              | Appended to the pytest command                                                                                           | `docker/entrypoint-test.sh`                              |
| `DIGITALKIN_REDIS_URL`     | Default `redis://tests-redis:6379/0` (the compose network)                                                               | `docker-compose.yml` · `tests`                           |
| `DIGITALKIN_REQUIRE_REDIS` | Forwarded: when set, a real-Redis test fails instead of skipping                                                         | `docker-compose.yml` · `tests`                           |
| Exit code 5                | No test matched the marker: turned into `0`                                                                              | `docker/entrypoint-test.sh`                              |

```bash
TEST_MARKER=integration TEST_SELECTOR=tests/integration/ docker compose run --rm -T tests
PYTHON_VERSION=3.13 docker compose run --build --rm -T tests
```

An existing image is reused: pass `--build` after a `uv.lock` change or to switch `PYTHON_VERSION`.

## Redis for tests

| Item                             | Value                                                                                                                   | Source                                                                                                                                                                  |
| -------------------------------- | ----------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Service                          | `tests-redis`, `redis:7-alpine`, no persistence (`--save ""`, `--appendonly no`)                                        | `docker-compose.yml` · `tests-redis`                                                                                                                                    |
| Memory                           | `maxmemory 256mb`, `maxmemory-policy allkeys-lru`: under pressure keys are evicted silently, not refused                | `docker-compose.yml` · `tests-redis`                                                                                                                                    |
| Host port                        | First free port of `6399-6409` (override with `REDIS_PORT`). No fixed container name, so two checkouts run side by side | `docker-compose.yml` · `tests-redis`                                                                                                                                    |
| Find the port                    | `docker compose port tests-redis 6379`                                                                                  |                                                                                                                                                                         |
| URL inside the `tests` container | `redis://tests-redis:6379/0`                                                                                            | `docker-compose.yml` · `tests`                                                                                                                                          |
| URL on the host                  | `DIGITALKIN_REDIS_URL`, default `redis://localhost:6399/0`                                                              | `tests/integration/redis/conftest.py` · `redis_client`; `tests/integration/redis/_sdk_stack.py` · `RealRedis.client`; `tests/chaos/_fault_proxy.py` · `Chaos.redis_url` |
| Redis unreachable                | The test skips. With `DIGITALKIN_REQUIRE_REDIS` set it fails. CI sets it on the Integration leg                         | same fixtures; `.github/workflows/ci.yml` · `test-full`                                                                                                                 |

The fixtures flush the database

Real-Redis fixtures run `FLUSHDB` before and after each test. Never point `DIGITALKIN_REDIS_URL` at a Redis that holds data.

Running the real-Redis tests on the host:

```bash
docker compose up -d tests-redis
export DIGITALKIN_REDIS_URL="redis://localhost:$(docker compose port tests-redis 6379 | cut -d: -f2)/0"
DIGITALKIN_REQUIRE_REDIS=1 uv run pytest -m integration
```

## Why a test skips

| Tests                                                                            | Skipped when                                                                                                         | To run them                                                                | Source                                                                                                                                                            |
| -------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Real-Redis tests: `tests/integration/redis/`, `tests/chaos/`, `tests/stability/` | Redis does not answer at `DIGITALKIN_REDIS_URL`                                                                      | Start `tests-redis` and export the URL (recipe above), or `task run-tests` | `tests/integration/redis/conftest.py` · `redis_client`; `tests/integration/redis/_sdk_stack.py` · `RealRedis.client`; `tests/chaos/_fault_proxy.py` · `Chaos.rig` |
| Graph benchmarks, `tests/benchmarks/graph/`                                      | The `-m` expression does not contain `benchmarks`                                                                    | `uv run pytest tests/benchmarks/graph -m benchmarks`                       | `tests/benchmarks/graph/conftest.py` · `pytest_collection_modifyitems`                                                                                            |
| The two 100k-node graph tests                                                    | `DK_GRAPH_LOAD_100K` is empty                                                                                        | `DK_GRAPH_LOAD_100K=1 uv run pytest tests/services/graph/testing -k 100k`  | `tests/services/graph/testing/test_load.py` · `TestHundredThousandNodes`; `tests/services/graph/testing/test_shared_generated.py` · `TestCommittedFiles`          |
| Live graph cases                                                                 | `DK_GRAPH_LIVE_TARGET` is empty: they are not collected at all, so no skip line appears                              | See [Knowledge-graph tests](#knowledge-graph-tests)                        | `tests/services/graph/live.py` · `LiveGraph.params`                                                                                                               |
| Live graph cases that name a person                                              | Always on a shard: it checks organization membership with Clerk, and a forged user is no member                      | Not runnable with forged principals                                        | `tests/services/graph/live.py`; `tests/services/graph/contract/conftest.py` · `Harness.skip_live`                                                                 |
| `tests/community/agno/toolkits/test_graph_tools_telos_replay.py`                 | `DK_TELOS_REPLAY_DIR` is unset                                                                                       | Set it to a `telos-lite-kg-strict` kit directory (`chat/`, `upload/`)      | the file's `pytestmark`                                                                                                                                           |
| agno and fakeredis tests                                                         | fakeredis: the `tests` dependency group is not installed; agno: neither `tests` nor `dev` is (`pytest.importorskip`) | `uv sync --group tests`                                                    | `pyproject.toml` · `[dependency-groups]`                                                                                                                          |

### Test switches

| Variable                                                                               | Default                                | Effect                                                                                                                                | Source                                                           |
| -------------------------------------------------------------------------------------- | -------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------- |
| `DIGITALKIN_REDIS_URL`                                                                 | `redis://localhost:6399/0` on the host | Redis of the real-Redis tests                                                                                                         | see [Redis for tests](#redis-for-tests)                          |
| `DIGITALKIN_REQUIRE_REDIS`                                                             | empty                                  | Any value: a real-Redis test fails instead of skipping                                                                                | same fixtures                                                    |
| `REDIS_PORT`                                                                           | `6399-6409`                            | Host port (or range) of `tests-redis`                                                                                                 | `docker-compose.yml` · `tests-redis`                             |
| `PYTHON_VERSION`, `TEST_SELECTOR`, `TEST_MARKER`, `PYTEST_ARGS`                        | `3.11`, `tests/`, empty, empty         | The `tests` container                                                                                                                 | see [The `tests` container](#the-tests-container)                |
| `DK_GRAPH_LIVE_TARGET`, `DK_GRAPH_LOAD_100K`, `DK_GRAPH_BENCH_OUT`, `DK_GRAPH_MEM_OUT` | empty                                  | Graph suite                                                                                                                           | see [Switches of the graph suite](#switches-of-the-graph-suite)  |
| `DIGITALKIN_AGUI_BENCH_OUT`                                                            | empty                                  | JSON file where the `tests/performances/` tests using `Bench` write their machine-dependent numbers; those numbers are never asserted | `tests/performances/perf_support.py` · `Bench.save`              |
| `DIGITALKIN_AGUI_FIXTURES_OUT`                                                         | empty                                  | Directory where each AG-UI stream of the invariant tests is written as JSON, for a replay in the reference client `@ag-ui/client`     | `tests/community/agno/test_agui_stream_invariants.py`            |
| `DK_TELOS_REPLAY_DIR`                                                                  | unset                                  | Directory of a `telos-lite-kg-strict` kit (`chat/`, `upload/`) replayed by the telos test; unset, the file skips                      | `tests/community/agno/toolkits/test_graph_tools_telos_replay.py` |

## Markers

`--strict-markers` refuses a marker that `pyproject.toml` does not declare. At collection, `tests/conftest.py` (`pytest_collection_modifyitems`) stops the run with `pytest.UsageError` when any test:

1. does not carry exactly one `comp_*` marker (none and two are both refused);
1. carries none of the 20 kind markers below;
1. has a node id starting with `tests/services/graph/`, `tests/benchmarks/graph/` or `tests/community/agno/toolkits/test_graph` and does not carry `service_knowledge_graph`.

The error starts with `Every test needs one comp_* marker (file pytestmark) and a kind marker, a knowledge-graph test also service_knowledge_graph:` and lists every offending test with its components and kinds.

Markers count at every level: module `pytestmark`, class, function, parameter. By convention the component marker is set once per file in `pytestmark`, and each class carries the kinds it proves, so `-m "comp_gateway and security"` selects a precise slice.

```python
pytestmark = [pytest.mark.comp_core, pytest.mark.timeout(30)]


@pytest.mark.lifecycle
class TestCancel: ...
```

A graph test file:

```python
pytestmark = [pytest.mark.service_knowledge_graph, pytest.mark.comp_services, pytest.mark.timeout(60)]
```

### Component markers

| Marker             | Covers                                                                  |
| ------------------ | ----------------------------------------------------------------------- |
| `comp_core`        | Task and job managers, module runner, Redis client                      |
| `comp_gateway`     | Gateway servicer, streams, dial-back, M2M                               |
| `comp_grpc_server` | gRPC servers, servicers, interceptors, client wrapper                   |
| `comp_modules`     | Modules, trigger handlers, tool HTTP client, tool references            |
| `comp_services`    | Service strategies (`Default*` and `Grpc*`), the graph service included |
| `comp_mixins`      | Mixins (AG-UI, file history, filesystem)                                |
| `comp_community`   | Community adapters (agno, litellm, langfuse)                            |
| `comp_utils`       | Utilities (schemas, JSON structure, env)                                |
| `comp_models`      | Models, events, exceptions, protocol docs                               |

### Kind markers

The closed set checked by `tests/conftest.py`:

| Marker        | Use                                                                                                                                                                                                                  |
| ------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `chaos`       | Fault injection: the in-process `FaultProxy` in front of `tests-redis` (`tests/chaos/`), elsewhere mostly fakes                                                                                                      |
| `concurrency` | Races and concurrent access                                                                                                                                                                                          |
| `contract`    | gRPC proto contract checks                                                                                                                                                                                           |
| `e2e`         | End to end through the SDK stack. All five files are in `tests/integration/redis/` and also carry `integration`: they need only `tests-redis`                                                                        |
| `edge_case`   | Boundary conditions                                                                                                                                                                                                  |
| `grpc`        | gRPC service functionality. The `grpc` backend parameter of the graph tests carries it too                                                                                                                           |
| `idempotency` | Retry and duplicate handling                                                                                                                                                                                         |
| `integration` | Needs a real external service (Redis). Two files also carry it for in-process end-to-end runs that need no Redis: `tests/gateway/test_m2m_end_to_end.py` (fakeredis), `tests/services/graph/test_second_consumer.py` |
| `lifecycle`   | Start, stop, cancel and cleanup ordering and outcomes                                                                                                                                                                |
| `parity`      | A `Default*` strategy or a fake held to the production (gRPC, Redis) behaviour                                                                                                                                       |
| `performance` | Timing or memory budgets                                                                                                                                                                                             |
| `property`    | Property-based (Hypothesis)                                                                                                                                                                                          |
| `regression`  | Previously fixed bugs                                                                                                                                                                                                |
| `security`    | Credentials, redaction, SSRF, authorization and cross-tenant guards                                                                                                                                                  |
| `smoke`       | Critical path                                                                                                                                                                                                        |
| `stability`   | Long-running soak                                                                                                                                                                                                    |
| `stress`      | Load                                                                                                                                                                                                                 |
| `unit`        | Plain unit test with no other category                                                                                                                                                                               |
| `validation`  | Input and schema validation                                                                                                                                                                                          |
| `wire`        | Frames or responses produced by a peer or a backend, not by this SDK                                                                                                                                                 |

### Other declared markers

These are not kinds: a test that carries only them is refused.

| Marker                    | Use                                                                                                                        |
| ------------------------- | -------------------------------------------------------------------------------------------------------------------------- |
| `service_knowledge_graph` | Required on every graph test (rule 3)                                                                                      |
| `benchmarks`              | The graph benchmark classes. `addopts` deselects nothing; the folder conftest skips them unless `-m` contains `benchmarks` |

## CI

`.github/workflows/ci.yml` runs on push and pull request to `main` and `dev`, and by hand (`workflow_dispatch`). A new run cancels the one in progress on the same ref.

| Job             | Python           | Runs                                                                                                                                                                                                                                                                 | Can fail the build |
| --------------- | ---------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------ |
| `lint`          | 3.11             | `ruff check`, `ruff format --check`, `task env-template-check`, `task build-package` (uploads `dist/`). No mypy step                                                                                                                                                 | yes                |
| `test-full`     | 3.11, 3.12, 3.13 | After `lint`: 7 legs x 3 versions = 21 jobs, `fail-fast: false`, 30 min each. Each job runs `docker compose build --pull`, then `docker compose up --exit-code-from tests --abort-on-container-exit --remove-orphans` with `TEST_MARKER` set to the leg's expression | yes                |
| `test-summary`  | —                | After `test-full`, always: publishes the JUnit results to the pull request (`dorny/test-reporter`), writes a step summary and a consolidated HTML report, fails when `test-full` failed                                                                              | yes                |
| `security-scan` | —                | Trivy (filesystem scan, SARIF not uploaded) and TruffleHog, both `continue-on-error: true`; no job needs it                                                                                                                                                          | no                 |

| Leg               | `TEST_MARKER`                                                                                        |
| ----------------- | ---------------------------------------------------------------------------------------------------- |
| Unit Tests        | `not integration and not grpc and not smoke and not validation and not edge_case and not regression` |
| Smoke Tests       | `smoke`                                                                                              |
| gRPC Tests        | `grpc`                                                                                               |
| Validation Tests  | `validation`                                                                                         |
| Edge Case Tests   | `edge_case`                                                                                          |
| Regression Tests  | `regression`                                                                                         |
| Integration Tests | `integration`, with `DIGITALKIN_REQUIRE_REDIS=1`                                                     |

A test runs in every leg whose marker it carries, and in the Unit leg when it carries none of those six (for example only `security`, `wire`, `parity`, `lifecycle`, `performance` or `unit`). `stress` and `stability` tests are not deselected anywhere: those of `tests/performances/`, `tests/core/` and `tests/services/` run in the Unit leg, while `tests/stability/` also carries `integration` and runs in the Integration leg.

Every job adds `DEFAULT_PYTEST_ARGS`: JSON, HTML and JUnit reports and `--cov`, uploaded as artifacts kept 30 days. A manual run takes `test_selector` and `pytest_args`. The `python_version` input is declared but never read, and the `PYTEST_TIMEOUT_SECONDS: 60` env is unused: the 10 s of `pyproject.toml` applies.

mypy runs only through `task linter`, `task check` and the pre-commit hook. No other workflow runs tests: `release.yml` builds the package and checks `import digitalkin`, `deploy.yml` builds the docs.

## Pre-push hook

`task setup-pre-commit` (part of `task setup-dev`) installs the commit and pre-push hooks. On push, the `pytest` hook runs the fast tests on the host venv, with no Docker and no Redis (source: `.pre-commit-config.yaml` · `pytest`):

```bash
uv run pytest -q -p no:warnings -n 8 --dist worksteal -m "not integration and not stress and not stability" --ignore=tests/performances --ignore=tests/benchmarks --ignore=tests/stability
```

The tests run in 8 xdist processes: a test must not depend on the order or the process of another test.

## Configuration

| Setting                     | Value                                                                                                                                                                                                                                                            | Source                                         |
| --------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------- |
| `addopts`                   | `--strict-markers` only: no marker is deselected by default                                                                                                                                                                                                      | `pyproject.toml` · `[tool.pytest.ini_options]` |
| `testpaths`, `python_files` | `tests`, `test_*.py`                                                                                                                                                                                                                                             | `pyproject.toml` · `[tool.pytest.ini_options]` |
| `asyncio_mode`              | `auto`: async tests and fixtures need no marker. `asyncio_default_fixture_loop_scope` is unset, so pytest-asyncio prints a `PytestDeprecationWarning` on every run                                                                                               | `pyproject.toml` · `[tool.pytest.ini_options]` |
| Timeout                     | `10` s, `timeout_method = "signal"`. Slow files set `pytest.mark.timeout(...)` in `pytestmark` (graph benchmarks 900 s, stability 120 s, chaos 60 s)                                                                                                             | `pyproject.toml` · `[tool.pytest.ini_options]` |
| Warnings                    | `filterwarnings` ignores `Default\w+ is deprecated` (`DeprecationWarning`): the deprecated local `Default*` strategies back most harnesses. `tests/services/test_default_strategies_deprecated.py` asserts each warning and that REMOTE mode builds none of them | `pyproject.toml` · `[tool.pytest.ini_options]` |
| Logs                        | `log_level = "ERROR"`, `log_cli = false`: `caplog` captures ERROR and above unless the test calls `caplog.set_level`                                                                                                                                             | `pyproject.toml` · `[tool.pytest.ini_options]` |
| Settings caches             | The autouse fixture `_clear_settings_cache` clears the `@lru_cache get_*_settings()` factories listed in `_SETTINGS_FACTORIES` and calls `EnvManager.reset()` before each test, so `monkeypatch.setenv` does not leak                                            | `tests/conftest.py` · `_clear_settings_cache`  |

Five settings factories are not in `_SETTINGS_FACTORIES`

The tuple lists 14 of the 19 factories. `get_services_manager_settings`, `get_registry_settings`, `get_litellm_settings`, `get_langfuse_settings` and `get_compaction_settings` are cleared only where a local conftest or test does it (for example `tests/services/registry/conftest.py`, `tests/community/litellm/conftest.py`, `tests/community/langfuse/conftest.py`, `tests/community/agno/toolkits/conftest.py`). A test elsewhere that sets their environment must call `cache_clear()` itself. Add any new settings factory to the tuple.

## Layout

Tests mirror the component they cover.

| Directory                   | Covers                                                                                                       |
| --------------------------- | ------------------------------------------------------------------------------------------------------------ |
| `tests/test_*.py`           | Exceptions and the protocol docs (`comp_models`)                                                             |
| `core/`                     | Task and job managers, module runner, Redis client, signals                                                  |
| `grpc_server/`              | Servers and servicers                                                                                        |
| `gateway/`                  | Gateway servicer, streams, dial-back, M2M                                                                    |
| `modules/`                  | Modules and trigger handlers                                                                                 |
| `services/`                 | Service strategies (`Default*` and `Grpc*`); `services/graph/` is the knowledge-graph suite                  |
| `mixins/`, `utils/`         | Mixins, utilities                                                                                            |
| `community/`                | agno, langfuse and litellm adapters                                                                          |
| `integration/redis/`        | Real Redis                                                                                                   |
| `advanced/`                 | Cross-cutting suites: chaos through fakes, concurrency, consistency, contract, observability, property-based |
| `chaos/`                    | Fault injection on real Redis through `FaultProxy`                                                           |
| `stability/`                | Soak on real Redis                                                                                           |
| `performances/`             | Timing and memory budgets                                                                                    |
| `benchmarks/`               | Graph benchmarks; `bench_redis_commands.py`                                                                  |
| `shared/`                   | The knowledge-graph corpus shared with the TypeScript graph service                                          |
| `fixtures/`, `mocks/`       | Shared machinery                                                                                             |
| `canary/`, `observability/` | Empty (only `__init__.py`)                                                                                   |

Five files of the suite read the docs: `tests/test_gateway_protocol_docs.py`, `tests/test_run_error_code.py`, `tests/mixins/agui_harness.py` and `tests/advanced/test_contract.py` parse tables of `docs/gateway_protocol.md` and `docs/agui_events.md`; `tests/utils/test_dynamic_schema.py` checks the imports and `DynamicSchemaResolver` methods named in `docs/api/dynamic_schema.md`. Editing those pages can fail them.

## Knowledge-graph tests

Every test under `tests/services/graph/`, `tests/benchmarks/graph/` and `tests/community/agno/toolkits/test_graph*` carries `service_knowledge_graph`: select them with `-m service_knowledge_graph`. The test tooling ships with the package in `digitalkin.services.graph.testing` (`GraphServicer`, `GraphFaults`, the instance and load-graph generators), so a module's own tests can use it. The graph itself is described in [Knowledge graph](https://digitalkin.com/dev/knowledge_graph/index.md).

### Backends

The contract tests (`tests/services/graph/contract/`), the scenarios (`tests/services/graph/test_kg_scenarios.py`) and the generated cases (`tests/services/graph/testing/test_shared_generated.py`) run each case on several backends, chosen by a parameter:

| Backend   | What it calls                                                                                                                                           | Runs                                                 | CI leg                                     |
| --------- | ------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------- | ------------------------------------------ |
| `default` | `DefaultGraph` over an in-process `EmbeddedGraphDb`                                                                                                     | always                                               | Unit, unless the test carries a leg marker |
| `grpc`    | `GrpcGraph` to an in-process `GraphServicer` wrapping the same engine, with the SDK `ValidationServerInterceptor` in its chain                          | always; the parameter carries `grpc`                 | gRPC                                       |
| `live`    | `GrpcGraph` to the graph-service shard at `DK_GRAPH_LIVE_TARGET`, over an insecure channel, with a hand-built `x-dk-principal-bin` principal per caller | only when `DK_GRAPH_LIVE_TARGET` is set; never in CI | —                                          |

Sources: `tests/services/graph/contract/conftest.py` · `Backend`; `tests/services/graph/live.py` · `LiveGraph`; `services/graph/testing/servicer.py` · `GraphServicer.start`.

A case that passes on `default` and `grpc` shows that the gRPC path adds and loses nothing. On `live`, it shows that the shard answers like the local engine. Live callers get ids with a per-run suffix (`users:<name>_<run>`, `organizations:<name>_<run>`), so a run never meets the graphs of another run. Known departures are strict xfails: `BUG(back): ...` on the live shard (`Backend.diverging`, `Harness.diverges`), `BUG: ...` on the in-process backends (`Backend.sdk_bug`, `Harness.sdk_bug`). A strict xfail that starts passing fails the run, which asks for the entry to be removed.

```bash
DK_GRAPH_LIVE_TARGET=host:port uv run pytest tests/services/graph -k live
```

`-k live` keeps the live cases, plus any test whose name contains `live` (one in-process test today).

### Shared corpus

`tests/shared/` holds the cases of the Python SDK, meant to be shared with the TypeScript graph service. The service does not replay them yet: it pins no commit of this repository and none of its tests reads these files ([DEV-988](https://linear.app/digitalkin/issue/DEV-988)). The format of each file and its replay rules are in `tests/shared/README.md`.

| File                                    | Cases                                       | Written by                                   | Replayed by                                                                                             |
| --------------------------------------- | ------------------------------------------- | -------------------------------------------- | ------------------------------------------------------------------------------------------------------- |
| `queries.jsonl`                         | 107                                         | hand                                         | `tests/services/graph/test_shared_corpus.py`, `tests/services/graph/contract/test_corpus.py`            |
| `verdicts.jsonl`                        | 31                                          | hand                                         | same                                                                                                    |
| `literals.jsonl`                        | 80                                          | hand                                         | same                                                                                                    |
| `hashes.jsonl`                          | 39                                          | `tests/shared/generate_corpus.py`            | same                                                                                                    |
| `acl.jsonl`                             | 1095                                        | `tests/shared/generate_corpus.py`            | same                                                                                                    |
| `digests.jsonl`                         | 15                                          | `tests/shared/generate_digests.py`           | `tests/services/graph/test_digests.py`                                                                  |
| `limits.json`                           | —                                           | hand                                         | `tests/services/graph/test_embedded_limits.py`                                                          |
| `generated_verdicts.jsonl`              | 96                                          | `digitalkin.services.graph.testing.generate` | `tests/services/graph/testing/test_shared_generated.py`, `tests/services/graph/contract/test_corpus.py` |
| `generated_hashes.jsonl`                | 6                                           | `digitalkin.services.graph.testing.generate` | same                                                                                                    |
| `load/graphs.jsonl`, `load/graph-1k.nt` | 3 load graphs indexed, the 1k one committed | `digitalkin.services.graph.testing.generate` | `tests/services/graph/testing/test_load.py`, `test_shared_generated.py`                                 |

`test_shared_corpus.py` replays the hand-written and `generate_corpus.py` files on `DefaultGraph` and `services/graph/canonical.py`; `contract/test_corpus.py` replays them on every backend. A case a backend is known to get wrong is listed in that file's `Gaps` class, a strict xfail with its reason.

### Generated files

The `generated_*` files and the load graphs come from the built-in schema `DefaultSchema` (an ontology and SHACL shapes compiled to gates). Their expected values are the direct pyoxigraph verdicts of the compiled gates (`GateEvaluator`), and `DefaultGraph` is replayed against them. Never edit a generated file by hand; regenerate it and commit the script and its output together:

```bash
uv run python -m digitalkin.services.graph.testing.generate --shared-dir tests/shared
uv run python tests/shared/generate_corpus.py
uv run python tests/shared/generate_digests.py
```

The first writes the `generated_*` files and `load/` (it builds the 1k, 10k and 100k load graphs to index them), the second `acl.jsonl` and `hashes.jsonl`, the third `digests.jsonl`. A drift test fails when a committed file differs from what its generator writes: `TestCommittedFiles.test_files_are_what_the_generator_writes` in `test_shared_generated.py`, and the generator checks in `test_shared_corpus.py` and `test_digests.py`.

Only the 1k load graph is committed; the tests rebuild 1k and 10k, and the 100k one with `DK_GRAPH_LOAD_100K=1`. A load graph is reproducible: `uv run python -m digitalkin.services.graph.testing.generate --nodes N --seed S --out FILE` prints `{"nodes", "seed", "triples", "sha256"}`, and the output must hash to the `sha256` recorded in `load/graphs.jsonl`.

### Switches of the graph suite

| Variable               | Default | Effect                                                                                                             | Source                                                                                                                                                   |
| ---------------------- | ------- | ------------------------------------------------------------------------------------------------------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `DK_GRAPH_LIVE_TARGET` | empty   | `host:port` of a graph-service shard: adds the `live` backend. Empty: no live case is collected                    | `tests/services/graph/live.py` · `LiveGraph.target`                                                                                                      |
| `DK_GRAPH_LOAD_100K`   | empty   | Any value runs the 100k load-graph hash and the 100k index check, 300 s timeout each                               | `tests/services/graph/testing/test_load.py` · `TestHundredThousandNodes`; `tests/services/graph/testing/test_shared_generated.py` · `TestCommittedFiles` |
| `DK_GRAPH_BENCH_OUT`   | empty   | Path where the timing benchmark also writes its JSON table (it is printed in any case). Only under `-m benchmarks` | `tests/benchmarks/graph/test_graph_bench.py` · `TestGraphBench.test_zz_report`                                                                           |
| `DK_GRAPH_MEM_OUT`     | empty   | Same for the memory benchmark                                                                                      | `tests/benchmarks/graph/test_graph_memory.py` · `TestGraphMemory`                                                                                        |

### Parity with the TypeScript graph service

| What must agree                  | How it is checked                                                                                                                                                                                                                                                                     |
| -------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Decisions on the shared cases    | The `tests/shared/` files are replayed by the SDK tests above, on `DefaultGraph` and through gRPC, and on a live shard with `DK_GRAPH_LIVE_TARGET`. The service does not replay them ([DEV-988](https://linear.app/digitalkin/issue/DEV-988))                                         |
| Limits                           | `limits.json` must equal `EmbeddedLimits` (`services/graph/embedded/limits.py`): `test_embedded_limits.py` fails when they differ. The SDK never reads the file at runtime. The service checks nothing against it                                                                     |
| Digest byte formats              | `digests.jsonl` (`dk.gate-set.v2`, `dk.query-set.v2`, page-token and report preimages) is replayed by `test_digests.py`; `contract/test_set_ids.py` checks the set id a backend returns against the digest of the set it returns (a strict xfail on the live shard until it ships v2) |
| Behaviour of the running service | The live backend: with `DK_GRAPH_LIVE_TARGET` set, the contract tests, the scenarios and the generated cases run against a real shard                                                                                                                                                 |

What this repository cannot show

The service does not consume `tests/shared/` (`tests/shared/README.md`, [DEV-988](https://linear.app/digitalkin/issue/DEV-988)). CI never sets `DK_GRAPH_LIVE_TARGET`: a check against the running service happens only when someone runs the live backend against a shard.

### Graph benchmarks

`uv run pytest tests/benchmarks/graph -m benchmarks` runs 4 tests with a 900 s timeout. `TestGraphBench` times the local engine at 1k and 10k triples: gated patches of 1, 10 and 100 operations, Validate, point and aggregate queries, ListGraphs with stats, DiffVersions, a query at a past version, a gated gzip import, and the longest event-loop stall during a gated patch. `TestGraphMemory` measures time, tracemalloc peak and RSS growth on a 10k-triple graph. The numbers depend on the machine; this page records none.

## Chaos tests

`tests/chaos/test_redis_chaos.py` injects outages, connection resets, latency and black holes through `FaultProxy`, an in-process TCP proxy between the SDK's `RedisClient` and the real `tests-redis`; an admin client reaches Redis directly to observe (source: `tests/chaos/_fault_proxy.py` · `FaultProxy`, `Chaos.rig`). The tests need only `tests-redis`, skip without it, and also carry `integration`, so CI runs them in the Integration leg.

```bash
docker compose up -d tests-redis
uv run pytest tests/chaos
```

The `chaos` marker tags 18 files, 17 of them outside `tests/chaos/`. Most inject faults through fakes and need no Redis (for example `tests/advanced/test_chaos.py`). Each runs in the CI legs its other markers select; `-m chaos` selects all 18.

## Benchmarks and performance tests

| Suite                                      | How to run it                                                                                           | Notes                                                                                                                                                                                                                                                                                                                                                   |
| ------------------------------------------ | ------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `tests/benchmarks/graph/`                  | `uv run pytest tests/benchmarks/graph -m benchmarks`                                                    | See [Graph benchmarks](#graph-benchmarks)                                                                                                                                                                                                                                                                                                               |
| `tests/benchmarks/bench_redis_commands.py` | `docker compose up -d tests-redis`, then `uv run pytest tests/benchmarks/bench_redis_commands.py -v -s` | Not collected by default (`python_files = "test_*.py"`): name it on the command line. Marked `comp_core`, `performance` and `integration`; it uses `RealRedis.client` (`DIGITALKIN_REDIS_URL`, default `redis://localhost:6399/0`), so it skips without Redis and fails under `DIGITALKIN_REQUIRE_REDIS`. Asserts p95 budgets of 5 to 20 ms per command |
| `tests/performances/`                      | `uv run pytest tests/performances`                                                                      | `performance` tests; they run in the CI Unit leg. Machine-dependent numbers go to `DIGITALKIN_AGUI_BENCH_OUT` and are never asserted                                                                                                                                                                                                                    |

## Conventions

- The component marker goes once in the file's `pytestmark`; each class carries the kinds it proves.
- A test that checks Redis behaviour on a fake (`FakeRedis` and `FakePubSub` in `tests/core/task_manager_harness.py`, or fakeredis) has a paired test against the real `tests-redis` in `tests/integration/redis/`. A fake-only test is not coverage of Redis behaviour. No automated check enforces this; review does.
- A correct test that the current code fails is a bug: mark it `xfail(strict=True, reason="BUG: ...")` and never weaken the assertion (examples in `tests/grpc_server/test_request_ids.py`, `tests/utils/test_env_manager.py`). A departure of the live graph shard uses `BUG(back): ...`.
- Tests are xdist-safe (the pre-push hook runs 8 processes).
