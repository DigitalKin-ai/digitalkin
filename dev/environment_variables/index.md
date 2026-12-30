# Environment variables

Every environment variable the SDK reads is a field of a [pydantic-settings](https://docs.pydantic.dev/latest/concepts/pydantic_settings/) class: no code in `src/digitalkin` calls `os.environ` or `os.getenv`. The class declares, types, bounds, defaults and documents the variable. `.env.exemple` (every variable) and `.env.minimum` (the ones a deployment must set) are generated from the classes of `digitalkin.models.settings` only: the three classes under `digitalkin.community` (`LITELLM_*`, `LANGFUSE_*`, `DIGITALKIN_COMPACTION_*`) are in neither file. Paths are relative to `src/digitalkin/`.

## How settings are read

| Layer                                                      | Declared in                                                                                                               | Read through                                           |
| ---------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------ |
| SDK: server, client, Redis, gateway, task manager, logging | `digitalkin.models.settings`                                                                                              | the cached `get_*_settings()` getters and `EnvManager` |
| SDK community adapters: LiteLLM, Langfuse, agno compaction | `digitalkin.community.litellm.settings`, `digitalkin.community.langfuse.settings`, `digitalkin.community.agno.compaction` | their own cached getters                               |
| Module: its own providers, tool module ids                 | the module's `env.py`                                                                                                     | a subclass of `EnvManager`                             |

- Each getter builds its class once per process (`@lru_cache`); the variables are read then, not at import.
- Names are case-insensitive. A variable no field declares is ignored silently.
- A value outside a field's declared bounds (`gt`, `ge`, `le`, an enum or a literal) raises a pydantic `ValidationError` when the class is built. The "At the bound" columns below describe what happens at run time when the limit itself is reached.
- A composed field also reads a whole JSON object under the parent's prefix: `DIGITALKIN_REDIS_SIGNAL='{"max_tasks": 5}'` sets `RedisSignalSettings` through `RedisSettings.signal`.

## What a module gets for free

`EnvManager` (`utils/env_manager.py`) turns the process environment into the configuration every module needs, so a module declares no `ClientConfig`:

- **Services mode.** `EnvManager.services_mode()` reads the `-d/--dev-mode` launch flag first, then `SERVICE_MODE` (default `remote`).
- **Services-provider client.** `EnvManager.client_config()` builds one `ClientConfig` per process from the `CLIENT_*` variables. In remote mode, `ModuleServer` uses it to reach the registry, and `ServicesConfig` hands it to every remote strategy (`GrpcStorage`, `GrpcCost`, …) that was not given one.
- **Certificates.** In secure mode the credentials come from explicit paths or from the certificate volumes:

| Side   | Explicit paths used when                                              | Otherwise, from                             | Files                                           |
| ------ | --------------------------------------------------------------------- | ------------------------------------------- | ----------------------------------------------- |
| client | `CLIENT_CHANNEL_CREDENTIALS__ROOT_CERT_PATH` is set                   | `CERTIFICATE_SERVICES_PROVIDER_CERT_VOLUME` | `ca.crt`; `client.key`, `client.crt` under mTLS |
| server | both `SERVER_CHANNEL_CREDENTIALS__KEY_PATH` and `__CERT_PATH` are set | `CERTIFICATE_CERT_VOLUME`                   | `server.key`, `server.crt`; `ca.crt` under mTLS |

The server's root CA is used only when `SERVER_CHANNEL_MTLS=true`, since handing it to gRPC turns on client authentication; an explicit root CA without mTLS is dropped with a warning. A missing file raises `SecurityError` at startup, so secure mode fails closed (source: `utils/env_manager.py` · `EnvManager.client_config`, `EnvManager.server_credentials`).

- **Security mode.** `CLIENT_CHANNEL_SECURITY` and `SERVER_CHANNEL_SECURITY` accept only `secure` or `insecure` (case and surrounding spaces ignored). Any other value (`secured`, `tls`, `true`, empty) raises `ConfigurationError` quoting it, instead of running in plaintext.

The module server is therefore just:

```python
module_server = ModuleServer(MyModule)
```

and `services_config_params` only declares what is specific to the module:

```python
services_config_params: ClassVar[dict[str, dict[str, Any | None] | None]] = {
    "storage": {"config": {"chat_history": ChatHistory}},
    "cost": {"config": {"llm_input": CostConfig(...)}},
}
```

An explicit `"client_config"` entry still wins over the environment. Use one only when a single service must reach a different host.

## Reference

One table per settings class, grouped by component. Columns: the variable, its default, its declared bounds, its unit, what it governs, what happens when the limit is reached, and the class and field that declare it.

### Module server

`ServerSettings` (`models/settings/server/server.py`, prefix `SERVER_`, getter `get_server_settings()`). It composes `channel`, `grpc` and `profiling`, documented below.

| Variable                     | Default                  | Bounds | Unit    | Governs                                                                                                                    | At the bound                                                                                                    | Source                                   |
| ---------------------------- | ------------------------ | ------ | ------- | -------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------- | ---------------------------------------- |
| `SERVER_REFLECTION`          | `true`                   | —      | bool    | gRPC server reflection (v1 and v1alpha)                                                                                    | —                                                                                                               | `ServerSettings` · `reflection`          |
| `SERVER_MAX_CONCURRENT_RPCS` | `os.cpu_count() × 200`   | ≥ 1    | RPCs    | inbound RPCs in flight; the default reads the host's CPUs, not a container quota, and the templates leave it commented out | over: `RESOURCE_EXHAUSTED` "Concurrent RPC limit exceeded!"; `0`: `ConfigurationError` at async server creation | `ServerSettings` · `max_concurrent_rpcs` |
| `SERVER_MAX_WORKERS`         | `10`                     | ≥ 1    | threads | thread pool of a sync server                                                                                               | `0`: `ConfigurationError` at server creation                                                                    | `ServerSettings` · `max_workers`         |
| `SERVER_THREAD_POOL_WORKERS` | `min(4, os.cpu_count())` | ≥ 1    | threads | `migration_thread_pool` of an async server                                                                                 | `0`: `ConfigurationError` at server creation                                                                    | `ServerSettings` · `thread_pool_workers` |

`ServerChannelSettings` (`models/settings/server/channel.py`, prefix `SERVER_CHANNEL_`, nested delimiter `__`).

| Variable                                                                  | Default    | Bounds               | Unit | Governs                                                                                                                | At the bound                                                                                      | Source                                       |
| ------------------------------------------------------------------------- | ---------- | -------------------- | ---- | ---------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------- | -------------------------------------------- |
| `SERVER_CHANNEL_HOST`                                                     | `[::]`     | —                    | host | bind address                                                                                                           | —                                                                                                 | `ServerChannelSettings` · `host`             |
| `SERVER_CHANNEL_PORT`                                                     | `50055`    | 1–65535              | port | listening port                                                                                                         | outside: `ConfigurationError` "Port must be between 1 and 65535"                                  | `ServerChannelSettings` · `port`             |
| `SERVER_CHANNEL_ADVERTISE_HOST`                                           | unset      | —                    | host | host sent to the registry and given to targets as the dial-back address of this module's tool calls; in `.env.minimum` | unset: `SERVER_CHANNEL_HOST`, a wildcard no peer can dial                                         | `ServerChannelSettings` · `advertise_host`   |
| `SERVER_CHANNEL_ADVERTISE_PORT`                                           | unset      | ≥ 0                  | port | advertised port when a NAT or tunnel changes it                                                                        | unset or `0`: `SERVER_CHANNEL_PORT`                                                               | `ServerChannelSettings` · `advertise_port`   |
| `SERVER_CHANNEL_COMMUNICATION_MODE`                                       | `async`    | `sync`, `async`      | —    | `grpc.aio` server, or threaded `grpc.server`                                                                           | any value but `sync` is `async`; `sync` drops the `buf.validate` and request-ID interceptors      | `BaseChannelSettings` · `communication_mode` |
| `SERVER_CHANNEL_SECURITY`                                                 | `insecure` | `secure`, `insecure` | —    | TLS on the listening port                                                                                              | other value: `ConfigurationError` quoting it                                                      | `BaseChannelSettings` · `security`           |
| `SERVER_CHANNEL_MTLS`                                                     | `false`    | —                    | bool | require client certificates signed by `ca.crt`                                                                         | `ca.crt` missing: `SecurityError` at startup                                                      | `BaseChannelSettings` · `mtls`               |
| `SERVER_CHANNEL_CREDENTIALS__KEY_PATH`, `__CERT_PATH`, `__ROOT_CERT_PATH` | unset      | existing files       | path | explicit server key, certificate and root CA                                                                           | used only when key and certificate are both set; a missing file: `SecurityError` "File not found" | `BaseChannelSettings` · `credentials`        |

`GrpcServerSettings` (`models/settings/server/grpc.py`, prefix `SERVER_GRPC_`; channel options are read by alias).

| Variable                                             | Default          | Bounds                    | Unit  | Governs                                                                                              | At the bound                                 | Source                                                  |
| ---------------------------------------------------- | ---------------- | ------------------------- | ----- | ---------------------------------------------------------------------------------------------------- | -------------------------------------------- | ------------------------------------------------------- |
| `SERVER_GRPC_COMPRESSION`                            | `gzip`           | `none`, `gzip`, `deflate` | —     | response compression                                                                                 | —                                            | `GrpcServerSettings` · `compression`                    |
| `SERVER_GRPC_OPTIONS_KEEPALIVE_TIME`                 | `120000`         | ≥ 0                       | ms    | interval of server keepalive pings                                                                   | —                                            | `GrpcServerSettings` · `keepalive_time`                 |
| `SERVER_GRPC_OPTIONS_KEEPALIVE_TIMEOUT`              | `20000`          | ≥ 0                       | ms    | wait for a ping ack                                                                                  | no ack: connection closed                    | `GrpcServerSettings` · `keepalive_timeout`              |
| `SERVER_GRPC_OPTIONS_MIN_PING_INTERVAL`              | `10000`          | ≥ 0                       | ms    | shortest client ping interval accepted without data (`grpc.http2.min_ping_interval_without_data_ms`) | faster client pings: GOAWAY `too_many_pings` | `GrpcServerSettings` · `min_ping_interval`              |
| `SERVER_GRPC_OPTIONS_MAX_RECEIVE_MESSAGE_LENGTH`     | `104857600`      | ≥ 0                       | B     | largest inbound message                                                                              | larger: `RESOURCE_EXHAUSTED`                 | `GrpcServerSettings` · `max_receive_message_lenght`     |
| `SERVER_GRPC_OPTIONS_MAX_SEND_MESSAGE_LENGTH`        | `104857600`      | ≥ 0                       | B     | largest outbound message                                                                             | larger: `RESOURCE_EXHAUSTED`                 | `GrpcServerSettings` · `max_send_message_length`        |
| `SERVER_GRPC_OPTIONS_MAX_PINGS_WITHOUT_DATA`         | `0`              | ≥ 0                       | pings | pings allowed without data; `0` = unlimited                                                          | —                                            | `GrpcServerSettings` · `max_pings_without_data`         |
| `SERVER_GRPC_OPTIONS_KEEPALIVE_PERMIT_WITHOUT_CALLS` | `true`           | —                         | bool  | keepalive pings on connections with no RPC                                                           | —                                            | `GrpcServerSettings` · `keepalive_permit_without_calls` |
| `SERVER_GRPC_VALIDATION_OFFLOAD_BYTES`               | `98304` (96 KiB) | ≥ 0                       | B     | request size above which `buf.validate` runs in a worker thread (async server)                       | —                                            | `GrpcServerSettings` · `validation_offload_bytes`       |

`ModuleServicerSettings` (`models/settings/server/servicer.py`, prefix `DIGITALKIN_MODULE_SERVICER_`).

| Variable                                     | Default | Bounds             | Unit    | Governs                                          | At the bound                                                                                     | Source                                       |
| -------------------------------------------- | ------- | ------------------ | ------- | ------------------------------------------------ | ------------------------------------------------------------------------------------------------ | -------------------------------------------- |
| `DIGITALKIN_MODULE_SERVICER_SETUP_CACHE_MAX` | `100`   | > 0 (not enforced) | entries | per-setup-version cache and per-setup tool cache | full: oldest entry evicted; `0` breaks both caches (`StopIteration` surfacing as `RuntimeError`) | `ModuleServicerSettings` · `setup_cache_max` |
| `DIGITALKIN_MODULE_SERVICER_SETUP_CACHE_TTL` | `600.0` | —                  | s       | age of a cached setup version                    | older: fetched again                                                                             | `ModuleServicerSettings` · `setup_cache_ttl` |

### Services-provider client

`ClientSettings` (`models/settings/client/client.py`, prefix `CLIENT_`, getter `get_client_settings()`). It composes `channel`, `grpc`, `retry` and `circuit_breaker`.

| Variable                    | Default | Bounds | Unit    | Governs                                                                                                           | At the bound                                                               | Source                                  |
| --------------------------- | ------- | ------ | ------- | ----------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------- | --------------------------------------- |
| `CLIENT_MAX_RETRIES`        | `2`     | ≥ 0    | retries | retries of a unary query on `UNAVAILABLE`, `INTERNAL`, `DEADLINE_EXCEEDED`, or of a stream before its first frame | after the last: `TransientServerError` (retryable status) or `ServerError` | `ClientSettings` · `max_retries`        |
| `CLIENT_BACKOFF_BASE_MS`    | `50.0`  | ≥ 0    | ms      | wait before retry *i*: base × 2^*i*                                                                               | —                                                                          | `ClientSettings` · `backoff_base_ms`    |
| `CLIENT_TIMEOUT`            | `30.0`  | ≥ 0    | s       | deadline of each attempt; a retry gets a fresh one, so one call can last about 3 × 30 s                           | `DEADLINE_EXCEEDED`, retried                                               | `ClientSettings` · `timeout`            |
| `CLIENT_UPLOAD_TIMEOUT`     | `300.0` | > 0    | s       | deadline of one `UploadFiles` call (up to 100 files), never resent                                                | first call: `FilesystemServiceError`; later call: its files counted failed | `ClientSettings` · `upload_timeout`     |
| `CLIENT_COST_FLUSH_TIMEOUT` | `10.0`  | ≥ 0    | s       | time `stop()` spends resending parked costs before `stream.end`, and `close()` after it                           | `[VALIDATE COST-FLUSH-BUDGET]`; the rest stays parked                      | `ClientSettings` · `cost_flush_timeout` |

`ClientChannelSettings` (`models/settings/client/channel.py`, prefix `CLIENT_CHANNEL_`, nested delimiter `__`).

| Variable                                                                  | Default    | Bounds               | Unit | Governs                                                                              | At the bound                                                                        | Source                                       |
| ------------------------------------------------------------------------- | ---------- | -------------------- | ---- | ------------------------------------------------------------------------------------ | ----------------------------------------------------------------------------------- | -------------------------------------------- |
| `CLIENT_CHANNEL_HOST`                                                     | `[::]`     | —                    | host | services provider (registry, storage, cost, …); in `.env.minimum`                    | —                                                                                   | `ClientChannelSettings` · `host`             |
| `CLIENT_CHANNEL_PORT`                                                     | `50051`    | 1–65535              | port | services-provider port; in `.env.minimum`                                            | outside: `ConfigurationError`                                                       | `ClientChannelSettings` · `port`             |
| `CLIENT_CHANNEL_COMMUNICATION_MODE`                                       | `async`    | `sync`, `async`      | —    | copied to `ClientConfig.mode`; SDK client channels are `grpc.aio` whatever its value | any value but `sync` is `async`                                                     | `BaseChannelSettings` · `communication_mode` |
| `CLIENT_CHANNEL_SECURITY`                                                 | `insecure` | `secure`, `insecure` | —    | TLS to the services provider                                                         | other value: `ConfigurationError` quoting it                                        | `BaseChannelSettings` · `security`           |
| `CLIENT_CHANNEL_MTLS`                                                     | `false`    | —                    | bool | present `client.key` and `client.crt`                                                | a missing file: `SecurityError` at startup                                          | `BaseChannelSettings` · `mtls`               |
| `CLIENT_CHANNEL_CREDENTIALS__KEY_PATH`, `__CERT_PATH`, `__ROOT_CERT_PATH` | unset      | existing files       | path | explicit client key, certificate and root CA                                         | used only when the root CA is set; a missing file: `SecurityError` "File not found" | `BaseChannelSettings` · `credentials`        |

`GrpcClientSettings` (`models/settings/client/grpc.py`, prefix `CLIENT_GRPC_`; channel options are read by alias).

| Variable                                             | Default     | Bounds                    | Unit | Governs                                                                                            | At the bound                                                              | Source                                                  |
| ---------------------------------------------------- | ----------- | ------------------------- | ---- | -------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------- | ------------------------------------------------------- |
| `CLIENT_GRPC_COMPRESSION`                            | `gzip`      | `none`, `gzip`, `deflate` | —    | request compression                                                                                | —                                                                         | `GrpcClientSettings` · `compression`                    |
| `CLIENT_GRPC_OPTIONS_KEEPALIVE_TIME`                 | `15000`     | ≥ 0                       | ms   | interval of client keepalive pings                                                                 | —                                                                         | `GrpcClientSettings` · `keepalive_time`                 |
| `CLIENT_GRPC_OPTIONS_KEEPALIVE_TIMEOUT`              | `5000`      | ≥ 0                       | ms   | wait for a ping ack                                                                                | no ack: connection closed                                                 | `GrpcClientSettings` · `keepalive_timeout`              |
| `CLIENT_GRPC_OPTIONS_MIN_PING_INTERVAL`              | `10000`     | ≥ 0                       | ms   | `grpc.http2.min_time_between_pings_ms`; keep ≥ the server's minimum                                | below it: GOAWAY `too_many_pings`                                         | `GrpcClientSettings` · `min_ping_interval`              |
| `CLIENT_GRPC_OPTIONS_MAX_RECEIVE_MESSAGE_LENGTH`     | `104857600` | ≥ 0                       | B    | largest inbound message                                                                            | larger: `RESOURCE_EXHAUSTED`                                              | `GrpcClientSettings` · `max_receive_message_length`     |
| `CLIENT_GRPC_OPTIONS_MAX_SEND_MESSAGE_LENGTH`        | `104857600` | ≥ 0                       | B    | largest outbound message                                                                           | larger: `RESOURCE_EXHAUSTED`                                              | `GrpcClientSettings` · `max_send_message_length`        |
| `CLIENT_GRPC_OPTIONS_KEEPALIVE_PERMIT_WITHOUT_CALLS` | `true`      | —                         | bool | ping connections with no RPC                                                                       | —                                                                         | `GrpcClientSettings` · `keepalive_permit_without_calls` |
| `CLIENT_GRPC_OPTIONS_DNS_RESOLUTION_MS`              | `500`       | ≥ 0                       | ms   | shortest interval between DNS re-resolutions                                                       | —                                                                         | `GrpcClientSettings` · `dns_resolution_ms`              |
| `CLIENT_GRPC_OPTIONS_INITIAL_RECONNECT_MS`           | `1000`      | ≥ 0                       | ms   | first reconnect backoff                                                                            | —                                                                         | `GrpcClientSettings` · `initial_reconnect_ms`           |
| `CLIENT_GRPC_OPTIONS_MAX_RECONNECT_MS`               | `10000`     | ≥ 0                       | ms   | largest reconnect backoff                                                                          | —                                                                         | `GrpcClientSettings` · `max_reconnect_ms`               |
| `CLIENT_GRPC_OPTIONS_MIN_RECONNECT_MS`               | `500`       | ≥ 0                       | ms   | smallest reconnect backoff                                                                         | —                                                                         | `GrpcClientSettings` · `min_reconnect_ms`               |
| `CLIENT_GRPC_OPTIONS_ENABLE_RETRIES`                 | `false`     | —                         | bool | gRPC C++ retry (layer A) on `UNAVAILABLE`, `RESOURCE_EXHAUSTED`, `DEADLINE_EXCEEDED`, process-wide | `true`: stacks under the Python retry loop, up to 5 × 3 attempts per call | `GrpcClientSettings` · `enable_retries`                 |

`GrpcClientRetrySettings` (`models/settings/client/grpc.py`, prefix `CLIENT_GRPC_RETRY_`): the layer A policy, inert while `CLIENT_GRPC_OPTIONS_ENABLE_RETRIES` is `false`.

| Variable                               | Default | Bounds | Unit     | Governs                           | At the bound | Source                                           |
| -------------------------------------- | ------- | ------ | -------- | --------------------------------- | ------------ | ------------------------------------------------ |
| `CLIENT_GRPC_RETRY_MAX_ATTEMPTS`       | `5`     | 1–10   | attempts | attempts, the first call included | —            | `GrpcClientRetrySettings` · `max_attempts`       |
| `CLIENT_GRPC_RETRY_INITIAL_BACKOFF`    | `0.1s`  | —      | duration | first backoff                     | —            | `GrpcClientRetrySettings` · `initial_backoff`    |
| `CLIENT_GRPC_RETRY_MAX_BACKOFF`        | `10s`   | —      | duration | largest backoff                   | —            | `GrpcClientRetrySettings` · `max_backoff`        |
| `CLIENT_GRPC_RETRY_BACKOFF_MULTIPLIER` | `2.0`   | ≥ 1.0  | factor   | backoff growth                    | —            | `GrpcClientRetrySettings` · `backoff_multiplier` |

`CircuitBreakerSettings` (`models/settings/client/circuit_breaker.py`, prefix `CLIENT_CIRCUIT_BREAKER_`).

| Variable                               | Default | Bounds                               | Unit  | Governs                                                                                                                                                | At the bound                                                                                                                    | Source                                     |
| -------------------------------------- | ------- | ------------------------------------ | ----- | ------------------------------------------------------------------------------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------ |
| `CLIENT_CIRCUIT_BREAKER_FAIL_MAX`      | `5`     | > 0, checked when a breaker is built | calls | consecutive failed calls (`UNAVAILABLE`, `INTERNAL`, `DEADLINE_EXCEEDED`, `UNKNOWN`, once per call after its retries) before a service's circuit opens | open: calls fail at once, `TransientServerError` (unary) or `ServerError` (streams); `≤ 0`: `ValueError` "fail_max must be > 0" | `CircuitBreakerSettings` · `fail_max`      |
| `CLIENT_CIRCUIT_BREAKER_RESET_TIMEOUT` | `30.0`  | > 0, checked when a breaker is built | s     | open time before one half-open probe                                                                                                                   | `≤ 0`: `ValueError`                                                                                                             | `CircuitBreakerSettings` · `reset_timeout` |

`CertificateSettings` (`models/settings/certificate.py`, prefix `CERTIFICATE_`).

| Variable                                    | Default         | Bounds | Unit      | Governs                                                                               | At the bound                               | Source                                                  |
| ------------------------------------------- | --------------- | ------ | --------- | ------------------------------------------------------------------------------------- | ------------------------------------------ | ------------------------------------------------------- |
| `CERTIFICATE_CERT_VOLUME`                   | `/certificates` | —      | directory | `server.key`, `server.crt` and `ca.crt` of the module server, read in secure mode     | a missing file: `SecurityError` at startup | `CertificateSettings` · `cert_volume`                   |
| `CERTIFICATE_SERVICES_PROVIDER_CERT_VOLUME` | `/certificates` | —      | directory | `ca.crt`, and under mTLS `client.key` and `client.crt`, to dial the services provider | a missing file: `SecurityError` at startup | `CertificateSettings` · `services_provider_cert_volume` |

### Module runtime

`ModuleSettings` (`models/settings/module.py`, prefix `DIGITALKIN_MODULE_`, getter `get_module_settings()`).

| Variable                                         | Default        | Bounds            | Unit    | Governs                                                                                                                                                                                                                                    | At the bound                                                      | Source                                            |
| ------------------------------------------------ | -------------- | ----------------- | ------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ----------------------------------------------------------------- | ------------------------------------------------- |
| `DIGITALKIN_MODULE_ID`                           | `""`           | —                 | id      | module identifier; empty falls back to the metadata `module_id`; in `.env.minimum`                                                                                                                                                         | —                                                                 | `ModuleSettings` · `id`                           |
| `SERVICE_MODE`                                   | `remote`       | `remote`, `local` | —       | gRPC strategies or in-process `Default*` stubs (deprecated, `DefaultGraph` and `DefaultIdentity` excepted: a `DeprecationWarning` when built); the `-d/--dev-mode` flag wins                                                               | —                                                                 | `ModuleSettings` · `services_mode`                |
| `DIGITALKIN_MODULE_TIMEZONE`                     | `Europe/Paris` | IANA name         | —       | timezone of session timestamps                                                                                                                                                                                                             | unknown name: every task's context fails at run time, not at boot | `ModuleSettings` · `timezone`                     |
| `DIGITALKIN_MODULE_TOOL_RESOLVE_TIMEOUT`         | `10.0`         | —                 | s       | per-tool resolution deadline                                                                                                                                                                                                               | past it: the tool is left out, logged                             | `ModuleSettings` · `tool_resolve_timeout`         |
| `DIGITALKIN_MODULE_FILE_HISTORY_FLUSH_THRESHOLD` | `10`           | —                 | entries | dirty file-history entries that trigger a flush                                                                                                                                                                                            | reached: flush, `[VALIDATE FILE-HISTORY-ENTRY-THRESHOLD]`         | `ModuleSettings` · `file_history_flush_threshold` |
| `DIGITALKIN_MODULE_HEARTBEAT_INTERVAL_S`         | `30.0`         | > 0               | s       | silence after which a run writes a liveness frame, from the start of `ModuleRunner.run` (setup, preload and slot wait included): `stream.heartbeat`, or an AG-UI `STATE_DELTA` once a run is open; keep it below the gateway idle timeouts | —                                                                 | `ModuleSettings` · `heartbeat_interval_s`         |

`ProfilingSettings` (`models/settings/profiling.py`, prefix `DIGITALKIN_`).

| Variable                        | Default      | Bounds                                       | Unit      | Governs                                                      | At the bound                                     | Source                                     |
| ------------------------------- | ------------ | -------------------------------------------- | --------- | ------------------------------------------------------------ | ------------------------------------------------ | ------------------------------------------ |
| `DIGITALKIN_PROFILER`           | `none`       | `none`, `pyinstrument`, `yappi`, `viztracer` | —         | per-task profiler                                            | any other value: no profiling                    | `ProfilingSettings` · `profiler`           |
| `DIGITALKIN_PROFILE_OUTPUT_DIR` | `./profiles` | —                                            | directory | profile output                                               | —                                                | `ProfilingSettings` · `profile_output_dir` |
| `DIGITALKIN_PROFILER_KEEP_N`    | `100`        | —                                            | files     | newest profile files kept                                    | older files deleted; `≤ 0` keeps all             | `ProfilingSettings` · `profiler_keep_n`    |
| `DIGITALKIN_UVLOOP`             | `false`      | —                                            | bool      | install the uvloop policy when the server module is imported | skipped silently without the `performance` extra | `ProfilingSettings` · `uvloop`             |

### Redis

`RedisPoolSettings` (`models/settings/redis.py`, prefix `DIGITALKIN_REDIS_`, getter `get_redis_settings().pool`). A module server runs two Redis clients, the module servicer's and the gateway's, each built from these values.

| Variable                                 | Default                    | Bounds | Unit         | Governs                                                                                                             | At the bound                                                                                                   | Source                                        |
| ---------------------------------------- | -------------------------- | ------ | ------------ | ------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------- | --------------------------------------------- |
| `DIGITALKIN_REDIS_URL`                   | `redis://localhost:6379/0` | —      | URL (secret) | Redis endpoint, passed to redis-py as is (`rediss://` for TLS); in `.env.minimum`                                   | explicitly empty: `RuntimeError` when the server is built; no answer at gateway start: `RedisUnreachableError` | `RedisPoolSettings` · `url`                   |
| `DIGITALKIN_REDIS_POOL_SIZE`             | `2000`                     | > 0    | connections  | connections of one client, halved between its default and blocking pools                                            | a full pool: "Too many connections", `stream.error` `REDIS_UNAVAILABLE`                                        | `RedisPoolSettings` · `pool_size`             |
| `DIGITALKIN_REDIS_POOL_SIZE_DEFAULT`     | `0`                        | —      | connections  | default pool (`XADD`, `EVAL`, pub/sub); `0` = `POOL_SIZE // 2`                                                      | not capped by `POOL_SIZE`; negative: redis-py `ValueError`                                                     | `RedisPoolSettings` · `pool_size_default`     |
| `DIGITALKIN_REDIS_POOL_SIZE_BLOCKING`    | `0`                        | —      | connections  | `XREAD` pool; `0` = `POOL_SIZE // 2`                                                                                | same                                                                                                           | `RedisPoolSettings` · `pool_size_blocking`    |
| `DIGITALKIN_REDIS_HEALTH_CHECK_TIMEOUT`  | `5.0`                      | —      | s            | PING of both pools at gateway start                                                                                 | no answer: `RedisUnreachableError`, the server does not start                                                  | `RedisPoolSettings` · `health_check_timeout`  |
| `DIGITALKIN_REDIS_HEALTH_CHECK_INTERVAL` | `15`                       | —      | s            | connection-level PING; `0` disables                                                                                 | —                                                                                                              | `RedisPoolSettings` · `health_check_interval` |
| `DIGITALKIN_REDIS_SOCKET_TIMEOUT`        | `15.0`                     | > 0    | s            | per-command read timeout, a client-side asyncio timer: keep it above the `XREAD` block and any tolerable loop stall | `TimeoutError` "Timeout reading from …", also on an event-loop stall                                           | `RedisPoolSettings` · `socket_timeout`        |
| `DIGITALKIN_REDIS_BLOCKING_READ_RETRIES` | `3`                        | ≥ 0    | retries      | retries of the `XREAD` pool on connection and timeout errors, backoff 0.01 → 0.5 s; the write pool never retries    | then the error surfaces                                                                                        | `RedisPoolSettings` · `blocking_read_retries` |

`RedisSettings` (`models/settings/redis.py`, prefix `DIGITALKIN_REDIS_`, getter `get_redis_settings()`). It composes `pool` and `signal`.

| Variable                      | Default  | Bounds | Unit | Governs                                                                                | At the bound                                                      | Source                         |
| ----------------------------- | -------- | ------ | ---- | -------------------------------------------------------------------------------------- | ----------------------------------------------------------------- | ------------------------------ |
| `DIGITALKIN_REDIS_IDEM_TTL`   | `3600`   | —      | s    | TTL of the `idem:{id}` claim, re-armed on every output; at EOS the post-EOS stream TTL | expired: the claim is gone and the `task_id` can be started again | `RedisSettings` · `idem_ttl`   |
| `DIGITALKIN_REDIS_OUTBOX_TTL` | `604800` | > 0    | s    | TTL of `outbox:cost` and `outbox:dead:cost`, from their last write                     | expired: the unconfirmed or refused costs are gone                | `RedisSettings` · `outbox_ttl` |

`RedisSignalSettings` (`models/settings/redis.py`, prefix `DIGITALKIN_SIGNAL_`).

| Variable                      | Default | Bounds | Unit  | Governs                                             | At the bound                                                                       | Source                              |
| ----------------------------- | ------- | ------ | ----- | --------------------------------------------------- | ---------------------------------------------------------------------------------- | ----------------------------------- |
| `DIGITALKIN_SIGNAL_MAX_TASKS` | `10000` | > 0    | tasks | tasks registered with the process's signal listener | one more: `RuntimeError`, caught; that task runs without cancel delivery (warning) | `RedisSignalSettings` · `max_tasks` |

### Gateway

`GatewaySettings` (`models/settings/gateway.py`, prefix `DIGITALKIN_GATEWAY_`, getter `get_gateway_settings()`). It composes `stream`, `queue`, `m2m` and `dial_reconnect`.

| Variable                                             | Default  | Bounds | Unit     | Governs                                                         | At the bound                                                                                       | Source                                                |
| ---------------------------------------------------- | -------- | ------ | -------- | --------------------------------------------------------------- | -------------------------------------------------------------------------------------------------- | ----------------------------------------------------- |
| `DIGITALKIN_GATEWAY_MAX_STREAMS`                     | `20000`  | > 0    | sessions | gateway sessions per process                                    | `StartStream` answers `accepted=false`, the claim is released                                      | `GatewaySettings` · `max_streams`                     |
| `DIGITALKIN_GATEWAY_DIAL_BACK_IDLE_TIMEOUT_S`        | `300.0`  | —      | s        | dial-back with no output, reset on every chunk                  | `DIAL_BACK_IDLE_TIMEOUT` + `stream.end`, the module is cancelled                                   | `GatewaySettings` · `dial_back_idle_timeout_s`        |
| `DIGITALKIN_GATEWAY_DIAL_BACK_MAX_LIFETIME_S`        | `3600.0` | —      | s        | gRPC deadline of one dial-back BiDi                             | the BiDi ends `DEADLINE_EXCEEDED` (`DIAL_BACK_RPC_ERROR` if no output had started), then a re-dial | `GatewaySettings` · `dial_back_max_lifetime_s`        |
| `DIGITALKIN_GATEWAY_DIAL_BACK_HANDSHAKE_TIMEOUT_S`   | `30.0`   | > 0    | s        | wait for the consumer's first reply                             | fresh dial: `DIAL_BACK_NO_QUERY`, claim released; resume: cut and re-dialed                        | `GatewaySettings` · `dial_back_handshake_timeout_s`   |
| `DIGITALKIN_GATEWAY_DIAL_BACK_SILENT_RESUME_REDIALS` | `1`      | ≥ 0    | re-dials | unanswered resumes re-dialed in a row                           | the next unanswered resume replays from seq 0                                                      | `GatewaySettings` · `dial_back_silent_resume_redials` |
| `DIGITALKIN_GATEWAY_DIAL_BACK_CLOSE_GRACE_S`         | `2.0`    | —      | s        | grace after the terminal `stream.end` before the BiDi is closed | closed                                                                                             | `GatewaySettings` · `dial_back_close_grace_s`         |

`GatewayStreamSettings` (`models/settings/gateway.py`, prefix `DIGITALKIN_GATEWAY_STREAM_`).

| Variable                                             | Default | Bounds          | Unit    | Governs                                                                               | At the bound                                          | Source                                               |
| ---------------------------------------------------- | ------- | --------------- | ------- | ------------------------------------------------------------------------------------- | ----------------------------------------------------- | ---------------------------------------------------- |
| `DIGITALKIN_GATEWAY_STREAM_REDIS_STREAM_TTL`         | `360`   | —               | s       | stream and `idem:{id}` TTL after EOS; keep ≥ the re-dial window                       | expired: a replay answers `NOT_FOUND`                 | `GatewayStreamSettings` · `redis_stream_ttl`         |
| `DIGITALKIN_GATEWAY_STREAM_REDIS_STREAM_INITIAL_TTL` | `600`   | —               | s       | stream TTL before EOS, re-armed on every output; also the `cancel:{id}` tombstone TTL | a task silent past it loses its stream                | `GatewayStreamSettings` · `redis_stream_initial_ttl` |
| `DIGITALKIN_GATEWAY_STREAM_REDIS_STREAM_MAXLEN`      | `1000`  | > 0             | entries | approximate trim on each output `XADD`                                                | oldest entries trimmed: a late reader sees a seq gap  | `GatewayStreamSettings` · `redis_stream_maxlen`      |
| `DIGITALKIN_GATEWAY_STREAM_STREAM_READ_BLOCK_MS`     | `50`    | > 0 in practice | ms      | `XREAD` block; keep below the socket timeout                                          | `0`: blocks indefinitely; negative: redis `DataError` | `GatewayStreamSettings` · `stream_read_block_ms`     |
| `DIGITALKIN_GATEWAY_STREAM_READ_IDLE_TIMEOUT_S`      | `300.0` | —               | s       | a `Stream` reader with no new entry                                                   | `STREAM_IDLE_TIMEOUT` + `stream.end`                  | `GatewayStreamSettings` · `read_idle_timeout_s`      |

`GatewayQueueSettings` (`models/settings/gateway.py`, prefix `DIGITALKIN_GATEWAY_QUEUE_`).

| Variable                                       | Default | Bounds | Unit | Governs                                                                          | At the bound                      | Source                                         |
| ---------------------------------------------- | ------- | ------ | ---- | -------------------------------------------------------------------------------- | --------------------------------- | ---------------------------------------------- |
| `DIGITALKIN_GATEWAY_QUEUE_TOOLKIT_CACHE_TTL_S` | `600.0` | —      | s    | TTL of the per-setup tool cache; a `TOOLS` invalidation flushes an entry at once | older: rebuilt on the next lookup | `GatewayQueueSettings` · `toolkit_cache_ttl_s` |

`GatewayDialReconnectSettings` (`models/settings/gateway.py`, prefix `DIGITALKIN_GATEWAY_DIAL_BACK_RECONNECT_`).

| Variable                                                | Default | Bounds | Unit | Governs                                                                                                                                | At the bound                                                                | Source                                            |
| ------------------------------------------------------- | ------- | ------ | ---- | -------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------- | ------------------------------------------------- |
| `DIGITALKIN_GATEWAY_DIAL_BACK_RECONNECT_WINDOW_S`       | `300.0` | —      | s    | time the gateway re-dials a lost consumer, from the first cut; a consumer that answers ends the outage; keep ≤ the post-EOS stream TTL | gives up: the task is cancelled unless a client `Stream` reader is attached | `GatewayDialReconnectSettings` · `window_s`       |
| `DIGITALKIN_GATEWAY_DIAL_BACK_RECONNECT_BACKOFF_BASE_S` | `3.0`   | —      | s    | lower bound of the re-dial delay, drawn uniformly                                                                                      | —                                                                           | `GatewayDialReconnectSettings` · `backoff_base_s` |
| `DIGITALKIN_GATEWAY_DIAL_BACK_RECONNECT_BACKOFF_MAX_S`  | `5.0`   | —      | s    | upper bound of the re-dial delay                                                                                                       | capped by the window's remaining time                                       | `GatewayDialReconnectSettings` · `backoff_max_s`  |

`GatewayM2MSettings` (`models/settings/gateway.py`, prefix `DIGITALKIN_M2M_`): outbound tool calls (`call_module`).

| Variable                                      | Default | Bounds                               | Unit     | Governs                                                                                      | At the bound                                                                                                                                                                | Source                                                |
| --------------------------------------------- | ------- | ------------------------------------ | -------- | -------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------- |
| `DIGITALKIN_M2M_CALL_TTL_S`                   | `300.0` | —                                    | s        | lease of a call, renewed by every output the caller reads                                    | lapsed: the sweeper ends the call and counts a breaker failure; the caller's next read raises `RuntimeError` "reaped past its TTL before stream.end" and cancels the target | `GatewayM2MSettings` · `call_ttl_s`                   |
| `DIGITALKIN_M2M_CALL_SWEEPER_INTERVAL_S`      | `30.0`  | —                                    | s        | sweep period                                                                                 | —                                                                                                                                                                           | `GatewayM2MSettings` · `call_sweeper_interval_s`      |
| `DIGITALKIN_M2M_CALL_TIMEOUT_S`               | `120.0` | —                                    | s        | per-output deadline; also how long a full output queue holds the producer                    | `M2MCallTimeout`, the target is cancelled; full queue: the output is dropped, `[VALIDATE M2M-DROP-BY-SIZE]`                                                                 | `GatewayM2MSettings` · `call_timeout_s`               |
| `DIGITALKIN_M2M_CALL_RESUME_GRACE_S`          | `10.0`  | ≥ 0                                  | s        | wait for the target's `stream.resume` after a cut dial-back; keep below `CALL_TIMEOUT_S`     | `RuntimeError` "cut and not resumed before stream.end", the target is cancelled                                                                                             | `GatewayM2MSettings` · `call_resume_grace_s`          |
| `DIGITALKIN_M2M_CALL_MAX_CONCURRENT`          | `200`   | > 0                                  | calls    | in-flight outbound calls per process                                                         | waits `CALL_ACQUIRE_TIMEOUT_S`                                                                                                                                              | `GatewayM2MSettings` · `call_max_concurrent`          |
| `DIGITALKIN_M2M_CALL_ACQUIRE_TIMEOUT_S`       | `30.0`  | —                                    | s        | wait for a call slot                                                                         | `M2MAtCapacityError`                                                                                                                                                        | `GatewayM2MSettings` · `call_acquire_timeout_s`       |
| `DIGITALKIN_M2M_CALL_BREAKER_FAIL_MAX`        | `5`     | > 0, checked when a breaker is built | failures | consecutive failures per target `host:port` before its breaker opens; 256 targets kept (LRU) | `M2MTargetUnavailable` "circuit breaker open for {host:port}"                                                                                                               | `GatewayM2MSettings` · `call_breaker_fail_max`        |
| `DIGITALKIN_M2M_CALL_BREAKER_RESET_TIMEOUT_S` | `30.0`  | > 0, checked when a breaker is built | s        | open time before a half-open probe                                                           | —                                                                                                                                                                           | `GatewayM2MSettings` · `call_breaker_reset_timeout_s` |
| `DIGITALKIN_M2M_CALL_CANCEL_SIGNAL_TIMEOUT_S` | `2.0`   | —                                    | s        | best-effort cancel `SendSignal` when `call_module` is cancelled                              | —                                                                                                                                                                           | `GatewayM2MSettings` · `call_cancel_signal_timeout_s` |
| `DIGITALKIN_M2M_CALL_ASSOCIATE_TIMEOUT_S`     | `5.0`   | —                                    | s        | per-attempt deadline of the backend `AssociateTask` mint                                     | `TransientServerError` or `ServerError`, no call started                                                                                                                    | `GatewayM2MSettings` · `call_associate_timeout_s`     |
| `DIGITALKIN_M2M_CALL_QUEUE_MAXSIZE`           | `1024`  | > 0                                  | items    | output queue of one call                                                                     | the producer waits up to `CALL_TIMEOUT_S`, then drops the item                                                                                                              | `GatewayM2MSettings` · `call_queue_maxsize`           |

### Task and job managers

`TaskManagerSettings` (`models/settings/task_manager.py`, prefix `DIGITALKIN_TASK_MANAGER_`).

| Variable                                       | Default | Bounds                               | Unit  | Governs                                                                     | At the bound                                                                    | Source                                         |
| ---------------------------------------------- | ------- | ------------------------------------ | ----- | --------------------------------------------------------------------------- | ------------------------------------------------------------------------------- | ---------------------------------------------- |
| `DIGITALKIN_TASK_MANAGER_MAX_CONCURRENT_TASKS` | `500`   | > 0                                  | tasks | execution slots                                                             | full: admitted tasks queue                                                      | `TaskManagerSettings` · `max_concurrent_tasks` |
| `DIGITALKIN_TASK_MANAGER_MAX_QUEUED_TASKS`     | `5000`  | ≥ 0 (a negative total: `ValueError`) | tasks | admitted tasks waiting for a slot; `0` disables the queue                   | full: admission waits                                                           | `TaskManagerSettings` · `max_queued_tasks`     |
| `DIGITALKIN_TASK_MANAGER_ADMISSION_TIMEOUT`    | `5.0`   | —                                    | s     | wait for admission when running + queued is full                            | `RuntimeError` "System at full capacity": `stream.error` `MODULE_RUNTIME_ERROR` | `TaskManagerSettings` · `admission_timeout`    |
| `DIGITALKIN_TASK_MANAGER_QUEUE_SLOT_TIMEOUT`   | `600.0` | —                                    | s     | wait of an admitted task for a slot; keep ≥ (queue / slots) × task duration | `RuntimeError`: `MODULE_RUNTIME_ERROR`                                          | `TaskManagerSettings` · `queue_slot_timeout`   |
| `DIGITALKIN_TASK_MANAGER_TASK_WAIT_TIMEOUT`    | `30.0`  | —                                    | s     | wait for a slot when `MAX_QUEUED_TASKS` is `0`                              | `RuntimeError`: `MODULE_RUNTIME_ERROR`                                          | `TaskManagerSettings` · `task_wait_timeout`    |

`JobManagerSettings` (`models/settings/task_manager.py`, prefix `DIGITALKIN_JOB_MANAGER_`).

| Variable                                      | Default | Bounds | Unit | Governs                             | At the bound                                                         | Source                                        |
| --------------------------------------------- | ------- | ------ | ---- | ----------------------------------- | -------------------------------------------------------------------- | --------------------------------------------- |
| `DIGITALKIN_JOB_MANAGER_CONFIG_SETUP_TIMEOUT` | `30.0`  | —      | s    | `ConfigSetupModule` answer deadline | the answer is `DEADLINE_EXCEEDED`, `[VALIDATE CONFIG-SETUP-TIMEOUT]` | `JobManagerSettings` · `config_setup_timeout` |

### Logging

`LoggingSettings` (`models/settings/log.py`, prefix `DIGITALKIN_LOG_`). The logger reads it once, when `digitalkin.logger` is imported: a later change has no effect.

| Variable                    | Default | Bounds             | Unit | Governs                                                                                  | At the bound                                        | Source                                     |
| --------------------------- | ------- | ------------------ | ---- | ---------------------------------------------------------------------------------------- | --------------------------------------------------- | ------------------------------------------ |
| `DIGITALKIN_LOG_LEVEL`      | `INFO`  | level name         | —    | console level                                                                            | unknown name: `INFO`                                | `LoggingSettings` · `level`                |
| `DIGITALKIN_LOG_FILE_LEVEL` | `DEBUG` | level name         | —    | file handler level                                                                       | unknown name: `DEBUG`                               | `LoggingSettings` · `file_level`           |
| `DIGITALKIN_LOG_DIR`        | `""`    | existing directory | —    | enables the rotating plain-JSON file log, 10 MiB × 5 backups                             | empty or missing directory: no file log, silently   | `LoggingSettings` · `dir`                  |
| `DIGITALKIN_LOG_FILE`       | `""`    | —                  | path | file path, read only when `DIGITALKIN_LOG_DIR` is set; empty = `<dir>/<logger name>.log` | alone: enables nothing                              | `LoggingSettings` · `file`                 |
| `RAILWAY_SERVICE_NAME`      | unset   | any                | —    | production log format (unprefixed alias)                                                 | set, to any value even empty: compact one-line JSON | `LoggingSettings` · `railway_service_name` |

### Registry, AG-UI and the services_manager toolkit

`RegistrySettings` (`models/settings/registry.py`, prefix `DIGITALKIN_REGISTRY_`).

| Variable                               | Default | Bounds | Unit | Governs                                             | At the bound                        | Source                                  |
| -------------------------------------- | ------- | ------ | ---- | --------------------------------------------------- | ----------------------------------- | --------------------------------------- |
| `DIGITALKIN_REGISTRY_SEARCH_TIMEOUT_S` | `10.0`  | —      | s    | per-call deadline of agent-facing registry searches | the error is logged "(deadline …s)" | `RegistrySettings` · `search_timeout_s` |

`KnowledgeSettings` (`models/settings/knowledge.py`, prefix `DIGITALKIN_KNOWLEDGE_`).

| Variable                                | Default | Bounds | Unit      | Governs                                                                                                                | At the bound                                                                          | Source                                   |
| --------------------------------------- | ------- | ------ | --------- | ---------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------- | ---------------------------------------- |
| `DIGITALKIN_KNOWLEDGE_SEARCH_TIMEOUT_S` | `10.0`  | > 0    | s         | deadline of a knowledge search, retries included                                                                       | `KnowledgeServiceError`; the agent reads that the knowledge base could not be reached | `KnowledgeSettings` · `search_timeout_s` |
| `DIGITALKIN_KNOWLEDGE_TOOLS_TIMEOUT_S`  | `10.0`  | > 0    | s         | deadline for reading a connection's stored tools, retries included; read before every run that restores the connection | the connection is not restored this turn, warning                                     | `KnowledgeSettings` · `tools_timeout_s`  |
| `DIGITALKIN_KNOWLEDGE_CALL_TIMEOUT_S`   | `90.0`  | > 0    | s         | deadline of one connection tool call, sent once; keep above the back's 60 s                                            | the agent reads that the tool may have run                                            | `KnowledgeSettings` · `call_timeout_s`   |
| `DIGITALKIN_KNOWLEDGE_DEFAULT_LIMIT`    | `10`    | ≥ 1    | documents | documents returned when a search names no limit                                                                        | capped at 50                                                                          | `KnowledgeSettings` · `default_limit`    |

`AgUiSettings` (`models/settings/agui.py`, prefix `DIGITALKIN_AGUI_`).

| Variable                                       | Default                           | Bounds | Unit    | Governs                                                                      | At the bound                         | Source                                          |
| ---------------------------------------------- | --------------------------------- | ------ | ------- | ---------------------------------------------------------------------------- | ------------------------------------ | ----------------------------------------------- |
| `DIGITALKIN_AGUI_MAX_SOURCES`                  | `50`                              | > 0    | sources | sources kept per run in the sources activity                                 | a source over it is dropped, warning | `AgUiSettings` · `max_sources`                  |
| `DIGITALKIN_AGUI_MAX_SOURCE_TITLE_CHARS`       | `300`                             | > 0    | chars   | kept length of a source title                                                | cut, logged                          | `AgUiSettings` · `max_source_title_chars`       |
| `DIGITALKIN_AGUI_MAX_SOURCE_DESCRIPTION_CHARS` | `1000`                            | > 0    | chars   | kept length of a source description                                          | cut, logged                          | `AgUiSettings` · `max_source_description_chars` |
| `DIGITALKIN_AGUI_MAX_INLINE_B64_CHARS`         | `13981016` (about 10 MiB decoded) | > 0    | chars   | largest base64 inline image accepted in a run input, checked before decoding | larger: the image is not decoded     | `AgUiSettings` · `max_inline_b64_chars`         |
| `DIGITALKIN_AGUI_MISSION_TITLE_ATTEMPTS`       | `3`                               | > 0    | runs    | runs that may try to title a mission                                         | after the last: a null title         | `AgUiSettings` · `mission_title_attempts`       |
| `DIGITALKIN_AGUI_MISSION_TITLE_TIMEOUT`        | `15.0`                            | > 0    | s       | time the `mission_title` hook may take                                       | counts as one failed attempt         | `AgUiSettings` · `mission_title_timeout`        |

`ServicesManagerSettings` (`models/settings/services_manager.py`, prefix `DIGITALKIN_SERVICES_MANAGER_`).

| Variable                                          | Default | Bounds | Unit       | Governs                                                        | At the bound                                                      | Source                                            |
| ------------------------------------------------- | ------- | ------ | ---------- | -------------------------------------------------------------- | ----------------------------------------------------------------- | ------------------------------------------------- |
| `DIGITALKIN_SERVICES_MANAGER_STRUCTURE_MAX_CHARS` | `20000` | > 0    | JSON chars | largest structure map returned whole, and its page budget      | larger: `ValueError` "too large to return with get", a tool error | `ServicesManagerSettings` · `structure_max_chars` |
| `DIGITALKIN_SERVICES_MANAGER_LOAD_PAGE_CHARS`     | `20000` | > 0    | JSON chars | largest configuration part returned whole, and its page budget | larger: paged                                                     | `ServicesManagerSettings` · `load_page_chars`     |
| `DIGITALKIN_SERVICES_MANAGER_TEXT_OVERLAP_CHARS`  | `500`   | ≥ 0    | chars      | characters a text page shares with the next                    | capped to a quarter page                                          | `ServicesManagerSettings` · `text_overlap_chars`  |
| `DIGITALKIN_SERVICES_MANAGER_WRITER_CONCURRENCY`  | `4`     | > 0    | sections   | sections a `generate` call writes in parallel                  | —                                                                 | `ServicesManagerSettings` · `writer_concurrency`  |

### Community adapters

These three classes are not in `.env.exemple` or `.env.minimum`. A module that uses them adds their module to its own template command (`--package digitalkin.community.litellm.settings`, and so on; see [In a module](#in-a-module)).

`LiteLLMSettings` (`community/litellm/settings.py`, prefix `LITELLM_`, `litellm` extra).

| Variable                   | Default | Bounds           | Unit   | Governs                                                                                  | At the bound                                                           | Source                                 |
| -------------------------- | ------- | ---------------- | ------ | ---------------------------------------------------------------------------------------- | ---------------------------------------------------------------------- | -------------------------------------- |
| `LITELLM_BASE_URL`         | `""`    | —                | URL    | LiteLLM proxy base URL; marked `env_required`                                            | empty: reported by a module's `EnvManager.unset_required()` boot check | `LiteLLMSettings` · `base_url`         |
| `LITELLM_API_KEY`          | `""`    | —                | secret | bearer token for the proxy; marked `env_required`                                        | same                                                                   | `LiteLLMSettings` · `api_key`          |
| `LITELLM_PROMPT_CACHE_TTL` | `""`    | `""`, `5m`, `1h` | —      | Anthropic prompt-cache TTL on the cache markers; empty sends none (the provider's 5 min) | —                                                                      | `LiteLLMSettings` · `prompt_cache_ttl` |

`LangfuseSettings` (`community/langfuse/settings.py`, prefix `LANGFUSE_`, `langfuse` extra).

| Variable               | Default                      | Bounds | Unit   | Governs                                                       | At the bound                                                                                                    | Source                             |
| ---------------------- | ---------------------------- | ------ | ------ | ------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------- | ---------------------------------- |
| `LANGFUSE_PUBLIC_KEY`  | `""`                         | —      | —      | Langfuse public key                                           | either key empty at the first `LangfuseTracing.init_tracer_provider()`: tracing off for the life of the process | `LangfuseSettings` · `public_key`  |
| `LANGFUSE_SECRET_KEY`  | `""`                         | —      | secret | Langfuse secret key                                           | same                                                                                                            | `LangfuseSettings` · `secret_key`  |
| `LANGFUSE_BASE_URL`    | `https://cloud.langfuse.com` | —      | URL    | instance; traces go to `{base_url}/api/public/otel/v1/traces` | —                                                                                                               | `LangfuseSettings` · `base_url`    |
| `LANGFUSE_ENVIRONMENT` | `development`                | —      | —      | tag `env:<value>` and metadata `env` on every trace           | —                                                                                                               | `LangfuseSettings` · `environment` |

`CompactionSettings` (`community/agno/compaction.py`, prefix `DIGITALKIN_COMPACTION_`, `agno` extra).

| Variable                                 | Default            | Bounds   | Unit  | Governs                                                                                                                      | At the bound                                                                              | Source                                    |
| ---------------------------------------- | ------------------ | -------- | ----- | ---------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------- | ----------------------------------------- |
| `DIGITALKIN_COMPACTION_ENABLED`          | `true`             | —        | bool  | fold the replayed history into a summary at the token threshold                                                              | `false`: agno replays the history as configured                                           | `CompactionSettings` · `enabled`          |
| `DIGITALKIN_COMPACTION_WINDOW_RATIO`     | `0.9`              | > 0, ≤ 1 | ratio | share of the model's input budget (context window − max output) that triggers a fold, unless the setup picks a `ContextSize` | reached: the history is folded before the request; unknown window: 200000-token threshold | `CompactionSettings` · `window_ratio`     |
| `DIGITALKIN_COMPACTION_UNCOMPACTED_RUNS` | `5`                | ≥ 0      | runs  | recent runs kept verbatim after a fold                                                                                       | older runs folded                                                                         | `CompactionSettings` · `uncompacted_runs` |
| `DIGITALKIN_COMPACTION_SUMMARY_MODEL`    | `claude-haiku-5.5` | —        | model | LiteLLM proxy model that writes the summaries; empty uses the agent's model                                                  | not served: warning, the agent's own model summarizes                                     | `CompactionSettings` · `summary_model`    |

## Adding variables to a module

A module declares its own variables in `src/<package>/env.py`: one settings class per concern, and a subclass of `EnvManager` that exposes them. The subclass inherits `services_mode()`, `client_config()` and the certificate resolution, and shares the SDK's cached `ClientConfig` instead of building a second one.

```python
"""Environment-driven configuration for the module."""

from typing import ClassVar

from digitalkin.utils.env_manager import EnvManager
from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class ProxySettings(BaseSettings):
    """LLM proxy endpoint and bearer token."""

    model_config = SettingsConfigDict(env_prefix="MYPROXY_", case_sensitive=False)

    base_url: str = Field(default="https://proxy.example.com/", description="LLM proxy base URL.")
    api_key: SecretStr = Field(
        default=SecretStr(""),
        description="Bearer token for the LLM proxy.",
        json_schema_extra={"env_required": True, "env_example": "sk-xxxx"},
    )


class MyModuleEnvManager(EnvManager):
    """SDK ``EnvManager`` extended with the module's own variables."""

    _proxy: ClassVar[ProxySettings | None] = None

    @classmethod
    def proxy(cls) -> ProxySettings:
        """Process-wide ``ProxySettings`` singleton.

        Returns:
            The shared ``ProxySettings`` instance.
        """
        if cls._proxy is None:
            cls._proxy = ProxySettings()
        return cls._proxy

    @classmethod
    def missing_required(cls) -> list[str]:
        """Required variables the environment leaves empty.

        Returns:
            The missing variable names, empty when the module can boot.
        """
        return cls.unset_required(cls.proxy())

    @classmethod
    def reset(cls) -> None:
        """Drop every cached setting. Tests call this after mutating env."""
        super().reset()
        cls._proxy = None
```

### Reading a variable

Read through the manager at the point of use, never at import time:

```python
token = MyModuleEnvManager.proxy().api_key.get_secret_value()
```

Inside a pydantic `Field`, keep the lambda. Inlining the call would read the environment once, when the class is defined:

```python
base_url: str = Field(default_factory=lambda: MyModuleEnvManager.proxy().base_url)
```

### Refusing to boot without the required variables

`unset_required()` reports every field marked `env_required` whose value is empty, descending into composed settings (`ServerSettings.channel`) under their own prefix, as the template renders them. The same marker selects the variables of the minimum template, so the boot check and `.env.minimum` cannot disagree. Check it in the entry point, before building the server:

```python
missing = MyModuleEnvManager.missing_required()
if missing:
    msg = f"Required environment variable(s) not set: {', '.join(missing)}"
    raise OSError(msg)
module_server = ModuleServer(MyModule)
```

A secret that must be set defaults to empty and carries an `env_example` placeholder. A non-empty default such as `"modules:xxxx"` would satisfy the check, and the module would run with the placeholder.

### Testing

Settings are cached per process. Reset them around every test so a `monkeypatch.setenv` in one test never leaks into the next:

```python
@pytest.fixture(autouse=True)
def _reset_env_manager():
    MyModuleEnvManager.reset()
    yield
    MyModuleEnvManager.reset()
```

## Field markers

The generator and `unset_required()` read three markers from `json_schema_extra`:

| Marker                       | Effect                                                                                                                                               |
| ---------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------- |
| `{"env_required": True}`     | listed in the minimum template; reported by `unset_required()` when empty                                                                            |
| `{"env_example": "sk-xxxx"}` | shown in the templates instead of the runtime default                                                                                                |
| `{"env_example": ""}`        | rendered commented out: for defaults computed on the running machine, such as `os.cpu_count() * 200`, which must not be frozen into a committed file |

A variable with no default and no marker is rendered commented out, so copying a template never feeds an empty string to a typed field.

A default with whitespace, `#`, `$` or a quote is quoted so `sh`, Compose and python-dotenv read it literally. One that holds a single quote or a backslash pair next to a `$` or a backtick has no such quoting (`sh` expands inside the double quotes python-dotenv needs): it is rendered commented out, with a note, and the field's default applies.

Classes are listed by declaring module, then alphabetically within a module, not in declaration order (source: `utils/env_template.py` · `EnvTemplate`).

## Generating the templates

`digitalkin.utils.env_template` renders a `.env` template from every `BaseSettings` class of the packages or modules it is given:

```bash
python -m digitalkin.utils.env_template --package digitalkin.models.settings --output .env.exemple
python -m digitalkin.utils.env_template --package digitalkin.models.settings --minimum --output .env.minimum
```

`--check` compares instead of writing, and exits 1 when the file is out of date. The SDK wires it four ways:

| Where                              | What                                                                                                                                                                      |
| ---------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `task env-template`                | regenerates both files                                                                                                                                                    |
| pre-commit hook `env-template`     | regenerates **and stages** both files on every commit (`always_run`: the templates also render enums defined outside `models/settings/`), so they ship in the same commit |
| pre-push hook `env-template-check` | runs `task env-template-check` and refuses to push stale templates, for commits made with `--no-verify` or from a clone without hooks                                     |
| CI, lint job                       | `task env-template-check` fails the build when a template is stale                                                                                                        |

Never edit the generated files by hand: the next run overwrites the change.

### In a module

Pass the SDK package and the module's `env.py`, plus the community settings the module uses. Module templates include the SDK variables, so one file documents the whole deployment:

```yaml
# taskfile.yaml
env-template:
  cmds:
    - uv run python -m digitalkin.utils.env_template --package digitalkin.models.settings --package digitalkin.community.litellm.settings --package my_module.env --output .env.example
    - uv run python -m digitalkin.utils.env_template --package digitalkin.models.settings --package digitalkin.community.litellm.settings --package my_module.env --minimum --output .env.minimum
```

```yaml
# .pre-commit-config.yaml
- repo: local
  hooks:
    - id: env-template
      name: env-template
      entry: bash -c 'uv run task env-template && git add -- .env.example .env.minimum'
      language: system
      pass_filenames: false
      always_run: true
```

Run the hook on every commit, as the SDK does: a new SDK release adds variables without touching the module's `env.py`. Run `task env-template-check` in the module's CI too.

The generator imports the module package, so the package must be installed in the module's virtual environment, or the generator fails with `ModuleNotFoundError`:

- `pyproject.toml` needs a `[build-system]` table, so uv installs the project itself.
- When the dev tools live in an extra, sync with `uv sync --extra dev`: a plain `uv sync` removes the packages outside the resolved set (`--inexact` keeps them), pre-commit and pytest included.

## Adding a variable to the SDK

### Does it belong in the SDK?

Add it to the SDK when it configures SDK machinery that every module runs: the server, the gRPC clients, Redis, the gateway, the task and job managers, logging. Keep it in the module's `env.py` when only one module reads it, or when it configures a provider the module calls (an LLM proxy, a vector store, a tracing backend).

### Steps

1. **Pick the settings class** for the component from the [reference](#reference). Add a new class in `src/digitalkin/models/settings/` only for a new component, with a scoped `env_prefix` (`DIGITALKIN_<SCOPE>_`).

1. **Declare the field** with a keyword default, its bounds and a description; the description becomes the template comment:

   ```python
   stream_batch_size: int = Field(default=50, gt=0, description="Entries per stream read.")
   ```

Write `Field(default=...)`. With a positional default, mypy (through pydantic's `dataclass_transform`, no plugin configured) treats the field as required in the synthesized `__init__`.

1. **Expose a new class** through a cached getter, or compose it into its parent settings class (as `ServerSettings.channel` does):

   ```python
   @lru_cache(maxsize=1)
   def get_stream_settings() -> StreamSettings:
       return StreamSettings()
   ```

Register the getter in `_SETTINGS_FACTORIES` in `tests/conftest.py`, so its cache is cleared before each test.

1. **Read it at the point of use**, `get_stream_settings().stream_batch_size`, never in a module-level constant.
1. **Regenerate the templates** with `task env-template`. The pre-commit hook does it on every commit.

### Special cases

| Situation                       | Pattern                                                                                                                                        | Example                                                                                                          |
| ------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------- |
| unprefixed or historical name   | `validation_alias="NAME"`                                                                                                                      | `ModuleSettings.services_mode` → `SERVICE_MODE`; `LoggingSettings.railway_service_name` → `RAILWAY_SERVICE_NAME` |
| name built at runtime           | pass `_env_prefix` from `__init__`; the generator skips a field whose class has no `env_prefix` and that has no alias, so no template lists it | none in the SDK today (`utils/env_template.py`)                                                                  |
| secret                          | `SecretStr`, rendered in clear only in the templates                                                                                           | `RedisPoolSettings.url`                                                                                          |
| list, dict, tuple, nested model | the template writes the default as JSON, as pydantic-settings parses it                                                                        | `X_TAGS='["a","b"]'`                                                                                             |
| multi-line description          | every line is a comment in the template                                                                                                        | any `Field(description="a\nb")`                                                                                  |
| default computed on the machine | `json_schema_extra={"env_example": ""}`                                                                                                        | `ServerSettings.max_concurrent_rpcs`                                                                             |
| nested model                    | `env_nested_delimiter="__"` on the class                                                                                                       | `SERVER_CHANNEL_CREDENTIALS__KEY_PATH`                                                                           |
| gRPC channel option             | field with an `alias`, added to the `options` property                                                                                         | `SERVER_GRPC_OPTIONS_KEEPALIVE_TIME`                                                                             |

Renaming or removing a variable breaks every deployment that sets it: commit it as `feat!:` or `fix!:`.

## Pitfalls

- **Unknown variables are ignored silently.** pydantic-settings reads declared fields only: a misspelt variable changes nothing and raises nothing. The generated template is the reference for exact names.
- **A composed field also takes JSON.** `DIGITALKIN_REDIS_SIGNAL='{"max_tasks": 5}'` replaces the whole `RedisSignalSettings` through its parent.
- **Declare only what your code reads.** A declared field that nothing consumes is dead configuration: it documents a knob that does nothing.
- **Settings are cached.** A test that changes the environment must clear the cache: the conftest fixture and `EnvManager.reset()` do it. The logger reads `LoggingSettings` once, at import.
