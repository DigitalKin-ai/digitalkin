# Operations

Deploy, secure, size and tune a module process. Every variable here is a pydantic-settings field; [environment_variables.md](environment_variables.md) lists them all with bounds and sources, and [limits.md](limits.md) lists every limit and refusal by component. Paths are relative to `src/digitalkin/`.

## Deployment checklist

| Item | Requirement | Source |
|---|---|---|
| Minimum env | `.env.minimum`: `CLIENT_CHANNEL_HOST`, `CLIENT_CHANNEL_PORT` (services provider), `DIGITALKIN_MODULE_ID`, `DIGITALKIN_REDIS_URL`, `SERVER_CHANNEL_ADVERTISE_HOST`. A module that uses `digitalkin.community.litellm` also needs `LITELLM_BASE_URL` and `LITELLM_API_KEY`, which no SDK template lists. | `utils/env_template.py` · `EnvTemplate` |
| Redis | Mandatory in both service modes. An explicitly empty `DIGITALKIN_REDIS_URL` raises `RuntimeError` when the server is built. Unset, it defaults to `redis://localhost:6379/0`. At start the gateway PINGs both pools within `DIGITALKIN_REDIS_HEALTH_CHECK_TIMEOUT` (5 s) and refuses to start (`RedisUnreachableError`) when Redis does not answer. | `grpc_servers/module_server.py` · `ModuleServer._register_gateway_servicer`; `grpc_servers/gateway_servicer.py` · `GatewayServicer.start` |
| Redis topology | One endpoint, passed to redis-py as is. Redis Cluster is not supported: the gateway's Lua scripts (`SendSignal`, the `stream.error` writer) touch several keys of one task (`idem:`, `cancel:`, `task:{id}:stream`) that a Cluster places on different slots (`CROSSSLOT`). Every task depends on Redis: run it highly available behind one stable address. | `GatewayServicer.SendSignal`, `GatewayServicer._emit_fatal_to_redis` |
| Advertise host | `SERVER_CHANNEL_ADVERTISE_HOST` is the address sent to the registry and given to targets as the dial-back address of this module's tool calls. Unset, it falls back to `SERVER_CHANNEL_HOST` (`[::]`), a wildcard no peer can dial. Always set it; set `SERVER_CHANNEL_ADVERTISE_PORT` too when a NAT or tunnel changes the port. | `models/settings/server/channel.py` · `ServerChannelSettings.advertise_address` |
| Bind | `SERVER_CHANNEL_HOST` / `SERVER_CHANNEL_PORT`, default `[::]:50055`. | `ServerChannelSettings` |
| Service mode | `SERVICE_MODE=remote` (default) uses the gRPC strategies against the services provider; `local` uses the in-process `Default*` stubs, deprecated except `DefaultGraph` and `DefaultIdentity` (a `DeprecationWarning` when built). The `-d/--dev-mode` flag wins over the variable. | `utils/env_manager.py` · `EnvManager.services_mode` |
| TLS | `SERVER_CHANNEL_SECURITY` / `CLIENT_CHANNEL_SECURITY` = `secure` or `insecure` (default). Any other value refuses to start. Mutual TLS: `*_CHANNEL_MTLS=true`. | `models/settings/utils/channel.py` · `BaseChannelSettings` |
| Certificates | Server: explicit `SERVER_CHANNEL_CREDENTIALS__KEY_PATH` and `__CERT_PATH` are used only when both are set; otherwise `server.key`, `server.crt` (and `ca.crt` under mTLS) are read from `CERTIFICATE_CERT_VOLUME`. Client: explicit `CLIENT_CHANNEL_CREDENTIALS__*` paths are used only when `__ROOT_CERT_PATH` is set; otherwise `ca.crt` (and `client.key`, `client.crt` under mTLS) are read from `CERTIFICATE_SERVICES_PROVIDER_CERT_VOLUME`. Both volumes default to `/certificates`. A missing file raises `SecurityError` at startup. | `EnvManager.client_config`, `EnvManager.server_credentials`; `models/settings/certificate.py` · `CertificateSettings` |
| Server mode | Keep `SERVER_CHANNEL_COMMUNICATION_MODE=async` (default). `sync` drops the `buf.validate` request checks and the request-ID interceptor. | `ModuleServer.__init__`; `grpc_servers/_base_server.py` · `BaseServer._create_server` |
| Event loop | `DIGITALKIN_UVLOOP=true` installs the uvloop policy when the server module is imported. Without the `performance` extra it is skipped silently. | `grpc_servers/_base_server.py` (module import) |
| Shutdown | The SDK installs no `SIGTERM` handler: call `ModuleServer.stop_async(grace)` from the entry point, and give the orchestrator a termination grace of at least `grace` + 30 s ([Shutdown](#shutdown)). | `ModuleServer.stop_async` |

## Security posture

The gateway leaves caller authentication to the network. Each line states what the SDK does and what the deployment must provide.

| The SDK | The deployment must | Source |
|---|---|---|
| Authenticates no caller: `StartStream`, `Stream` and `SendSignal` serve any client that reaches the port. | Expose the module port only on a private network, to the backend and the consumers that call it, or require client certificates: `SERVER_CHANNEL_SECURITY=secure` with `SERVER_CHANNEL_MTLS=true`. | `grpc_servers/gateway_servicer.py` · `GatewayServicer` |
| `Stream` replays any task whose `task_id` the caller knows; it checks no owner. | Treat a `task_id` as readable by anyone who can reach the port. | `GatewayServicer.Stream` |
| `SendSignal(invalidate)` is accepted from any caller and fans out to every replica through `signal_ch:_global_`. A cancel is checked against the task's mission only when the caller sends `x-mission-id`; without it, the cancel is accepted and logged. | Keep `SendSignal` behind the same isolation. | `GatewayServicer.SendSignal` |
| Dials back the `host:port` the caller puts in `x-client-address` (wildcards refused). `ToolHttpClient` refuses private and loopback hosts only with `ssrf_guard=True` (default off). | Restrict the module's egress to the consumers and services it must reach. | `GatewayServicer.StartStream`; `grpc_servers/utils/validators.py` · `GatewayValidator.validate_address`; `modules/tool_http.py` · `ToolHttpClient` |
| Serves and dials in plaintext by default (`*_CHANNEL_SECURITY=insecure`). Secure mode fails closed: a missing certificate raises `SecurityError`. | Set `secure` (and `*_MTLS=true`) on any network you do not control. | `BaseChannelSettings`; `EnvManager` |
| Does not require TLS to Redis: `DIGITALKIN_REDIS_URL` is passed to redis-py as is. Logs mask its password. | Use a `rediss://` URL with credentials, on a private network. | `core/task_manager/redis/redis_client.py` · `RedisClient`; `GatewayValidator.mask_redis_url` |
| Accepts and sends messages up to 100 MiB (104857600 B) each way, server and client. | Lower `SERVER_GRPC_OPTIONS_MAX_RECEIVE_MESSAGE_LENGTH` to the largest input your modules take. | `models/settings/server/grpc.py` · `GrpcServerSettings` |
| Accepts keepalive pings on idle connections (`SERVER_GRPC_OPTIONS_KEEPALIVE_PERMIT_WITHOUT_CALLS=true`, `SERVER_GRPC_OPTIONS_MAX_PINGS_WITHOUT_DATA=0`), so an idle client holds its connection. The SDK's own clients ping idle connections every 15 s. | Bound connections per client and idle time at the load balancer. | `GrpcServerSettings`; `models/settings/client/grpc.py` · `GrpcClientSettings` |
| Serves gRPC reflection by default (`SERVER_REFLECTION=true`). | Set `SERVER_REFLECTION=false` where the port is reachable beyond your own services. | `BaseServer._add_reflection` |

## Capacity model

A task passes these gates in order. Limits are per process.

| Limit | Variable | Default | When hit | Source |
|---|---|---|---|---|
| Concurrent inbound RPCs | `SERVER_MAX_CONCURRENT_RPCS` | `os.cpu_count() × 200`: host CPUs, not the container quota | gRPC refuses the RPC `RESOURCE_EXHAUSTED` "Concurrent RPC limit exceeded!" before SDK code runs. `0` fails async server creation (`ConfigurationError`). | `grpc_servers/_base_server.py` · `BaseServer._create_server` |
| Gateway sessions | `DIGITALKIN_GATEWAY_MAX_STREAMS` | `20000` | `StartStream` answers `accepted=false` and releases the `idem:{id}` claim, so the same `task_id` can be sent again. | `grpc_servers/gateway_servicer.py` · `GatewayServicer.StartStream` |
| Admission (running + queued) | `DIGITALKIN_TASK_MANAGER_MAX_CONCURRENT_TASKS` + `DIGITALKIN_TASK_MANAGER_MAX_QUEUED_TASKS` | `500` + `5000` | Waits `DIGITALKIN_TASK_MANAGER_ADMISSION_TIMEOUT` (`5.0` s), then `RuntimeError` "System at full capacity": `stream.error` `MODULE_RUNTIME_ERROR`. | `core/task_manager/base_task_manager.py` · `BaseTaskManager._acquire_with_queue` |
| Execution slot, queued task | `DIGITALKIN_TASK_MANAGER_QUEUE_SLOT_TIMEOUT` | `600.0` s | `RuntimeError` "Queued task waited …s for execution slot, giving up": `MODULE_RUNTIME_ERROR`. | `BaseTaskManager._acquire_with_queue` |
| Execution slot, queue off (`MAX_QUEUED_TASKS=0`) | `DIGITALKIN_TASK_MANAGER_TASK_WAIT_TIMEOUT` | `30.0` s | `RuntimeError` "Maximum concurrent tasks (N) reached": `MODULE_RUNTIME_ERROR`. | `BaseTaskManager._acquire_direct` |
| Signal listener registrations | `DIGITALKIN_SIGNAL_MAX_TASKS` | `10000` | Registering one more task raises `RuntimeError`; that task runs without cancel delivery (warning "Task runs without cancel signals: its registration failed"). Keep it ≥ `MAX_CONCURRENT_TASKS`. | `core/task_manager/task_executor.py` · `TaskExecutor.execute_task` |
| Redis connections | `DIGITALKIN_REDIS_POOL_SIZE` | `2000` per client, halved: `1000` default pool (`XADD`, `EVAL`, pub/sub) + `1000` blocking pool (`XREAD`) | redis-py "Too many connections": `stream.error` `REDIS_UNAVAILABLE`. | `core/task_manager/redis/redis_client.py` · `RedisClient` |
| Outbound tool calls (`call_module`) | `DIGITALKIN_M2M_CALL_MAX_CONCURRENT` | `200` | Waits `DIGITALKIN_M2M_CALL_ACQUIRE_TIMEOUT_S` (`30.0` s), then `M2MAtCapacityError`. | `grpc_servers/m2m_call_registry.py` · `M2MCallRegistry.acquire_slot` |
| Output queue of one tool call | `DIGITALKIN_M2M_CALL_QUEUE_MAXSIZE` | `1024` | The producer waits up to `DIGITALKIN_M2M_CALL_TIMEOUT_S` (`120.0` s), then the output is dropped, warning "Output of `<target>` dropped, …". | `M2MCallRegistry._hold` |
| Setup and tool caches | `DIGITALKIN_MODULE_SERVICER_SETUP_CACHE_MAX` / `_SETUP_CACHE_TTL` | `100` / `600.0` s | Oldest entry evicted; the next task for that setup fetches it again. The same maximum bounds the per-setup tool cache (TTL `DIGITALKIN_GATEWAY_QUEUE_TOOLKIT_CACHE_TTL_S`, `600.0` s). `0` breaks both caches. | `grpc_servers/module_servicer.py` · `ModuleServicer._cache_setup`, `ModuleServicer.set_tool_cache` |

Config-setup sessions (`ConfigSetupModule`) take no task slot (source: `core/job_manager/single_job_manager.py` · `SingleJobManager.create_config_setup_instance_job`).

A queued task is not free. It holds its prepared module instance and pending coroutine, its `ModuleRunner` coroutine, the outbound dial-back BiDi to its consumer and a gateway session (counted in `MAX_STREAMS`). It holds no inbound RPC, and its `TaskSession` and signal registration are created only when a slot is granted (source: `core/task_manager/local_task_manager.py` · `LocalTaskManager.create_task`; `core/task_manager/module_runner.py` · `ModuleRunner.run`).

## Sizing guidance

1. **One event loop per process.** Every running task of a process shares one asyncio loop: more slots add concurrency, not CPU. Add processes for CPU-bound load.
2. **Queue depth needs a matching slot timeout.** A queued task gives up after `DIGITALKIN_TASK_MANAGER_QUEUE_SLOT_TIMEOUT`. Keep it ≥ (`MAX_QUEUED_TASKS` / `MAX_CONCURRENT_TASKS`) × typical task duration, or a deep queue fails its tail with `MODULE_RUNTIME_ERROR`.
3. **`SERVER_MAX_CONCURRENT_RPCS` ≥ open inbound `Stream` RPCs + headroom.** `StartStream` and `SendSignal` are unary, and a task's output leaves on the outbound dial-back. Two kinds of inbound `Stream` hold an RPC for a whole task: a client attached with `Stream` (replay or attach), and the dial-back of each of this module's own tool calls (up to `DIGITALKIN_M2M_CALL_MAX_CONCURRENT`). With consumers attached to every task, set it ≥ `MAX_CONCURRENT_TASKS + MAX_QUEUED_TASKS`. The default reads the host's CPU count, so set it explicitly in a container, as `SERVER_THREAD_POOL_WORKERS` (`min(4, os.cpu_count())`).
4. **`DIGITALKIN_GATEWAY_MAX_STREAMS` ≥ running + queued**, or `StartStream` refuses work the task manager could have queued.
5. **Redis connections.** A module server runs two Redis clients, the module servicer's and the gateway's, each up to `DIGITALKIN_REDIS_POOL_SIZE` split between its two pools: up to 2 × `POOL_SIZE` (4000 by default) per process. Keep replicas × 2 × `POOL_SIZE` under Redis `maxclients`. An explicit `_POOL_SIZE_DEFAULT` or `_POOL_SIZE_BLOCKING` replaces its half and is not capped by `POOL_SIZE`. Size the blocking pool ≥ concurrent `Stream` readers and dial-back drains (source: `grpc_servers/module_servicer.py` · `ModuleServicer.__init__`; `grpc_servers/module_server.py` · `ModuleServer._register_gateway_servicer`).
6. **Keep the timer chain ordered.** `DIGITALKIN_MODULE_HEARTBEAT_INTERVAL_S` (30 s) < `DIGITALKIN_GATEWAY_STREAM_READ_IDLE_TIMEOUT_S` and `DIGITALKIN_GATEWAY_DIAL_BACK_IDLE_TIMEOUT_S` (300 s). Every output, heartbeats included, re-arms the stream TTL (600 s) and the `idem:{id}` claim: a run silent past 600 s loses its stream unless heartbeats flow. `DIGITALKIN_GATEWAY_DIAL_BACK_RECONNECT_WINDOW_S` ≤ `DIGITALKIN_GATEWAY_STREAM_REDIS_STREAM_TTL`. `DIGITALKIN_M2M_CALL_RESUME_GRACE_S` < `DIGITALKIN_M2M_CALL_TIMEOUT_S`.
7. **Containers with ephemeral IPs.** Keep `CLIENT_GRPC_OPTIONS_DNS_RESOLUTION_MS` low (default `500`) and lower `CLIENT_GRPC_OPTIONS_MAX_RECONNECT_MS` (default `10000`) to recover faster after a peer restart.

Example for a burst of about 3,600 tasks of about 60 s on one process, with consumers attached through `Stream` (18 waves × 60 s = 1080 s of queue):

```env
DIGITALKIN_TASK_MANAGER_MAX_CONCURRENT_TASKS=200
DIGITALKIN_TASK_MANAGER_MAX_QUEUED_TASKS=3600
DIGITALKIN_TASK_MANAGER_QUEUE_SLOT_TIMEOUT=1200
SERVER_MAX_CONCURRENT_RPCS=4000
SERVER_THREAD_POOL_WORKERS=4
```

## Timeouts and keepalives

| What | Variable | Default | Source |
|---|---|---|---|
| Unary client call deadline, per attempt: a retry gets a fresh one, so one call can last about 3 × 30 s | `CLIENT_TIMEOUT` | `30.0` s | `grpc_servers/utils/grpc_client_wrapper.py` · `GrpcClientWrapper.exec_grpc_query` |
| One `UploadFiles` call (up to 100 files, never resent) | `CLIENT_UPLOAD_TIMEOUT` | `300.0` s | `services/filesystem/grpc_filesystem.py` · `GrpcFilesystem.upload_files` |
| Parked-cost resend in `stop()`, and again in `close()` | `CLIENT_COST_FLUSH_TIMEOUT` | `10.0` s | `services/cost/grpc_cost.py` · `GrpcCost.flush`, `GrpcCost.close` |
| Registry search | `DIGITALKIN_REGISTRY_SEARCH_TIMEOUT_S` | `10.0` s | `models/settings/registry.py` · `RegistrySettings.search_timeout_s` |
| Per-tool resolution | `DIGITALKIN_MODULE_TOOL_RESOLVE_TIMEOUT` | `10.0` s | `models/settings/module.py` · `ModuleSettings.tool_resolve_timeout` |
| Config-setup answer | `DIGITALKIN_JOB_MANAGER_CONFIG_SETUP_TIMEOUT` | `30.0` s | `SingleJobManager.create_config_setup_instance_job` |
| Liveness frame on silence | `DIGITALKIN_MODULE_HEARTBEAT_INTERVAL_S` | `30.0` s | `ModuleSettings.heartbeat_interval_s` |
| `Stream` read with no new entry | `DIGITALKIN_GATEWAY_STREAM_READ_IDLE_TIMEOUT_S` | `300.0` s | `GatewayServicer._consume_guarded` |
| `XREAD` block (`0` blocks indefinitely) | `DIGITALKIN_GATEWAY_STREAM_STREAM_READ_BLOCK_MS` | `50` ms | `models/settings/gateway.py` · `GatewayStreamSettings.stream_read_block_ms` |
| Dial-back with no output (reset on each chunk) | `DIGITALKIN_GATEWAY_DIAL_BACK_IDLE_TIMEOUT_S` | `300.0` s | `GatewayServicer._run_dial_attempt` |
| Dial-back RPC deadline | `DIGITALKIN_GATEWAY_DIAL_BACK_MAX_LIFETIME_S` | `3600.0` s | `GatewayServicer._run_dial_attempt` |
| Grace after `stream.end` on the dial-back | `DIGITALKIN_GATEWAY_DIAL_BACK_CLOSE_GRACE_S` | `2.0` s | `GatewaySettings.dial_back_close_grace_s` |
| Dial-back first reply (query, or resume cursor) | `DIGITALKIN_GATEWAY_DIAL_BACK_HANDSHAKE_TIMEOUT_S` | `30.0` s | `GatewaySettings.dial_back_handshake_timeout_s` |
| Unanswered resumes re-dialed before a replay from seq 0 | `DIGITALKIN_GATEWAY_DIAL_BACK_SILENT_RESUME_REDIALS` | `1` | `GatewaySettings.dial_back_silent_resume_redials` |
| Re-dial window from the first cut; delay drawn uniformly between base and max, capped by the window's remaining time | `DIGITALKIN_GATEWAY_DIAL_BACK_RECONNECT_WINDOW_S` / `_BACKOFF_BASE_S` / `_BACKOFF_MAX_S` | `300.0` / `3.0` / `5.0` s | `GatewayServicer._dial_consumer` |
| Tool-call lease (time with no reader, renewed by every output read) / sweep period | `DIGITALKIN_M2M_CALL_TTL_S` / `_SWEEPER_INTERVAL_S` | `300.0` / `30.0` s | `M2MCallRegistry._sweep_loop` |
| Tool call, per output | `DIGITALKIN_M2M_CALL_TIMEOUT_S` | `120.0` s | `services/communication/grpc_communication.py` · `GrpcCommunication.call_module` |
| Tool-call resume window after a cut dial-back | `DIGITALKIN_M2M_CALL_RESUME_GRACE_S` | `10.0` s | `M2MCallRegistry._close_unresumed` |
| `AssociateTask` mint, per attempt / cancel `SendSignal` of a cancelled tool call | `DIGITALKIN_M2M_CALL_ASSOCIATE_TIMEOUT_S` / `_CANCEL_SIGNAL_TIMEOUT_S` | `5.0` / `2.0` s | `GrpcCommunication.call_module` |
| Redis PING at gateway start | `DIGITALKIN_REDIS_HEALTH_CHECK_TIMEOUT` | `5.0` s | `RedisClient.verify` |
| Redis per-command read (client-side timer) | `DIGITALKIN_REDIS_SOCKET_TIMEOUT` | `15.0` s | `RedisClient` |
| Redis connection PING interval (`0` disables) | `DIGITALKIN_REDIS_HEALTH_CHECK_INTERVAL` | `15` s | `RedisClient` |
| Client keepalive ping / ack | `CLIENT_GRPC_OPTIONS_KEEPALIVE_TIME` / `_KEEPALIVE_TIMEOUT` | `15000` / `5000` ms | `GrpcClientSettings.options` |
| Server keepalive ping / ack | `SERVER_GRPC_OPTIONS_KEEPALIVE_TIME` / `_KEEPALIVE_TIMEOUT` | `120000` / `20000` ms | `GrpcServerSettings.options` |
| Min ping interval: client `grpc.http2.min_time_between_pings_ms` must be ≥ server `grpc.http2.min_ping_interval_without_data_ms` | `CLIENT_GRPC_OPTIONS_MIN_PING_INTERVAL` / `SERVER_GRPC_OPTIONS_MIN_PING_INTERVAL` | `10000` / `10000` ms | `GrpcClientSettings.options`, `GrpcServerSettings.options` |
| Message size, each direction, both sides | `*_GRPC_OPTIONS_MAX_RECEIVE_MESSAGE_LENGTH` / `_MAX_SEND_MESSAGE_LENGTH` | `104857600` B | same |

`DIGITALKIN_REDIS_SOCKET_TIMEOUT` is a client-side asyncio timer: a stalled event loop trips it and logs "Timeout reading from …" while Redis is healthy. Keep it above the `XREAD` block time and any tolerable loop stall.

## Retries and circuit breaker

| Layer | Where | Retries on | Default | Variables | Source |
|---|---|---|---|---|---|
| A. Channel retry (gRPC C++) | service config of every client channel | `UNAVAILABLE`, `RESOURCE_EXHAUSTED`, `DEADLINE_EXCEEDED` | **off** | `CLIENT_GRPC_OPTIONS_ENABLE_RETRIES=false`; `CLIENT_GRPC_RETRY_MAX_ATTEMPTS` (`5`), `_INITIAL_BACKOFF` (`0.1s`), `_MAX_BACKOFF` (`10s`), `_BACKOFF_MULTIPLIER` (`2.0`) | `models/grpc_servers/models.py` · `RetryPolicy` |
| B. `exec_grpc_query` loop | SDK unary client calls | `UNAVAILABLE`, `INTERNAL`, `DEADLINE_EXCEEDED` | on | `CLIENT_MAX_RETRIES` (`2`, so 3 attempts), `CLIENT_BACKOFF_BASE_MS` (`50`, doubled per retry) | `GrpcClientWrapper.exec_grpc_query` |
| Service breaker | per service name, around layer B | opens after consecutive `UNAVAILABLE`, `INTERNAL`, `DEADLINE_EXCEEDED`, `UNKNOWN` | on | `CLIENT_CIRCUIT_BREAKER_FAIL_MAX` (`5`), `CLIENT_CIRCUIT_BREAKER_RESET_TIMEOUT` (`30.0` s) | `grpc_servers/utils/circuit_breaker.py` · `CircuitBreaker` |
| Tool-call breaker | per target `host:port` of `call_module`, at most 256 kept (LRU) | — | on | `DIGITALKIN_M2M_CALL_BREAKER_FAIL_MAX` (`5`), `_RESET_TIMEOUT_S` (`30.0`) | `M2MCallRegistry.breaker_for` |
| `XREAD` retry | blocking Redis pool only | connection and timeout errors, backoff 0.01 → 0.5 s | on | `DIGITALKIN_REDIS_BLOCKING_READ_RETRIES` (`3`). The write pool never retries: a retried `XADD` duplicates a frame. | `RedisClient` |

- Layer B does not cover the tool-call `StartStream`, the tool-call cancel `SendSignal` and the schema reads of another module (`GetModuleInput`, `GetModuleOutput`, `GetModuleSetup`, `GetModuleSecret`, `GetModuleCost`, `GetConfigSetupModule`): they call the stub directly, with no retry and no service breaker (source: `GrpcCommunication.call_module`, `GrpcCommunication.get_module_schemas`, `GrpcCommunication.get_module_config_schema`).
- The service breaker counts one outcome per call, after its retries. Any other status (`NOT_FOUND`, `INVALID_ARGUMENT`, `PERMISSION_DENIED`, `RESOURCE_EXHAUSTED`, which the storage service uses for its quota) is an answer: it counts as a success and resets the streak.
- An open breaker fails at once, without a network round-trip: `TransientServerError` (a `ServerError`) for a unary call, `ServerError` for a streaming call, `M2MTargetUnavailable` "circuit breaker open for {host:port}" for a tool call. Half-open lets one probe through; concurrent calls fail with "probe in progress".
- Breakers are dropped when a service's last channel closes, and all of them on a `CHANNELS` or `ALL` invalidation.

Leave layer A off. Enabling it stacks it under layer B, up to 5 × 3 attempts per call. Both variables are process-wide; to enable it for one client only, give that client a `ClientConfig` whose `channel_options` carry `("grpc.enable_retries", 1)`.

### Writes under retry

Layer B resends a write whose answer was lost, so the server may apply it twice. `exec_grpc_query` raises `TransientServerError` when no answer confirmed a call (every attempt ended on a retryable status, or the circuit was open): for a write the outcome is unknown, and only a resend under the same `x-idempotency-key` is safe. `exec_grpc_query` mints one key per call when the metadata has none and sends it on every attempt; a caller's key wins. A caller that resends one write later, in another call, passes the key of its first send (a parked cost). Mint one key per logical write, never per attempt and never from the content: two equal costs are two costs (source: `services/cost/grpc_cost.py` · `GrpcCost.add`).

`handle_grpc_errors` keeps `TransientServerError` apart from a refusal, except in the strategies that set `failed_call_as_service_error` (secret, filesystem, user profile), which raise their own error class (source: `grpc_servers/utils/grpc_error_handler.py` · `GrpcErrorHandlerMixin`).

| Write | Resent by the SDK | When no answer confirmed it | Source |
|---|---|---|---|
| `CreateCost` | layer B; then parked and resent under its first key with the task ids of its first send: after the next confirmed cost, in `stop()` before `stream.end`, and in `close()` | parked in memory and in the Redis outbox (below) | `GrpcCost.add` |
| `AssociateTask` (`call_module`) | layer B | `call_module` fails before `StartStream`: nothing ran on the target | `GrpcCommunication.call_module` |
| `CreateSetup`, `ChangeVisibility` and the other setup writes | layer B | raised as `TransientServerError` | `services/setup/grpc_setup.py` · `GrpcSetup` |
| `UploadFiles` | never (`retry=False`): one call per 100 files | the first call's failure raises `FilesystemServiceError` (warning "Upload of … files … not confirmed: [`<code>`]"); a later call's failure counts its files failed (warning "Upload of … files … not confirmed, counted as failed") and the next calls are still sent; files already sent stay uploaded | `GrpcFilesystem.upload_files` |
| `CreateRecord`, `UpdateRecord` | layer B | raised as `StorageServiceError` (cause `TransientServerError`) | `services/storage/grpc_storage.py` · `GrpcStorage._store`, `GrpcStorage._update` |
| `DeleteRecord` | layer B | never raised: logged, returns `False`, as for a record already gone | `GrpcStorage._remove` |
| `RegisterModule` and the registry writes | layer B | raised as `RegistryServiceError` | `services/registry/grpc_registry.py` · `GrpcRegistry` |

#### Cost answers

| Answer to `CreateCost` | SDK |
|---|---|
| `UNAVAILABLE`, `DEADLINE_EXCEEDED`, `INTERNAL` | retried by layer B, then parked |
| Open circuit | not sent: parked at once |
| `UNAUTHENTICATED` "Missing x-task-id metadata" | raised. A parked cost carries the task ids of its first send, so a resend at shutdown has them |
| `INVALID_ARGUMENT`, `PERMISSION_DENIED` | raised, and logged with its key, name and quantity ("Cost … not recorded, key `<key>`", ERROR). On a resend, the entry moves to `outbox:dead:cost` ("Cost … lost: refused on resend, key `<key>`: `<reason>`", ERROR) |
| `UNAUTHENTICATED` on a resend | logged per cost with its name, quantity, task and mission ids as unbillable ("Cost … unbillable: refused on resend, its task is no longer live", ERROR), kept in `outbox:dead:cost` with the reason `task not live, unbillable: …` |
| Another cost in the answer | `CostServiceError` |

The resend in `stop()` is bounded by `CLIENT_COST_FLUSH_TIMEOUT` (10 s), so a cost service that hangs cannot hold back `stream.end` (warning "Resend of the parked costs stopped after …" when the budget runs out). What is still parked is tried once more in `close()`, within the same budget, then handed to the outbox (warning "Cost … still unconfirmed at close: left in the outbox for the next server start"), or logged with its key, name and quantity when no outbox is wired or Redis is unreachable ("Cost … lost: still unconfirmed at close", ERROR) (source: `GrpcCost.flush`, `GrpcCost.close`).

#### Durable outbox

A parked cost is also written to Redis, so a stopped or crashed process does not lose it.

| Key | Holds | TTL | Source |
|---|---|---|---|
| `outbox:cost` (hash) | one field per unconfirmed cost: its idempotency key → the request, the task ids of its first send and the cost config | `DIGITALKIN_REDIS_OUTBOX_TTL` (604800 s, 7 days) from the last write | `core/task_manager/redis/redis_outbox.py` · `RedisOutbox.keep` |
| `outbox:dead:cost` (hash) | a cost refused for good, or an entry that cannot be read back: the entry, the refusal, the time | same | `RedisOutbox.bury` |

- A confirmed resend deletes the field (debug "Cost … confirmed under key `<key>`").
- `SingleJobManager.start()` resends what the hash holds once per server start, in the background task `cost-outbox-recovery` (debug "Resending … costs a stopped process left in the outbox"). The costs no answer confirms are counted in one line and stay in the hash (warning "… costs of a stopped process still unconfirmed: kept in Redis for the next start"). The key and the task ids of the first send travel with the resend. `job_manager.stop()` cancels the task first. In local services mode it recovers nothing (source: `SingleJobManager.start`; `GrpcCost.recover`).
- Bill the dead entries by hand within the TTL: `HGETALL outbox:dead:cost`.
- Redis failing never fails the cost: the in-memory copy still holds it (warning "Unconfirmed cost write `<key>` not stored in Redis"). A failed delete or move is logged; the copy left behind is resent at the next start.

Only costs go through the outbox. A storage or setup write is read back by the module that made it, so parking it would answer a later read with stale data: setup writes raise `TransientServerError`, storage writes raise `StorageServiceError` (cause `TransientServerError`) and `DeleteRecord` returns `False`, and the module decides.

`ToolHttpClient` resends a `429` for every method, and a `502`, `503`, `504` or a transport error only for `GET`, `HEAD`, `OPTIONS`, `PUT` and `DELETE`, at most `retries` times (default 2) (source: `ToolHttpClient.request`). `StartStream` is never resent: the target's `idem:{task_id}` claim refuses a second dial of one task.

Signals have no retry layer. `SendSignal` is one Redis Lua script: it refuses a cancel from another mission, then sets the tombstone `cancel:{id}` and publishes on `signal_ch:{id}`. With Redis down it answers `success=false` (source: `GatewayServicer.SendSignal`).

## Stream retention

| Key | Lifetime | Variable | Default | Source |
|---|---|---|---|---|
| `task:{id}:stream` before EOS | sliding, re-armed on every output | `DIGITALKIN_GATEWAY_STREAM_REDIS_STREAM_INITIAL_TTL` | `600` s | `ModuleRunner.run`; `GatewayServicer.StartStream` |
| `task:{id}:stream` after EOS | fixed | `DIGITALKIN_GATEWAY_STREAM_REDIS_STREAM_TTL` | `360` s | `ModuleRunner.run`; `GatewayServicer._emit_fatal_to_redis` |
| `task:{id}:stream` length | approximate `MAXLEN ~` on each output `XADD`; the seed and EOS writes trim nothing, and the seeded `stream.start` is trimmed with the head like any entry | `DIGITALKIN_GATEWAY_STREAM_REDIS_STREAM_MAXLEN` | `1000` entries | `ModuleRunner.run` |
| `idem:{id}` claim | sliding, re-armed on every output; at EOS or a fatal error, the post-EOS stream TTL | `DIGITALKIN_REDIS_IDEM_TTL` | `3600` s | `core/task_manager/redis/redis_idempotency.py` · `RedisIdempotency.claim`; `ModuleRunner.run` |
| `cancel:{id}` tombstone | fixed | `DIGITALKIN_GATEWAY_STREAM_REDIS_STREAM_INITIAL_TTL` | `600` s | `GatewayServicer.SendSignal` |
| `outbox:cost`, `outbox:dead:cost` | from the last write | `DIGITALKIN_REDIS_OUTBOX_TTL` | `604800` s | `RedisOutbox` |

- **Resume cursor.** The bound is read with `XREVRANGE` (3 newest entries) only when `from_seq > 0`. A client `Stream` cursor past the stream's last seq is refused in-band: `stream.error` `INVALID_ARGUMENT` "seq out of range". A `stream.resume` cursor past the end closes the dial-back BiDi without a `stream.error`; a Redis error while reading the bound serves the resume unbounded. A stream whose newest entries carry no seq cannot be measured, so any cursor is served (source: `GatewayServicer.Stream`, `GatewayServicer._run_dial_attempt`, `GatewayServicer._label_ceiling`).
- **Trimmed frames.** A task emitting more than `MAXLEN` frames loses its oldest ones for late readers and resumes, which see a seq gap. Raise `MAXLEN` for chatty modules that must be fully replayable.
- **Tool-call lease.** `DIGITALKIN_M2M_CALL_TTL_S` is the time an outbound call may go with no reader, renewed by every output the caller consumes, heartbeats included. Once it lapses, the sweeper drops the call, counts a breaker failure and ends the call's queue; the target is cancelled only when the caller next reads, and gets `RuntimeError` "reaped past its TTL before stream.end". A caller that never reads again never cancels the target (source: `M2MCallRegistry._sweep_loop`; `GrpcCommunication.call_module`).
- Keep the post-EOS TTL ≥ the dial-back reconnect window, so a finished stream survives a consumer reboot.

## Shutdown

`ModuleServer.stop_async(grace)` runs the steps below. `grace` defaults to `None`, which aborts in-flight RPCs at once. The SDK installs no `SIGTERM` handler: the module's entry point calls `stop_async(grace)` (source: `grpc_servers/module_server.py` · `ModuleServer.stop_async`).

| Step | Action | On an exception |
|---|---|---|
| 1 | Health service enters graceful shutdown (`NOT_SERVING`). | not guarded: the shutdown ends |
| 2 | Deregister the module from the registry. | logged, goes on |
| 3 | Stop the gRPC server; in-flight RPCs get `grace` seconds. | not guarded |
| 4 | `job_manager.stop()`: cancel the cost-outbox recovery, then cancel every task in parallel (reason `shutdown`): 10 s for the cancel signal, then a forced cancel and 10 s more. A task still running (it swallows `CancelledError`) is abandoned (error "Task still running … after the forced cancel; abandoned with its session and slot") and the shutdown goes on. Leftover sessions get 10 s of cleanup, then are left behind. The cleanup a cancelled task awaits is shielded and not bounded. Then release the Redis signal listener. | logged, goes on |
| 5 | Gateway servicer stop: tool-call sweeper and open resume windows cancelled, session registry shut down. | logged, goes on |
| 6 | Module servicer shutdown: its `GrpcSetup`, `GrpcUserProfile` and registry-cache channels and its Redis client closed, setup and tool caches cleared. | logged, goes on |
| 7 | Close the gateway Redis client. | logged, goes on |
| 8 | Clear the module's shared state, close the registry client, close every cached gRPC channel. | only the registry close is guarded |

Step 4 alone can take 30 s with a stuck task (10 s + 10 s, then 10 s of leftover cleanup). Give the orchestrator a termination grace period of at least `grace` + 30 s (source: `SingleJobManager.stop`; `BaseTaskManager.cancel_task`, `BaseTaskManager.shutdown`).

## Observability

| Signal | Behaviour | Source |
|---|---|---|
| Console log | One line per record on stdout, for the SDK, the modules and the libraries. The level follows the `source` of the record: `sdk` `DIGITALKIN_LOG_LEVEL` (`INFO`); `module` `DIGITALKIN_LOG_MODULE_LEVEL`, else the `level` given to `setup_logger`, else the SDK level; `lib` `DIGITALKIN_LOG_LIBS_LEVEL`, else the `additional_loggers` entry, else `WARNING`. Read when `digitalkin.logger` is imported; an unknown name is ignored with one warning. | `logger.py` · `SourceFilter`, `LoggerFactory.setup_logger` |
| File log | Only when `DIGITALKIN_LOG_DIR` names an existing directory: JSON to `DIGITALKIN_LOG_FILE` (default `<dir>/<logger name>.log`), rotated at 10 MiB × 5 backups, holding what the console shows, or the SDK and module records from `DIGITALKIN_LOG_FILE_LEVEL` when it is set. At `DEBUG` the file holds the content of the runs: not for production. Loggers with the same path share one handler. `DIGITALKIN_LOG_FILE` alone enables nothing. | `LoggerFactory.add_file_handler` |
| Log format | `DIGITALKIN_LOG_FORMAT` = `auto` (default), `json` or `text`. `auto` is coloured text when stdout is a terminal and one-line JSON without ANSI codes otherwise, so containers get JSON. `setup_logger(is_production=True)` forces JSON. | `LoggerFactory.setup_logger`; `JSONFormatter`, `TextFormatter` |
| Correlation IDs | SDK client calls carry the non-empty `x-task-id`, `x-setup-id` and `x-mission-id` bound in `RequestContext`. An async server binds them for each RPC, and the loggers built by `setup_logger` add them to every record. A sync server binds nothing. | `grpc_servers/interceptors/request_ids.py` · `RequestIdClientInterceptor`, `RequestIdServerInterceptor` |
| Cancel latency | DEBUG `Signal cancel received … ms after it was sent`, from `SendSignal` publish to dispatch. A cancel the SDK sends itself carries no time: `Signal cancel received`. | `core/task_manager/redis/redis_signal.py` · `SharedRedisListener` |
| Profiling | `DIGITALKIN_PROFILER` = `none`, `pyinstrument`, `yappi` or `viztracer` (any other value: none) profiles each task into `DIGITALKIN_PROFILE_OUTPUT_DIR` (`./profiles`), keeping the newest `DIGITALKIN_PROFILER_KEEP_N` (`100`) files. | `ModuleRunner.run`; `core/profiling/task_profiler.py` · `TaskProfiler` |
| Tracing | `LangfuseTracing.init_tracer_provider()` (`langfuse` extra) exports OpenTelemetry traces of agno runs to `{LANGFUSE_BASE_URL}/api/public/otel/v1/traces`. A module calls it; it is a no-op for the life of the process when `LANGFUSE_PUBLIC_KEY` or `LANGFUSE_SECRET_KEY` is empty at the first call. | `community/langfuse/tracing.py` · `LangfuseTracing.init_tracer_provider` |
| Metrics | None: the SDK exports no metrics and ships no metrics add-on. | — |

## Failure modes

| Symptom | `stream.error` code | Cause | Knob | Source |
|---|---|---|---|---|
| `StartStream` → `accepted=false` | — | missing or invalid `x-client-address` (the dial-back is the only start), invalid ids, `task_id` already claimed, gateway at `MAX_STREAMS`, Redis error during the claim or the seed | `DIGITALKIN_GATEWAY_MAX_STREAMS` | `GatewayServicer.StartStream` |
| RPC aborted `INVALID_ARGUMENT` | — | a request breaks the protocol's validation rules (async server only) | — | `grpc_servers/interceptors/validation.py` · `ValidationServerInterceptor` |
| RPC fails `RESOURCE_EXHAUSTED` | — | `SERVER_MAX_CONCURRENT_RPCS` reached, or a message over the size limit | `SERVER_MAX_CONCURRENT_RPCS`, `*_MAX_*_MESSAGE_LENGTH` | `BaseServer._create_server` |
| Task fails about 5 s after start under load | `MODULE_RUNTIME_ERROR` | admission refused: running + queued at capacity | `DIGITALKIN_TASK_MANAGER_MAX_QUEUED_TASKS`, more replicas | `BaseTaskManager._acquire_with_queue` |
| Task fails after a long wait | `MODULE_RUNTIME_ERROR` | queued past `QUEUE_SLOT_TIMEOUT`: slots held by long tasks | `DIGITALKIN_TASK_MANAGER_MAX_CONCURRENT_TASKS`, `_QUEUE_SLOT_TIMEOUT` | same |
| Module raised in `prepare()` / `initialize()` | `MODULE_RUNTIME_ERROR` | module code | — | `ModuleRunner.run` |
| Module raised during the run | none: a `ModuleCodeModel` frame `MODULE_FAILED`, then `stream.end` | module code | — | `modules/_base_module.py` · `BaseModule._run_lifecycle` |
| Bad input or setup | `INPUT_VALIDATION_ERROR` / `SETUP_VALIDATION_ERROR` | payload does not match the module's models | — | `ModuleRunner.run` |
| Setup refused | `SETUP_ACCESS_DENIED` | the caller lacks access to the setup | — | `ModuleRunner.run` |
| Setup not found | `NOT_FOUND` (`setup not found: <setup_id>`) | the setup is missing or archived in the setup service | — | `ModuleRunner.run` |
| Setup access unknown | `SETUP_ACCESS_CHECK_FAILED` | the user-profile service failed or refused `CheckResourceAccess` (`UNAUTHENTICATED` for a task it does not know); the status is in the module log | — | `ModuleRunner.run` |
| `Stream` on an unknown task | `NOT_FOUND` (`task not found`) | no session and no stream in Redis: never started, or expired | stream TTLs | `GatewayServicer.Stream` |
| `Stream` refused | `INVALID_ARGUMENT` | invalid `task_id`, or `from_seq` past the stream's last seq (`seq out of range`) | — | `GatewayServicer.Stream` |
| Redis errors, "Too many connections" | `REDIS_UNAVAILABLE` | Redis down, pool exhausted, a loop stall tripping the socket timer | `DIGITALKIN_REDIS_POOL_SIZE*`, `DIGITALKIN_REDIS_SOCKET_TIMEOUT` | `ModuleRunner.run`; `GatewayServicer` |
| Reader stops after silence | `STREAM_IDLE_TIMEOUT` | producer died without EOS, or a module silent past the timeout | `DIGITALKIN_GATEWAY_STREAM_READ_IDLE_TIMEOUT_S`, heartbeat | `GatewayServicer._consume_guarded` |
| Dial-back stops after silence | `DIAL_BACK_IDLE_TIMEOUT` (module cancelled) | no output for the idle window | `DIGITALKIN_GATEWAY_DIAL_BACK_IDLE_TIMEOUT_S`, heartbeat | `GatewayServicer._run_dial_attempt` |
| Dial-back channel not built | `DIAL_BACK_UNREACHABLE` | the callback address is invalid, or a certificate file of the client config cannot be read (`OSError`); never a down or refusing consumer (next row) | client channel credentials | `GatewayServicer._run_dial_attempt` |
| Dial-back failed before any output | `DIAL_BACK_RPC_ERROR` | the consumer refuses the connection or cannot be reached (nothing listening, firewall, NAT: `UNAVAILABLE`), refused or failed the BiDi, the channel closed, or `DIGITALKIN_GATEWAY_DIAL_BACK_MAX_LIFETIME_S` fired | network, keepalives | `GatewayServicer._run_dial_attempt` |
| Consumer accepted but never replied | `DIAL_BACK_NO_QUERY` | no first reply within the handshake timeout, or a `stream.*` sentinel as first reply (a refusal) | `DIGITALKIN_GATEWAY_DIAL_BACK_HANDSHAKE_TIMEOUT_S` | `GatewayServicer._run_dial_attempt` |
| Unexpected gateway error | `DIAL_BACK_INTERNAL` | a bug (see the gateway logs); a dial-back (`stream.init` or `stream.resume`) for a tool call this process no longer holds; a gateway without client configuration | — | `GatewayServicer.Stream`, `GatewayServicer._run_dial_attempt` |
| Consumer lost for the whole re-dial window | — | the gateway gives up and cancels the task (reason `GRPC_SERVICE_ERROR`), unless a client `Stream` reader is attached; a consumer answering `FAILED_PRECONDITION`, `NOT_FOUND` or `INVALID_ARGUMENT` is never re-dialed | `DIGITALKIN_GATEWAY_DIAL_BACK_RECONNECT_WINDOW_S` | `GatewayServicer._dial_consumer` |
| Tool call: `M2MAtCapacityError` | — | `DIGITALKIN_M2M_CALL_MAX_CONCURRENT` calls in flight for `_ACQUIRE_TIMEOUT_S` | `DIGITALKIN_M2M_CALL_MAX_CONCURRENT` | `M2MCallRegistry.acquire_slot` |
| Tool call: `M2MTargetUnavailable` | — | the target's breaker is open | `DIGITALKIN_M2M_CALL_BREAKER_*` | `M2MCallRegistry.breaker_for` |
| Tool call: `M2MCallTimeout` | — | no output for `DIGITALKIN_M2M_CALL_TIMEOUT_S`; the target is cancelled | `DIGITALKIN_M2M_CALL_TIMEOUT_S`, target heartbeat | `GrpcCommunication.call_module` |
| Tool call: `RuntimeError` "cut and not resumed before stream.end" | — | the target's dial-back dropped and no `stream.resume` came within the resume window; the target is cancelled | `DIGITALKIN_M2M_CALL_RESUME_GRACE_S` | `GrpcCommunication.call_module` |
| Tool call: `RuntimeError` "reaped past its TTL before stream.end" | — | the caller read nothing for the lease | `DIGITALKIN_M2M_CALL_TTL_S` | `M2MCallRegistry._sweep_loop` |
| Service calls fail at once | — | breaker open: `TransientServerError` (unary), `ServerError` (streams) | `CLIENT_CIRCUIT_BREAKER_*` | `GrpcClientWrapper.exec_grpc_query` |
| A service call fails after about 90 s | — | 3 attempts × `CLIENT_TIMEOUT` | `CLIENT_TIMEOUT`, `CLIENT_MAX_RETRIES` | `GrpcClientWrapper.exec_grpc_query` |

Codes are defined in `models/grpc_servers/stream_error_codes.py` (`StreamErrorCode`). The wire format is in [gateway_protocol.md](gateway_protocol.md).

## Reference load test

One-off run on 2026-06-18: 50 concurrent workers for 1200 s against a hosted gateway, plaintext, dial-back to the load client over an ngrok tunnel, an agentic module (27 messages per call), 180 s call timeout. The harness and its run files live in the separate `cloud-load-tests` repository; nothing in this repository reproduces the run.

| Metric | p50 / p95 / p99 |
|---|---|
| `StartStream` → first message | 86 / 146 / 294 ms |
| → second message | 181 / 274 / 843 ms |
| → first model text | 13.8 / 21.0 / 25.4 s |
| → `stream.end` | 21.5 / 30.2 / 34.7 s |

2,734 calls, 0 failures, 2.28 calls/s, flat over the run. The model, not the transport, made up the call time. The same day, 500 workers for 120 s: 180 calls succeeded and 47,469 failed, 46,656 of them refused by the load client's own circuit breaker. Behaviour at that concurrency is not characterised.
