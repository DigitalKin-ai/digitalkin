# Limits and refusals

Every bound the SDK enforces, its default, how to change it and what happens past it, by component. Refusal
codes are summarised at the end; the full code lists live in [Gateway protocol](gateway_protocol.md#streamerror-codes)
and [Knowledge graph](knowledge_graph.md#errors).

## How to read this page

| Column | Meaning |
|---|---|
| What | The bounded quantity. |
| Default | The value with no override. |
| Min / max | What the setting or the code accepts. `—`: not bounded or not checked. "proto": a `buf.validate` rule of `agentic-mesh-protocol`; the async server checks it on unary gateway RPCs, the graph client checks it before sending, and for every other service the remote service enforces it. |
| Env var or config key | An environment variable, a constructor argument (`Class(arg=)`), a `services_config_params` key, or `fixed` when hard-coded. |
| Past the limit | What the SDK does at or over the bound: error type, code, message. |
| Source | Where the bound is enforced: path under `src/digitalkin/` · symbol; "proto" (`Message`) for a rule of the installed `agentic-mesh-protocol`; a dependency's symbol. |

Changing a value:

- Environment variables are pydantic-settings fields, listed with their templates in
  [Environment variables](environment_variables.md). Each settings class is built once per process by its
  `get_*_settings()` factory (`@lru_cache`), so a new value needs a process restart.
- Constructor arguments and `services_config_params` keys are set in module code; see
  [Writing modules](module_authoring.md).

### Bounds that depend on each other

- The module heartbeat runs from the start of `ModuleRunner.run`, before setup resolution. Setup resolution,
  preload, `initialize()` and the wait for a task slot (up to 600 s) beat too, so a slow start does not end the
  dial-back on `DIAL_BACK_IDLE_TIMEOUT` (300 s) (source: `core/task_manager/module_runner.py` · `ModuleRunner.run`).
- Keep `DIGITALKIN_MODULE_HEARTBEAT_INTERVAL_S` (30 s) below both gateway idle timeouts (300 s). Every heartbeat is
  an output, so it also re-arms the stream TTL (600 s) and the claim TTL (3600 s).
- Keep `DIGITALKIN_GATEWAY_STREAM_STREAM_READ_BLOCK_MS` (50 ms) below `DIGITALKIN_REDIS_SOCKET_TIMEOUT` (15 s).
- Keep `DIGITALKIN_GATEWAY_DIAL_BACK_RECONNECT_WINDOW_S` (300 s) at or below the stream TTL after the end
  (`DIGITALKIN_GATEWAY_STREAM_REDIS_STREAM_TTL`, 360 s), so a finished stream outlives the re-dials.
- Keep `DIGITALKIN_M2M_CALL_RESUME_GRACE_S` (10 s) below `DIGITALKIN_M2M_CALL_TIMEOUT_S` (120 s).
- `CLIENT_TIMEOUT` applies per attempt: with the defaults one unary call can last 3 × 30 s plus 0.15 s of backoff
  before it fails. Only `GrpcGraph` shares one budget across attempts.
- A client's `CLIENT_GRPC_OPTIONS_MIN_PING_INTERVAL` must not be below the server's
  `SERVER_GRPC_OPTIONS_MIN_PING_INTERVAL`, or the server answers `GOAWAY too_many_pings` (gRPC core).
- Task capacity is not a `StartStream` refusal: a task refused by admission fails after `accepted=true`, as a
  `stream.error` `MODULE_RUNTIME_ERROR`.

---

## Task manager and admission

Settings: `models/settings/task_manager.py` · `TaskManagerSettings` (`DIGITALKIN_TASK_MANAGER_`), `JobManagerSettings`
(`DIGITALKIN_JOB_MANAGER_`). Queue mode is on while `MAX_QUEUED_TASKS` is above 0; at 0 or below, the legacy direct
mode applies.

| What | Default | Min / max | Env var or config key | Past the limit | Source |
|---|---|---|---|---|---|
| Execution slots | 500 | > 0 | `DIGITALKIN_TASK_MANAGER_MAX_CONCURRENT_TASKS` | Queue mode: the task waits for a slot (rows below). Legacy mode: `RuntimeError "Maximum concurrent tasks (500) reached, waited 30.0s"` | `core/task_manager/base_task_manager.py` · `BaseTaskManager._acquire_direct` |
| Admission queue depth | 5000 | not bounded; 0 disables the queue; a negative slots + queue total fails construction (`ValueError`) | `DIGITALKIN_TASK_MANAGER_MAX_QUEUED_TASKS` | The admission gate holds slots + queue (5500 by default) | `core/task_manager/base_task_manager.py` · `BaseTaskManager.__init__` |
| Admission wait | 5.0 s | — | `DIGITALKIN_TASK_MANAGER_ADMISSION_TIMEOUT` | `RuntimeError "System at full capacity (5500 tasks admitted), rejected after 5.0s"`; the runner sends it as `stream.error` `MODULE_RUNTIME_ERROR "module execution failed: RuntimeError: ..."` | `core/task_manager/base_task_manager.py` · `BaseTaskManager._acquire_with_queue`; `core/task_manager/module_runner.py` · `ModuleRunner.run` |
| Queued wait for a slot | 600.0 s | — | `DIGITALKIN_TASK_MANAGER_QUEUE_SLOT_TIMEOUT` | `RuntimeError "Queued task waited 600.0s for execution slot, giving up"`, sent as `MODULE_RUNTIME_ERROR` | `core/task_manager/base_task_manager.py` · `BaseTaskManager._acquire_with_queue` |
| Slot wait, legacy mode | 30.0 s | — | `DIGITALKIN_TASK_MANAGER_TASK_WAIT_TIMEOUT` | Read only when the queue is off | `core/task_manager/base_task_manager.py` · `BaseTaskManager._acquire_direct` |
| Low-capacity warning | fewer than 20 % of slots free | fixed | — | Warning "Few task slots left: N of 500 free", once until more than 20 % are free again | `core/task_manager/base_task_manager.py` · `BaseTaskManager._take_slot` |
| Admission after shutdown | — | — | — | `RuntimeError "Task manager is shut down"` | `core/task_manager/base_task_manager.py` · `BaseTaskManager._acquire_task_slot` |
| Cancel grace | `default_timeout`: 300 s under `SingleJobManager`; 10 s for a bare `LocalTaskManager` | — | `cancel_task(grace_period=)`, constructor `default_timeout` | Cancel signal, then one grace; then a local cancel recorded as `TIMEOUT` and one more grace; still running: error "Task still running … after the forced cancel; abandoned with its session and slot", returns `False`, session and slot kept | `core/task_manager/base_task_manager.py` · `BaseTaskManager.cancel_task` |
| Shutdown grace | 10 s per task from `SingleJobManager.stop()` (30 s default of `BaseTaskManager.shutdown`) | fixed | — | Each task is cancelled with reason `SHUTDOWN`, as above (up to 2 × 10 s); leftover session cleanups get 10 s more, then ERROR "Not all of these task sessions were cleaned up within … s: …" | `core/job_manager/single_job_manager.py` · `SingleJobManager.stop`; `core/task_manager/base_task_manager.py` · `BaseTaskManager.shutdown` |
| Signal listener registrations | 10000 | > 0 | `DIGITALKIN_SIGNAL_MAX_TASKS` | `RuntimeError "SharedRedisListener: max tasks (10000) exceeded"`; `TaskExecutor` logs a warning and the task runs without cancel delivery | `core/task_manager/redis/redis_signal.py` · `SharedRedisListener.register`; `core/task_manager/task_executor.py` · `TaskExecutor.execute_task` |
| Config-setup answer | 30.0 s | — | `DIGITALKIN_JOB_MANAGER_CONFIG_SETUP_TIMEOUT` | `ModuleCodeModel` code `StatusCode.DEADLINE_EXCEEDED` "Module `<id>` did not respond within 30.0 seconds". Config-setup sessions hold no task slot | `core/job_manager/single_job_manager.py` · `SingleJobManager.create_config_setup_instance_job` |
| Session output queue | 1000 items | fixed | — | The writer waits | `core/task_manager/task_session.py` · `TaskSession.__init__` |

---

## Gateway and dial-back

Settings: `models/settings/gateway.py` · `GatewaySettings` (`DIGITALKIN_GATEWAY_`), `GatewayDialReconnectSettings`
(`DIGITALKIN_GATEWAY_DIAL_BACK_RECONNECT_`). Stream retention is under [Redis](#redis).

| What | Default | Min / max | Env var or config key | Past the limit | Source |
|---|---|---|---|---|---|
| Sessions per process | 20000 | > 0 | `DIGITALKIN_GATEWAY_MAX_STREAMS` | `StartStream` `accepted=false`, claim released, warning "Task refused: too many streams, `<count>` are open"; no eviction | `grpc_servers/stream_registry.py` · `StreamRegistry.register`; `grpc_servers/gateway_servicer.py` · `GatewayServicer.StartStream` |
| `task_id`, `setup_id`, `mission_id` (SDK rule) | — | `[a-zA-Z0-9_:.-]{1,256}`; no UUID rule | — | `StartStream`: `accepted=false`, warning "Task refused: `<reason>`". `Stream`: `stream.error` `INVALID_ARGUMENT "invalid task_id"`. `SendSignal`: `success=false` | `grpc_servers/utils/validators.py` · `GatewayValidator.validate_id` |
| IDs (proto rule) | — | proto: `task_id` same pattern; `setup_id` prefix `setups:`, 8-256 chars; `mission_id` prefix `missions:`, 10-256 chars | — | Async server only, unary RPCs: abort `INVALID_ARGUMENT "invalid StartStreamRequest: <path>: <msg>"`, up to 10 violations listed. A sync server skips the check | `grpc_servers/interceptors/validation.py` · `ValidationServerInterceptor` |
| `x-client-address` metadata | — | `host:port`; host `[a-zA-Z0-9_.-]{1,253}` (no IPv6 literal); port 1-65535; not `[::]`, `0.0.0.0`, `::` | metadata header | `accepted=false`, warning "Task refused: `<reason>`, received `<value>`" | `grpc_servers/utils/validators.py` · `GatewayValidator.validate_address` |
| Claim `idem:{id}` | first claim wins | — | — | `RECLAIMED` (same process; TTL left as is), `TAKEN`, a nil reply or a `RedisError`: `accepted=false` | `core/task_manager/redis/redis_idempotency.py` · `RedisIdempotency.claim`; `grpc_servers/gateway_servicer.py` · `GatewayServicer.StartStream` |
| Dial-back handshake (first reply) | 30.0 s | > 0 | `DIGITALKIN_GATEWAY_DIAL_BACK_HANDSHAKE_TIMEOUT_S` | Fresh dial: `DIAL_BACK_NO_QUERY "consumer sent no reply within 30s"` + `stream.end`, claim released. Resume: cut and re-dialed. An empty first reply restarts the wait | `grpc_servers/gateway_servicer.py` · `GatewayServicer._run_dial_attempt` |
| Unanswered resumes re-dialed | 1 | ≥ 0 | `DIGITALKIN_GATEWAY_DIAL_BACK_SILENT_RESUME_REDIALS` | The next unanswered resume delivers the stream from its start | `grpc_servers/gateway_servicer.py` · `GatewayServicer._dial_consumer` |
| Dial-back idle | 300.0 s without module output | — | `DIGITALKIN_GATEWAY_DIAL_BACK_IDLE_TIMEOUT_S` | `DIAL_BACK_IDLE_TIMEOUT "dial-back idle timeout: no module output in 300s"`, written to Redis and sent; task cancelled (`grpc_service_error`); later outputs dropped; no re-dial | `grpc_servers/gateway_servicer.py` · `GatewayServicer._run_dial_attempt` |
| Dial-back lifetime | 3600.0 s | — | `DIGITALKIN_GATEWAY_DIAL_BACK_MAX_LIFETIME_S` | gRPC deadline of the BiDi. Before the first reply: `DIAL_BACK_RPC_ERROR "dial-back BiDi failed: [DEADLINE_EXCEEDED] dial-back BiDi hit the 3600s safety ceiling ..."`. After it: a cut, re-dialed with `stream.resume` | `grpc_servers/gateway_servicer.py` · `GatewayServicer._run_dial_attempt` |
| Close grace after `stream.end` | 2.0 s | — | `DIGITALKIN_GATEWAY_DIAL_BACK_CLOSE_GRACE_S` | The inbound side is closed | `grpc_servers/gateway_servicer.py` · `GatewayServicer._run_dial_attempt` |
| Re-dial window | 300.0 s from the first cut; a consumer that answers re-arms it | — | `DIGITALKIN_GATEWAY_DIAL_BACK_RECONNECT_WINDOW_S` | Gives up (also when the stream is gone or its length unreadable); the task is then cancelled (`grpc_service_error`) unless a `Stream` reader is attached | `grpc_servers/gateway_servicer.py` · `GatewayServicer._dial_consumer` |
| Re-dial delay | uniform 3.0-5.0 s, capped by the window left | — | `DIGITALKIN_GATEWAY_DIAL_BACK_RECONNECT_BACKOFF_BASE_S`, `_BACKOFF_MAX_S` | — | `grpc_servers/gateway_servicer.py` · `GatewayServicer._dial_consumer` |
| Consumer statuses that end re-dials | `FAILED_PRECONDITION`, `NOT_FOUND`, `INVALID_ARGUMENT` | fixed | — | No re-dial, warning "Consumer `<address>` refused the task for good, …" (error when it refuses the first dial before any reply) | `grpc_servers/gateway_servicer.py` · `GatewayServicer._run_dial_attempt` |
| `Stream` reader idle | 300.0 s | — | `DIGITALKIN_GATEWAY_STREAM_READ_IDLE_TIMEOUT_S` | `STREAM_IDLE_TIMEOUT "no stream output or EOS within 300s"` + `stream.end`, both seq 0 | `grpc_servers/gateway_servicer.py` · `GatewayServicer._consume_guarded` |
| Resume cursor `from_seq` on `Stream` | last stored seq + seq-less entries after it + 2 | — | — | `stream.error` `INVALID_ARGUMENT "seq out of range"` + `stream.end` | `grpc_servers/gateway_servicer.py` · `GatewayServicer.Stream`, `GatewayServicer._label_ceiling` |
| Resume cursor on a dial-back `stream.resume` | same bound | — | — | BiDi closed, no drain, no `stream.error`; a Redis error while bounding serves the resume unbounded | `grpc_servers/gateway_servicer.py` · `GatewayServicer._run_dial_attempt` |
| Module heartbeat | after 30.0 s of silence | > 0 | `DIGITALKIN_MODULE_HEARTBEAT_INTERVAL_S` | Writes `STATE_DELTA /run/heartbeatAt` with an open AG-UI run, else `stream.heartbeat`; a failed beat is logged as a warning "Heartbeat failed; …" and the next comes one interval later; runs from the start of the run (setup, preload and slot wait included) until `stream.end`, a runner `stream.error` or the end of the task | `core/task_manager/module_runner.py` · `ModuleRunner.run` |
| `AssociateTask` | — | — | — | The SDK gateway answers `UNIMPLEMENTED`; M2M child ids are minted by the backend | `grpc_servers/gateway_servicer.py` · `GatewayServicer.AssociateTask` |

`StartStream` answers `accepted=false` in this order: the SDK id check; `x-client-address`; a live session for the
task in this process (debug log); a `RedisError` on the claim (error log); a claim `RECLAIMED` or `TAKEN`; `MAX_STREAMS`
reached (claim released); a `RedisError` while seeding the stream (claim and session released). On an async
server, a proto rule aborts the RPC before any of them. (source: `grpc_servers/gateway_servicer.py` ·
`GatewayServicer.StartStream`)

`SendSignal` answers `success=false` when: no signal is set; the invalidation's cache handler raised; the
`task_id` is invalid; the task's claim belongs to another mission (`x-mission-id`; nothing published, no
tombstone); the task has no claim (the tombstone is kept and the cancel published); Redis fails; any other
exception. A cancel without `x-mission-id` is accepted and logged. An invalidation whose cross-process fan-out
fails stays local and still answers `true`. The response carries no reason: the cause is only in the gateway log.
(source: `grpc_servers/gateway_servicer.py` · `GatewayServicer.SendSignal`)

---

## Redis

Settings: `models/settings/redis.py` · `RedisSettings`, `RedisPoolSettings` (`DIGITALKIN_REDIS_`),
`RedisSignalSettings` (`DIGITALKIN_SIGNAL_`); stream retention in `models/settings/gateway.py` ·
`GatewayStreamSettings` (`DIGITALKIN_GATEWAY_STREAM_`). Every key carries a TTL.

| What | Default | Min / max | Env var or config key | Past the limit | Source |
|---|---|---|---|---|---|
| Stream `task:{id}:stream` TTL while running | 600 s, re-armed by every output | — | `DIGITALKIN_GATEWAY_STREAM_REDIS_STREAM_INITIAL_TTL` | The key expires: a reader ends on its idle timeout, a later `Stream` without a live session gets `NOT_FOUND "task not found"`, the re-dial loop gives up ("stream gone") | `core/task_manager/module_runner.py` · `ModuleRunner.run`; `grpc_servers/gateway_servicer.py` · `GatewayServicer.StartStream` |
| Stream and claim TTL after the end | 360 s | — | `DIGITALKIN_GATEWAY_STREAM_REDIS_STREAM_TTL` | Set at EOS and on a gateway fatal error; then the keys expire | `core/task_manager/module_runner.py` · `ModuleRunner.run`; `grpc_servers/gateway_servicer.py` · `GatewayServicer._emit_fatal_to_redis` |
| Stream length | about 1000 entries (`XADD MAXLEN ~`) | > 0 | `DIGITALKIN_GATEWAY_STREAM_REDIS_STREAM_MAXLEN` | Oldest entries trimmed: a replay from 0 starts later with a seq gap and may lack `stream.start`. The seed `stream.start` and the EOS writes do not trim | `core/task_manager/module_runner.py` · `ModuleRunner.run` |
| `XREAD` block / batch | 50 ms / 50 entries | block > 0 (0 blocks indefinitely; negative: redis `DataError`); keep below the socket timeout | `DIGITALKIN_GATEWAY_STREAM_STREAM_READ_BLOCK_MS`; batch fixed | — | `core/task_manager/redis/proto_streams.py` · `ProtoStreamReader.read_structs` |
| Corrupt stream entry | — | — | — | Dropped and logged per entry; the read goes on; a seq gap is logged | `core/task_manager/redis/proto_streams.py` · `ProtoStreamReader.read_structs` |
| Claim `idem:{id}` TTL | 3600 s, re-armed by every output | — | `DIGITALKIN_REDIS_IDEM_TTL` | Claim lost: the same `task_id` can start again | `core/task_manager/redis/redis_idempotency.py` · `RedisIdempotency.claim`; `core/task_manager/module_runner.py` · `ModuleRunner.run` |
| Cancel tombstone `cancel:{id}` | 600 s | — | `DIGITALKIN_GATEWAY_STREAM_REDIS_STREAM_INITIAL_TTL` (shared with the stream) | Binds a task the same mission starts later (any task, for a mission-less cancel): `stream.cancelled` before preload, or a cancel after it | `grpc_servers/gateway_servicer.py` · `GatewayServicer.SendSignal`; `core/task_manager/module_runner.py` · `ModuleRunner.run` |
| Cost outbox `outbox:cost`, `outbox:dead:cost` | 604800 s (7 days), re-armed by every write | > 0 | `DIGITALKIN_REDIS_OUTBOX_TTL` | Redis error on keep: warning "Unconfirmed cost write `<key>` not stored in Redis"; on bury or release: warning | `core/task_manager/redis/redis_outbox.py` · `RedisOutbox` |
| Connections per Redis client | 2000, halved: default pool 1000, blocking `XREAD` pool 1000. A module server runs two clients | > 0 | `DIGITALKIN_REDIS_POOL_SIZE`, `_POOL_SIZE_DEFAULT`, `_POOL_SIZE_BLOCKING` (0 = half) | `MaxConnectionsError "Too many connections"` (a redis `ConnectionError`), sent as `REDIS_UNAVAILABLE` | `core/task_manager/redis/redis_client.py` · `RedisClient.__init__` |
| Retries | default pool 0 (a resent `XADD` would duplicate a frame); blocking pool 3, exponential 0.01-0.5 s, on connection and timeout errors | ≥ 0 | `DIGITALKIN_REDIS_BLOCKING_READ_RETRIES` | The error surfaces: `REDIS_UNAVAILABLE` | `core/task_manager/redis/redis_client.py` · `RedisClient.__init__` |
| Socket timeout | 15.0 s | > 0 | `DIGITALKIN_REDIS_SOCKET_TIMEOUT` | `TimeoutError "Timeout reading from ..."`. A client-side timer: a blocked event loop trips it | `core/task_manager/redis/redis_client.py` · `RedisClient.__init__` |
| Connection health check | every 15 s | 0 disables | `DIGITALKIN_REDIS_HEALTH_CHECK_INTERVAL` | — | `core/task_manager/redis/redis_client.py` · `RedisClient.__init__` |
| Start-up PING | 5.0 s | — | `DIGITALKIN_REDIS_HEALTH_CHECK_TIMEOUT` | `RedisUnreachableError`: the gateway refuses to start | `core/task_manager/redis/redis_client.py` · `RedisClient.verify`; `grpc_servers/gateway_servicer.py` · `GatewayServicer.start` |
| Redis URL | `redis://localhost:6379/0` | non-empty | `DIGITALKIN_REDIS_URL` | Empty: `RuntimeError` at server start; no in-memory fallback | `grpc_servers/module_server.py` · `ModuleServer._register_gateway_servicer` |
| Signal listener reconnect | 0.1 s, doubling to 10 s | fixed | — | — | `core/task_manager/redis/redis_signal.py` · `SharedRedisListener._listen_loop` |

---

## gRPC client and server

### Client

Settings: `models/settings/client/client.py` · `ClientSettings` (`CLIENT_`), `models/settings/client/circuit_breaker.py`
· `CircuitBreakerSettings`, `models/settings/client/grpc.py` · `GrpcClientSettings`, `GrpcClientRetrySettings`.
Every `Grpc*` service strategy goes through `exec_grpc_query`; the graph client overrides some rows
([Knowledge graph](#knowledge-graph)).

| What | Default | Min / max | Env var or config key | Past the limit | Source |
|---|---|---|---|---|---|
| Deadline per attempt | 30.0 s, fresh on each attempt | ≥ 0 | `CLIENT_TIMEOUT` | `DEADLINE_EXCEEDED`, retried | `grpc_servers/utils/grpc_client_wrapper.py` · `GrpcClientWrapper.exec_grpc_query` |
| Retries (unary) | 2 (3 attempts) on `UNAVAILABLE`, `INTERNAL`, `DEADLINE_EXCEEDED` | ≥ 0 | `CLIENT_MAX_RETRIES` | `TransientServerError "[gRPC-client:<svc>.<rpc>] [<CODE>] <details> (after 3 attempts)"`. Any other status ends the call at once: `ServerError`; `PERMISSION_DENIED`: `PermissionDeniedError` | `grpc_servers/utils/grpc_client_wrapper.py` · `GrpcClientWrapper.exec_grpc_query` |
| Backoff | 50 ms × 2^i (50, 100 ms) | ≥ 0 | `CLIENT_BACKOFF_BASE_MS` | — | `grpc_servers/utils/grpc_client_wrapper.py` · `GrpcClientWrapper.exec_grpc_query` |
| Idempotency key | one `x-idempotency-key` per call, the same on every attempt; a caller's key wins | — | metadata | — | `grpc_servers/utils/grpc_client_wrapper.py` · `GrpcClientWrapper.exec_grpc_query` |
| Retries (server stream) | before the first frame only | — | `CLIENT_MAX_RETRIES` | After the first frame: `ServerError` | `grpc_servers/utils/grpc_client_wrapper.py` · `GrpcClientWrapper.exec_grpc_stream` |
| Retries (client stream) | none | fixed | — | The request iterator is consumed by the first attempt | `grpc_servers/utils/grpc_client_wrapper.py` · `GrpcClientWrapper.exec_grpc_client_stream` |
| `UploadFiles` deadline | 300.0 s per call of up to 100 files, never resent | > 0 | `CLIENT_UPLOAD_TIMEOUT` | First call: `FilesystemServiceError`; a later call: its files counted failed | `services/filesystem/grpc_filesystem.py` · `GrpcFilesystem.upload_files` |
| Circuit breaker, per service name | opens after 5 failed calls; half-open after 30.0 s | > 0 each, checked when the first breaker is built: `ValueError "fail_max must be > 0, got N"` | `CLIENT_CIRCUIT_BREAKER_FAIL_MAX`, `CLIENT_CIRCUIT_BREAKER_RESET_TIMEOUT` | Open: no RPC; unary `TransientServerError "... Circuit open for <svc>, retry after Xs"`, stream `ServerError`. Half-open lets one probe through; the others fail "probe in progress" | `grpc_servers/utils/circuit_breaker.py` · `CircuitBreaker.check`; `grpc_servers/utils/grpc_client_wrapper.py` · `GrpcClientWrapper.exec_grpc_query` |
| What the breaker counts | once per call, after its retries: `UNAVAILABLE`, `INTERNAL`, `DEADLINE_EXCEEDED`, `UNKNOWN` | fixed | — | Any other status (`RESOURCE_EXHAUSTED`, `PERMISSION_DENIED` included) counts as an answer and resets the streak. An outcome from an older epoch is ignored: only the probe closes the circuit | `grpc_servers/utils/grpc_client_wrapper.py` · `GrpcClientWrapper.exec_grpc_query`; `grpc_servers/utils/circuit_breaker.py` · `CircuitBreaker.record_success` |
| Breaker lifetime | until the service's last channel closes | — | — | All breakers dropped on a `CHANNELS` or `ALL` invalidation | `grpc_servers/utils/grpc_client_wrapper.py` · `GrpcClientWrapper.close_channel`; `grpc_servers/module_server.py` · `ModuleServer._invalidate_channels` |
| gRPC core retry | off; when on: 5 attempts, 0.1 s to 10 s, × 2.0, on `UNAVAILABLE`, `RESOURCE_EXHAUSTED`, `DEADLINE_EXCEEDED` | attempts 1-10; multiplier ≥ 1.0 | `CLIENT_GRPC_OPTIONS_ENABLE_RETRIES`, `CLIENT_GRPC_RETRY_MAX_ATTEMPTS`, `_INITIAL_BACKOFF`, `_MAX_BACKOFF`, `_BACKOFF_MULTIPLIER` | Out of bounds: `ValidationError` at settings load. When on, it stacks on the retry loop above | `models/grpc_servers/models.py` · `RetryPolicy` |
| Message size | 100 MiB send and receive (dial-back included) | ≥ 0 | `CLIENT_GRPC_OPTIONS_MAX_RECEIVE_MESSAGE_LENGTH`, `_MAX_SEND_MESSAGE_LENGTH` | `RESOURCE_EXHAUSTED` (gRPC core) | `models/settings/client/grpc.py` · `GrpcClientSettings` |
| Keepalive | ping every 15000 ms; ack within 5000 ms; min ping interval 10000 ms; pings without calls on | ≥ 0 | `CLIENT_GRPC_OPTIONS_KEEPALIVE_TIME`, `_KEEPALIVE_TIMEOUT`, `_MIN_PING_INTERVAL`, `_KEEPALIVE_PERMIT_WITHOUT_CALLS` | No ack: connection closed. Pinging faster than the server allows: `GOAWAY too_many_pings` (gRPC core) | `models/settings/client/grpc.py` · `GrpcClientSettings` |
| Reconnect and DNS | reconnect 1000 ms initial, 10000 ms max, 500 ms min; DNS re-resolution every 500 ms at most | ≥ 0 | `CLIENT_GRPC_OPTIONS_INITIAL_RECONNECT_MS`, `_MAX_RECONNECT_MS`, `_MIN_RECONNECT_MS`, `_DNS_RESOLUTION_MS` | — | `models/settings/client/grpc.py` · `GrpcClientSettings` |

### Server

Settings: `models/settings/server/server.py` · `ServerSettings` (`SERVER_`), `models/settings/server/grpc.py` ·
`GrpcServerSettings`.

| What | Default | Min / max | Env var or config key | Past the limit | Source |
|---|---|---|---|---|---|
| Concurrent RPCs | `os.cpu_count()` × 200 (host CPUs, not a container quota) | 0 fails async server creation: `ConfigurationError` | `SERVER_MAX_CONCURRENT_RPCS` | `RESOURCE_EXHAUSTED` (gRPC core) | `grpc_servers/_base_server.py` · `BaseServer._create_server` |
| Worker threads | async: `min(4, os.cpu_count())` migration threads; sync: 10 workers | 0 fails server creation: `ConfigurationError` | `SERVER_THREAD_POOL_WORKERS`, `SERVER_MAX_WORKERS` | — | `grpc_servers/_base_server.py` · `BaseServer._create_server` |
| Message size | 100 MiB send and receive | ≥ 0 | `SERVER_GRPC_OPTIONS_MAX_RECEIVE_MESSAGE_LENGTH`, `_MAX_SEND_MESSAGE_LENGTH` | `RESOURCE_EXHAUSTED` (gRPC core) | `models/settings/server/grpc.py` · `GrpcServerSettings` |
| Keepalive | ping every 120000 ms; ack within 20000 ms; client pings no closer than 10000 ms; unlimited pings without data; pings without calls allowed | ≥ 0 | `SERVER_GRPC_OPTIONS_KEEPALIVE_TIME`, `_KEEPALIVE_TIMEOUT`, `_MIN_PING_INTERVAL`, `_MAX_PINGS_WITHOUT_DATA`, `_KEEPALIVE_PERMIT_WITHOUT_CALLS` | A client pinging faster: `GOAWAY too_many_pings` (gRPC core) | `models/settings/server/grpc.py` · `GrpcServerSettings` |
| Request validation off the event loop | above 98304 B (96 KiB) | ≥ 0 | `SERVER_GRPC_VALIDATION_OFFLOAD_BYTES` | Larger unary requests are validated in a worker thread (async server only) | `grpc_servers/interceptors/validation.py` · `ValidationServerInterceptor` |
| Sync server mode | async | `sync`, `async` | `SERVER_CHANNEL_COMMUNICATION_MODE` | `sync` installs neither the proto validation nor the request-id interceptor | `grpc_servers/_base_server.py` · `BaseServer._create_server`; `grpc_servers/module_server.py` · `ModuleServer.__init__` |
| Shutdown | in-flight RPCs aborted at once (`grace=None`), then 10 s per task | — | `ModuleServer.stop_async(grace=)` | The SDK installs no SIGTERM handler | `grpc_servers/module_server.py` · `ModuleServer.stop_async` |

---

## M2M calls

Settings: `models/settings/gateway.py` · `GatewayM2MSettings` (`DIGITALKIN_M2M_`). A call runs through
`GrpcCommunication.call_module`.

| What | Default | Min / max | Env var or config key | Past the limit | Source |
|---|---|---|---|---|---|
| Outbound calls in flight per process | 200 | > 0 | `DIGITALKIN_M2M_CALL_MAX_CONCURRENT` | The call waits for a slot (next row) | `grpc_servers/m2m_call_registry.py` · `M2MCallRegistry.acquire_slot` |
| Slot wait | 30.0 s | — | `DIGITALKIN_M2M_CALL_ACQUIRE_TIMEOUT_S` | `M2MAtCapacityError "call slot not acquired within 30.0s (max_concurrent=200)"` | `grpc_servers/m2m_call_registry.py` · `M2MCallRegistry.acquire_slot` |
| Breaker per target `host:port` | opens after 5 failures; half-open after 30.0 s; 256 targets kept (LRU) | > 0 each: `ValueError` when the breaker is built | `DIGITALKIN_M2M_CALL_BREAKER_FAIL_MAX`, `DIGITALKIN_M2M_CALL_BREAKER_RESET_TIMEOUT_S` | `M2MTargetUnavailable "circuit breaker open for <host:port>"`; half-open lets one probe through; a reaped call counts as a failure. Each outcome carries the breaker epoch read when the call was admitted: one from before a state change neither closes an open circuit nor extends its open window | `grpc_servers/m2m_call_registry.py` · `M2MCallRegistry.breaker_for`, `M2MCallRegistry._sweep_loop`; `services/communication/grpc_communication.py` · `GrpcCommunication.call_module` |
| `AssociateTask` deadline | 5.0 s per attempt | — | `DIGITALKIN_M2M_CALL_ASSOCIATE_TIMEOUT_S` | No answer confirmed the child id: `TransientServerError`; a final status: `ServerError`. No call starts | `services/communication/grpc_communication.py` · `GrpcCommunication.call_module` |
| Wait per output | 120.0 s (also the `StartStream` deadline) | — | `DIGITALKIN_M2M_CALL_TIMEOUT_S` | `M2MCallTimeout "call_module timed out after 120.0s waiting for output ..."`, target task cancelled. `StartStream`: `AioRpcError` | `services/communication/grpc_communication.py` · `GrpcCommunication.call_module` |
| Lease without a reader | 300.0 s, renewed by every item read | — | `DIGITALKIN_M2M_CALL_TTL_S` | The sweeper reaps the entry, ends the call and counts a breaker failure; the caller's next read raises `RuntimeError "... reaped past its TTL before stream.end"` and cancels the target | `grpc_servers/m2m_call_registry.py` · `M2MCallRegistry._sweep_loop`; `services/communication/grpc_communication.py` · `GrpcCommunication.call_module` |
| Sweep period | 30.0 s | — | `DIGITALKIN_M2M_CALL_SWEEPER_INTERVAL_S` | — | `grpc_servers/m2m_call_registry.py` · `M2MCallRegistry._sweep_loop` |
| Resume grace after a cut dial-back | 10.0 s | ≥ 0; keep below the wait per output | `DIGITALKIN_M2M_CALL_RESUME_GRACE_S` | `RuntimeError "call to <target> cut and not resumed before stream.end"`, target cancelled, warning "Call to `<target>` ended: its dial-back did not resume within 10 s" | `grpc_servers/m2m_call_registry.py` · `M2MCallRegistry._close_unresumed` |
| Output queue per call | 1024 items | > 0 | `DIGITALKIN_M2M_CALL_QUEUE_MAXSIZE` | A full queue holds the output up to the wait per output, then drops it, logged by kind, seq and size: warning "Output of `<target>` dropped, …" | `grpc_servers/m2m_call_registry.py` · `M2MCallRegistry._hold`, `M2MCallRegistry.handle_dial_back_receive` |
| Cancel signal to the target (caller cancelled, output timeout, cut or reaped call) | 2.0 s | — | `DIGITALKIN_M2M_CALL_CANCEL_SIGNAL_TIMEOUT_S` | A failure is only logged | `services/communication/grpc_communication.py` · `GrpcCommunication.call_module` |
| Metadata forwarded on `StartStream` | keys `[0-9a-z_.-]+`, printable ASCII values | — | — | A bad header is dropped (its value never logged); `x-client-address` is replaced | `services/communication/grpc_communication.py` · `GrpcCommunication.call_module` |
| Schema reads | 30 s each, 5 in parallel | — | `CLIENT_TIMEOUT` | Raw `AioRpcError`, no retry, no breaker; an `OperationError` becomes `CommunicationServiceError` | `services/communication/grpc_communication.py` · `GrpcCommunication.get_module_schemas` |
| Preconditions | — | — | — | `RuntimeError`: no `M2MCallRegistry`, no `gateway_backend_config`, no parent task id, an empty or foreign `AssociateTask` answer, `StartStream` not accepted | `services/communication/grpc_communication.py` · `GrpcCommunication.call_module` |

---

## Module and setup

### Triggers and registration

| What | Default | Min / max | Env var or config key | Past the limit | Source |
|---|---|---|---|---|---|
| Trigger `protocol` field | — | a `Literal` | — | `PydanticUserError` "needs field 'protocol' to be of type Literal" at `discover()` | `models/module/base_types.py` · `DataTrigger` |
| Tool trigger `display_name` | None | required on `ToolModule` triggers with a `Literal` protocol | — | `TypeError "<Module>: trigger(s) without display_name: <protocols>"` at class definition | `modules/tool_module.py` · `ToolModule.__init_subclass__` |
| Unknown protocol, gateway path | — | — | — | `stream.error` `INPUT_VALIDATION_ERROR` before preload; AG-UI modules get `RUN_ERROR` `INPUT_INVALID` first | `core/task_manager/module_runner.py` · `ModuleRunner.run` |
| Declared protocol with no registered handler, direct `run()` | — | — | — | `ValueError "No handler for protocol 'x'"`, sent as `MODULE_FAILED` | `utils/package_discover.py` · `ModuleDiscoverer.get_trigger` |
| Discovery file pattern | `*_trigger.py` | ends in `.py`; no `..`, `/`, `\`, NUL, `**/` | `ModuleDiscoverer(file_pattern=)` | `UnsafePackageError` | `utils/package_discover.py` · `ModuleDiscoverer._validate_file_pattern` |
| Discovery file size | 1 MiB | — | `ModuleDiscoverer(max_file_size=)` | File skipped, error "Trigger file … refused: … bytes, … at most (max_file_size)" | `utils/package_discover.py` · `ModuleDiscoverer._validate_module_path` |
| Discovery packages | — | a non-empty list of identifiers | `ModuleDiscoverer(packages=)` | `DiscoveryError` or `UnsafePackageError`; an unimportable package is logged and yields no handler | `utils/package_discover.py` · `ModuleDiscoverer._validate_package_name` |
| Skipped files | `test_*`, `*_test`, `conftest`, `__pycache__` | fixed | — | Skipped, debug log | `utils/package_discover.py` · `ModuleDiscoverer._process_module` |
| Registry description | — | non-empty | `description` or `metadata["description"]` | `ValueError "... must define a non-empty 'description' for registry indexing"` | `modules/_base_module.py` · `BaseModule.build_registry_documentation` |
| Module id | `""` | — | `DIGITALKIN_MODULE_ID`, `metadata["module_id"]` | Empty: remote registration refused | `grpc_servers/module_server.py` · `ModuleServer._init_and_register` |
| Session ids | — | `job_id`, `mission_id`, `setup_id`, `setup_version_id` required | — | `ValueError` | `models/module/module_context.py` · `Session.__init__` |
| Timezone | `Europe/Paris` | an IANA name | `DIGITALKIN_MODULE_TIMEZONE` | Unknown: `ZoneInfoNotFoundError` in every task's context | `models/module/module_context.py` · `Session.__init__` |
| `-d` / `--dev-mode` | — | `LOCAL`, `REMOTE` | `SERVICE_MODE` | Any other value: argparse exits with status 2 | `grpc_servers/module_servicer.py` · `ModuleServicer._add_parser_args`; `utils/development_mode_action.py` · `DevelopmentModeMappingAction.__call__` |

### Setup content

`GrpcSetup` and `DefaultSetup` apply the size and number checks on every create and update. The registry toolkits
check a whole setup against the module's setup schema (`SetupContentValidator.validate`) before writing it, except for a service or when the schema cannot be fetched
(source: `community/agno/toolkits/registry/base.py` · `RegistryActionCtx.validate_content`). At task start the
runner validates the setup against the setup model.

| What | Default | Min / max | Env var or config key | Past the limit | Source |
|---|---|---|---|---|---|
| `output_format_spec` | — | under 4096 chars | — | `ValueError "... must stay under 4096 or the setup breaks"` | `utils/setup_content_validator.py` · `SetupContentValidator.reject_oversized_output_format_spec` |
| Setup documentation | `""` | ≤ 300 chars | — | `ValueError "documentation is N characters; the protocol caps it at 300"` | `utils/setup_content_validator.py` · `SetupContentValidator.reject_oversized_documentation` |
| NaN, Infinity | — | refused | — | `ValueError` | `utils/setup_content_validator.py` · `SetupContentValidator.reject_non_finite_numbers` |
| Control characters in text | — | below 0x20 refused, except tab, LF, CR | — | `ValueError` | `utils/setup_content_validator.py` · `SetupContentValidator.reject_control_chars` |
| Keys | — | any char below 0x20 (tab, LF, CR included) or above 0xFFFF refused | — | `ValueError` | `utils/setup_content_validator.py` · `SetupContentValidator.reject_unsafe_keys` |
| Escapes written out as characters | — | all-ASCII text with no real newline holding `\uXXXX` or two or more literal `\n` | `services_manager` argument `literal_escapes=true` skips the check | `ValueError "... escape sequences written out as characters ..."`. Applied by the `services_manager` toolkit only | `utils/setup_content_validator.py` · `SetupContentValidator.reject_escaped_text`; `community/agno/toolkits/registry/services/action.py` · `GenerateServiceAction._write` |
| JSON Schema keywords enforced | — | number `minimum`, `maximum`, `exclusiveMinimum`, `exclusiveMaximum`, `multipleOf`; string `minLength`, `maxLength`, `pattern` (Rust regex, else Python `re`, else not enforced); array `minItems`, `maxItems`; object `minProperties`, `maxProperties` | — | `ValueError` naming the field | `utils/setup_content_validator.py` · `SetupContentValidator._constraints` |
| `enum`, `const` | — | a closed `Literal`; bool and number kept apart | — | `ValueError` | `utils/setup_content_validator.py` · `SetupContentValidator._literal_type` |
| Unions | — | `anyOf`, `oneOf`, type lists; `discriminator.propertyName` makes a tagged union; `$ref` and `$defs` resolved (a cycle is typed `dict`); a one-member `allOf` | — | `ValueError` | `utils/setup_content_validator.py` · `SetupContentValidator._py_type` |
| Extra keys | refused | allowed when `additionalProperties` is true or a schema | — | `ValueError` | `utils/setup_content_validator.py` · `SetupContentValidator._mapping_type` |
| Conditional fields | — | a `ConditionalSchemaMixin` `allOf` `if`/`then` enforces `then.required`; other conditionals make their fields optional | — | `ValueError` | `utils/setup_content_validator.py` · `SetupContentValidator._sdk_condition` |
| Hidden fields | — | refused as extra keys when the schema omits them | — | `ValueError`; the registry toolkit leaves out of the check the undeclared top-level keys equal to the stored value | `utils/setup_content_validator.py` · `SetupContentValidator.validate`; `community/agno/toolkits/registry/base.py` · `RegistryActionCtx.validate_content` |
| Setup against the setup model at task start | — | — | — | `stream.error` `SETUP_VALIDATION_ERROR "setup validation failed for <setup_id>: missing_fields=[...]"` | `core/task_manager/module_runner.py` · `ModuleRunner.run` |

### Setup cache, tool cache and tool references

| What | Default | Min / max | Env var or config key | Past the limit | Source |
|---|---|---|---|---|---|
| Setup cache | 100 entries, oldest evicted; TTL 600.0 s | > 0 (0 breaks: `StopIteration` surfacing as `RuntimeError`) | `DIGITALKIN_MODULE_SERVICER_SETUP_CACHE_MAX`, `DIGITALKIN_MODULE_SERVICER_SETUP_CACHE_TTL` | Expired entry re-fetched | `grpc_servers/module_servicer.py` · `ModuleServicer._cache_setup`, `ModuleServicer.resolve_setup` |
| Tool cache per setup | same maximum as the setup cache; TTL 600.0 s | — | `DIGITALKIN_MODULE_SERVICER_SETUP_CACHE_MAX`, `DIGITALKIN_GATEWAY_QUEUE_TOOLKIT_CACHE_TTL_S` | Oldest evicted, warning "Tool cache full (…)"; a `TOOLS` invalidation flushes the setup's entry | `grpc_servers/module_servicer.py` · `ModuleServicer.set_tool_cache` |
| Tool resolution | 10.0 s per tool | — | `DIGITALKIN_MODULE_TOOL_RESOLVE_TIMEOUT` | Tool left out, logged | `models/module/tool_reference.py` · `ToolReference.resolve` |
| `ToolSelection.triggers` | no default; `{}` turns the whole tool on; a bare setup id gets `{}` | ≤ 100 entries | — | `ValidationError`; a selection row without triggers is refused | `models/module/tool_reference.py` · `ToolSelection`, `ToolReference._drop_blank_selections` |
| Tools in a `tool_reference_input` field | min 0, max 0 (unlimited) | `min_tools` > 0 makes the field required | `tool_reference_input(min_tools=, max_tools=)` | `ValueError "At least N tools required, got C"` or `"At most N tools allowed, got C"` | `models/module/tool_reference.py` · `tool_reference_input` |

### Dynamic schemas

| What | Default | Min / max | Env var or config key | Past the limit | Source |
|---|---|---|---|---|---|
| `get_clean_model` cache | 64 entries, FIFO | fixed | — | Oldest evicted; `force=True` neither reads nor writes it; a `MODELS` invalidation clears it | `models/module/setup_types.py` · `SetupModel.get_clean_model` |
| Fetchers under `get_clean_model(force=True)` | no time bound | — | — | Fetcher errors are kept out (`resolve_safe`); the field keeps its declared extras | `models/module/setup_types.py` · `SetupModel._refresh_field_schema` |
| `DynamicSchemaResolver.resolve` | no timeout | — | — | The first fetcher exception propagates unchanged; the other fetchers keep running | `utils/dynamic_schema.py` · `DynamicSchemaResolver.resolve` |
| `DynamicSchemaResolver.resolve_safe` | `budget=None` | seconds | `budget=` | Never raises; fetchers still running at the budget are cancelled and recorded as `TimeoutError` in `errors` | `utils/dynamic_schema.py` · `DynamicSchemaResolver.resolve_safe` |

### Other module bounds

| What | Default | Min / max | Env var or config key | Past the limit | Source |
|---|---|---|---|---|---|
| `ToolHttpClient` | 30 s per attempt; body 10 000 000 bytes; 2 resends; waits a `Retry-After` up to 30 s; 5 redirects | constructor arguments | `ToolHttpClient(timeout_s=, max_bytes=, retries=, max_retry_wait_s=, max_redirects=)` | Resent: 429 for any method; 502, 503, 504 and transport errors only for GET, HEAD, OPTIONS, PUT, DELETE; 500 never. Every failure is a `ToolError` naming method and path, `retryable` true for 408, 425, 429 and 5xx | `modules/tool_http.py` · `ToolHttpClient.request` |
| File-history flush | 10 pending files | — | `DIGITALKIN_MODULE_FILE_HISTORY_FLUSH_THRESHOLD` | Flushed | `mixins/file_history_mixin.py` · `FileHistoryMixin.append_files_history` |
| `stop()` cleanup | — | over 1000 ms logged | fixed | Cleanup errors logged; `stop()` always ends with `stream.end` | `modules/_base_module.py` · `BaseModule.stop` |

---

## Services

Every `Grpc*` strategy inherits the [client](#client) deadlines, retries and breaker. On top:

- The secret, filesystem and user-profile strategies raise their own error class (`SecretServiceError`,
  `FilesystemServiceError`, `UserProfileServiceError`) for a failed call, not `TransientServerError` (source:
  `grpc_servers/utils/grpc_error_handler.py` · `GrpcErrorHandlerMixin.handle_grpc_errors`).
- `GrpcSecret` and `GrpcUserProfile` share `service_name="UserProfileService"`, so one breaker (source:
  `services/secret/grpc_secret.py` · `GrpcSecret`).
- An unknown strategy name raises `ValueError "Strategy <name> not found in ServicesConfig."` (source:
  `services/services_config.py` · `ServicesConfig.init_strategy`).
- Backend quotas (storage rows and payload size, for instance) are the backend's: they reach the SDK as a status
  (`RESOURCE_EXHAUSTED` becomes a `ServerError` or the service's error class and leaves the breaker closed).

The local `Default*` strategies are deprecated, `DefaultGraph` and `DefaultIdentity` excepted; their known differences
from the remote `Grpc*` strategies are in [Local vs remote](#local-vs-remote).

### Storage

| What | Default | Min / max | Env var or config key | Past the limit | Source |
|---|---|---|---|---|---|
| Collection schema | `mission` always registered | — | `services_config_params["storage"]["config"]` | Unregistered: `ValueError "No schema registered for collection '<c>'"`. Invalid: `ValueError "Validation failed for '<c>': <path>: <msg>"` (input never quoted) | `services/storage/storage_strategy.py` · `StorageStrategy._validate_data` |
| Context | `MISSIONS` | `MISSIONS`, `SETUP`; `USERS` for listing | — | `UNSPECIFIED`, `ORGANIZATIONS`: `ValueError`, no RPC | `services/storage/storage_strategy.py` · `StorageStrategy._resolve_context` |
| `data_type` | `OUTPUT` | a `DataType` member | — | `ValueError "Invalid data type ..."` | `services/storage/storage_strategy.py` · `StorageStrategy.store` |
| `record_id` | uuid4 hex when empty | proto 1-255 chars | — | See [Local vs remote](#local-vs-remote) | `services/storage/storage_strategy.py` · `StorageStrategy.store` |
| `collection` name | — | proto 1-255 chars | — | See [Local vs remote](#local-vs-remote) | proto `CreateRecordRequest` |
| List page size | 0 becomes 20 | 100: larger is lowered with warning "Listing of collection … limited to 100 records" | — | Negative: see [Local vs remote](#local-vs-remote) | `services/storage/storage_strategy.py` · `StorageStrategy.list_page` |
| Visibility filter | none | proto ≤ 16 items | — | `UNSPECIFIED` dropped, debug log | `services/storage/storage_strategy.py` · `StorageStrategy.list_page` |
| Stored visibility | `UNSPECIFIED` becomes `PRIVATE` | — | — | — | `services/storage/default_storage.py` · `DefaultStorage._store` |
| Read of an absent record | — | — | — | `None` (remote: on `NOT_FOUND`); other failures `StorageServiceError`; `PERMISSION_DENIED` `PermissionDeniedError` | `services/storage/grpc_storage.py` · `GrpcStorage._read` |
| Update of an absent record | — | — | — | `None` | `services/storage/grpc_storage.py` · `GrpcStorage._update`; `services/storage/default_storage.py` · `DefaultStorage._update` |
| Record lock | per strategy instance, per (context, collection, `record_id`) | — | — | Another instance is not serialised | `services/storage/storage_strategy.py` · `StorageStrategy._record_lock` |

### Cost

| What | Default | Min / max | Env var or config key | Past the limit | Source |
|---|---|---|---|---|---|
| Cost config | required | — | `services_config_params["cost"]["config"]` | Absent: `TypeError` at module construction | `services/cost/default_cost.py` · `DefaultCost.__init__`; `services/cost/grpc_cost.py` · `GrpcCost.__init__` |
| Config name | — | declared in the config | — | `CostServiceError "Cost config <n> not found in the configuration."` | `services/cost/default_cost.py` · `DefaultCost.add`; `services/cost/grpc_cost.py` · `GrpcCost.add` |
| Quantity | — | ≥ 0, finite | — | See [Local vs remote](#local-vs-remote) | `services/cost/default_cost.py` · `DefaultCost.add` |
| Cost name, unit | — | proto name 1-255, unit 1-64 | — | See [Local vs remote](#local-vs-remote) | proto `CreateCostRequest` |
| Unconfirmed cost | parked in memory (no cap) and in the Redis outbox when wired | — | — | Resent after the next confirmed cost, at `flush` (before `stream.end`) and at `close`. `UNAUTHENTICATED` on a resend: dead letter (unbillable) | `services/cost/grpc_cost.py` · `GrpcCost._resend_parked` |
| Flush and close budget | 10.0 s each | ≥ 0 | `CLIENT_COST_FLUSH_TIMEOUT` | Warning "Resend of the parked costs stopped after …"; the rest stays parked or goes to the outbox | `services/cost/grpc_cost.py` · `GrpcCost.flush`, `GrpcCost.close` |
| Answer check | — | — | — | The service answered another cost: `CostServiceError`; no outcome: `CostServiceError` | `services/cost/grpc_cost.py` · `GrpcCost._create` |
| Listing | pages of 100 | fixed | — | Stops on the total, a short page or a repeated page (warning); `UNSPECIFIED` or unknown cost types dropped | `services/cost/grpc_cost.py` · `GrpcCost._list_all` |
| `set_cost_config` | — | proto ≤ 100 configs, unique names, rate > 0 and finite, description ≤ 1000 | — | See [Local vs remote](#local-vs-remote) | `services/cost/default_cost.py` · `DefaultCost.set_cost_config`; `services/cost/grpc_cost.py` · `GrpcCost.set_cost_config` |
| Cost limits | none | — | input field `cost_limits` | `check_limit` returns `False`; `add` still records the cost; the one that passes the limit is logged "Cost … recorded past the … limit" (warning) | `services/cost/default_cost.py` · `DefaultCost.check_limit`, `DefaultCost.add`; `services/cost/grpc_cost.py` · `GrpcCost.check_limit` |
| Outbox recovery | once per server start, in the background | — | — | Failure logged "Cost outbox recovery failed"; cancelled at stop | `core/job_manager/single_job_manager.py` · `SingleJobManager._recover_costs` |

### Filesystem

| What | Default | Min / max | Env var or config key | Past the limit | Source |
|---|---|---|---|---|---|
| Context | `MISSIONS` | `MISSIONS`, `SETUP`; `USERS` for listing only | — | `ORGANIZATIONS`, or `USERS` outside a listing: `FilesystemServiceError`, no RPC | `services/filesystem/filesystem_strategy.py` · `FilesystemStrategy._check_context` |
| Upload batch | — | proto 1-100 files per call, unique names | `CLIENT_UPLOAD_TIMEOUT` (300 s per call) | Duplicate names: `FilesystemServiceError` for the whole batch. Remote: 100 files per call, each call sent once; the first call failing raises, files of a later failed call are counted failed | `services/filesystem/filesystem_strategy.py` · `FilesystemStrategy._check_names`; `services/filesystem/grpc_filesystem.py` · `GrpcFilesystem.upload_files` |
| Upload context | always `MISSIONS` | — | — | — | `services/filesystem/grpc_filesystem.py` · `GrpcFilesystem.upload_files` |
| File name | — | proto 1-255 chars, pattern `^[^.]*([.][^.]+)*[.]?$` | — | See [Local vs remote](#local-vs-remote) | `services/filesystem/default_filesystem.py` · `DefaultFilesystem._file_path` |
| Content | — | ≥ 1 byte | — | Local `FilesystemServiceError "File <n> is empty ..."`; remote: proto rule | `services/filesystem/default_filesystem.py` · `DefaultFilesystem.upload_files` |
| Existing name | `replace_if_exists=False` | — | — | Local `FilesystemServiceError "File with name <n> already exists."` | `services/filesystem/default_filesystem.py` · `DefaultFilesystem.upload_files` |
| Content type | `application/octet-stream` | proto 1-255 chars | — | — | `services/filesystem/grpc_filesystem.py` · `GrpcFilesystem.upload_files` |
| Untyped file | sent as `OTHER` | — | — | — | `services/filesystem/grpc_filesystem.py` · `GrpcFilesystem.upload_files` |
| Metadata model | `FileUploadMetadata` | — | `services_config_params["filesystem"]["config"]["metadata_model"]` | Invalid metadata: `FilesystemServiceError "Invalid metadata for file ..."` | `services/filesystem/filesystem_strategy.py` · `FilesystemStrategy._validate_metadata` |
| List page | 100 | 1-100; offset ≥ 0 | — | See [Local vs remote](#local-vs-remote) | `services/filesystem/default_filesystem.py` · `DefaultFilesystem.get_files` |
| Order | none (`iter_files`: `created_at`) | proto one key, ≤ 64 chars `[a-z][a-z0-9_]*`; local: `name`, `size_bytes`, `created_at`, `updated_at` | — | See [Local vs remote](#local-vs-remote) | `services/filesystem/grpc_filesystem.py` · `GrpcFilesystem.get_files` |
| Status filter | every status but `DELETED` | — | — | See [Local vs remote](#local-vs-remote) | `services/filesystem/grpc_filesystem.py` · `GrpcFilesystem._filter_to_proto` |
| Filter lists | — | proto ids and names ≤ 1000, types and visibilities ≤ 16 | — | Remote only | proto `FileFilter` |
| Update | — | new name 1-255 + pattern; content type 1-255; content ≥ 1 byte | — | An unknown or `UNSPECIFIED` status or type means no change | `services/filesystem/default_filesystem.py` · `DefaultFilesystem.update_file`; `services/filesystem/grpc_filesystem.py` · `GrpcFilesystem.update_file` |
| Delete | soft | the filter names ids, names or a prefix | — | Otherwise local `FilesystemServiceError`, remote proto rule. Ids sent 100 per call; a name or prefix deletion is resent until it makes no progress | `services/filesystem/grpc_filesystem.py` · `GrpcFilesystem.delete_files` |

### Registry

| What | Default | Min / max | Env var or config key | Past the limit | Source |
|---|---|---|---|---|---|
| Search page | limit 20, offset 0 | limit 1-100; offset ≥ 0 | — | `RegistryServiceError` (local "Search page out of range ..."; remote: the registry's refusal) | `services/registry/default_registry.py` · `DefaultRegistry._check_page`; `services/registry/grpc_registry.py` · `GrpcRegistry.search` |
| Search deadline | 10.0 s per attempt | — | `DIGITALKIN_REGISTRY_SEARCH_TIMEOUT_S` | `RegistryServiceError`, logged "gRPC call RegistryService.… failed: [DEADLINE_EXCEEDED] …" | `services/registry/grpc_registry.py` · `GrpcRegistry.search` |
| `module_type` filter | — | a `RegistryModuleType` name | — | Unknown: `KeyError`; `UNSPECIFIED`: `ValueError`; no RPC | `services/registry/default_registry.py` · `DefaultRegistry.search`; `services/registry/grpc_registry.py` · `GrpcRegistry.search` |
| Setup search filters | statuses: all but `ARCHIVED` | proto ≤ 16 types, statuses, visibilities; ≤ 100 ids; ≤ 50 tags of 1-64 chars; query ≤ 1000 chars | — | `UNSPECIFIED`: `ValueError` | `services/registry/default_registry.py` · `DefaultRegistry.search_setups` |
| `register` | — | port 1-65535; proto address ≤ 253, version 1-128, documentation ≤ 65536, seven schemas required | — | See [Local vs remote](#local-vs-remote) | `services/registry/default_registry.py` · `DefaultRegistry.register`; `services/registry/grpc_registry.py` · `GrpcRegistry.register` |
| `discover_by_id` | — | — | — | `NOT_FOUND`: `RegistryModuleNotFoundError` | `services/registry/grpc_registry.py` · `GrpcRegistry.discover_by_id` |
| `get_setup` | — | — | — | Absent or archived: `None` | `services/registry/grpc_registry.py` · `GrpcRegistry.get_setup` |
| Heartbeat | never sent by the SDK | — | — | — | `services/registry/grpc_registry.py` · `GrpcRegistry.heartbeat` |
| Readiness at start | 1 s health check | — | `deadline` argument | The module server refuses to start | `services/registry/grpc_registry.py` · `GrpcRegistry.wait_for_ready`; `grpc_servers/module_server.py` · `ModuleServer._init_and_register` |

### Setup

The setup strategy is chosen by `ModuleServicer`, outside `ServicesConfig`. Content checks are under
[Setup content](#setup-content).

| What | Default | Min / max | Env var or config key | Past the limit | Source |
|---|---|---|---|---|---|
| Page size | None or 0 becomes 20 | 100 (larger is lowered) | — | Negative: `ValueError` | `services/setup/setup_strategy.py` · `SetupStrategy.page_limit` |
| Page offset | 0 | ≥ 0 | — | See [Local vs remote](#local-vs-remote) | `services/setup/default_setup.py` · `DefaultSetup.list_setups` |
| Name | — | 1-255 chars | — | Empty: `ValueError`; over 255: see [Local vs remote](#local-vs-remote) | `services/setup/grpc_setup.py` · `GrpcSetup.create_setup` |
| Version label | local: `1.0.0`, then `1.0.<n>` | 1-128 chars | — | See [Local vs remote](#local-vs-remote) | `services/setup/default_setup.py` · `DefaultSetup.create_setup`, `DefaultSetup.create_setup_version` |
| `structure_key` | — | proto 1-1024 chars | — | Absent path: `SetupNotFoundError` | `services/setup/default_setup.py` · `DefaultSetup.get_setup`; `services/setup/grpc_setup.py` · `GrpcSetup.get_setup` |
| Status, visibility | — | defined members; scope public, private or internal | — | `UNSPECIFIED` status or another scope: `ValueError` | `services/setup/default_setup.py` · `DefaultSetup.list_setups`, `DefaultSetup.change_visibility` |
| Not found | — | — | — | `SetupNotFoundError` (a `SetupServiceError` and a `LookupError`) | `services/setup/grpc_setup.py` · `GrpcSetup.get_setup` |
| Delete | archives | — | — | `True` again on an archived setup, `False` when absent | `services/setup/default_setup.py` · `DefaultSetup.delete_setup` |

### User profile and secret

| What | Default | Min / max | Env var or config key | Past the limit | Source |
|---|---|---|---|---|---|
| `get_user_profile` | — | — | — | `NOT_FOUND`: `None`; another error: `UserProfileServiceError`; `PERMISSION_DENIED`: `PermissionDeniedError` | `services/user_profile/grpc_user_profile.py` · `GrpcUserProfile.get_user_profile` |
| `check_resource_access` ids | — | proto prefixes `setups:`, `modules:`, `missions:`, `storage:`, `files:` | — | See [Local vs remote](#local-vs-remote) | `services/user_profile/grpc_user_profile.py` · `GrpcUserProfile.check_resource_access` |
| `caller_role` | `ORG_MEMBER` without a profile | — | — | Cached per strategy instance once a profile is read | `services/user_profile/user_profile_strategy.py` · `UserProfileStrategy.caller_role` |
| `get_secret` | — | — | the user profile's params when none are set | `NOT_FOUND`: `None`; `FAILED_PRECONDITION`: `SecretServiceError` | `services/secret/grpc_secret.py` · `GrpcSecret.get_secret` |
| `add_secret` (local only) | — | a flat `str` to `str` dict | — | `ValueError "A secret is a flat dict of strings ..."` (types logged, never values) | `services/secret/default_secret.py` · `DefaultSecret.add_secret` |
| Identity | `"default_identity"` in both modes | — | — | — | `services/identity/default_identity.py` · `DefaultIdentity.get_identity` |

### Local vs remote

`DefaultStorage`, `DefaultCost`, `DefaultFilesystem`, `DefaultRegistry`, `DefaultCommunication`, `DefaultUserProfile`,
`DefaultSecret` and `DefaultSetup` are deprecated: building or subclassing one raises a `DeprecationWarning` (PEP 702),
and they are no longer kept equal to the services. Use the `Grpc*` strategy, or `SERVICE_MODE=remote` (the
`ModuleSettings` default, which builds none of them). The rows below are known gaps, not a parity target.
`DefaultGraph`, the local graph engine kept aligned on the graph service, and `DefaultIdentity`, used in both modes,
are not deprecated (source: `services/storage/default_storage.py` · `DefaultStorage`; `services/services_config.py` ·
`ServicesConfig`).

| Service | Case | Local (`Default*`) | Remote (`Grpc*`) | Source |
|---|---|---|---|---|
| Storage | `record_id` over 255 chars | accepted | service `INVALID_ARGUMENT`: `StorageServiceError` | `services/storage/storage_strategy.py` · `StorageStrategy.store` |
| Storage | `collection` outside 1-255 chars | accepted | service refusal | proto `CreateRecordRequest` |
| Storage | negative list limit or offset | `ValueError` | sent as is; service refusal: `StorageServiceError` | `services/storage/default_storage.py` · `DefaultStorage._list`; `services/storage/grpc_storage.py` · `GrpcStorage._list_page` |
| Storage | empty payload | `StorageServiceError "<c>: [INVALID_ARGUMENT] Data cannot be empty"` | service refusal | `services/storage/default_storage.py` · `DefaultStorage._as_stored` |
| Storage | write under `USERS` | `PermissionDeniedError "<ctx> is a read-only cross-owner scope: ..."` | sent to the service | `services/storage/default_storage.py` · `DefaultStorage._store` |
| Storage | `remove` | `False` only when absent | `False` on any failure but `PERMISSION_DENIED`, logged | `services/storage/default_storage.py` · `DefaultStorage._remove`; `services/storage/grpc_storage.py` · `GrpcStorage._remove` |
| Storage | `remove_collection` | always `True` | `False` on a failure or any failed record | `services/storage/default_storage.py` · `DefaultStorage._remove_collection`; `services/storage/grpc_storage.py` · `GrpcStorage._remove_collection` |
| Storage | where records live | `<mission_id>_local_storage.json` and `<setup_version_id>_local_storage.json` in the working directory; a damaged file is moved to `.bak` | storage service | `services/storage/default_storage.py` · `DefaultStorage._load_from_file` |
| Cost | quantity not a finite number ≥ 0 | `CostServiceError "Cost <n> refused: quantity ... is not a finite number >= 0"` | proto rule: `ServerError` | `services/cost/default_cost.py` · `DefaultCost.add` |
| Cost | cost name already used in the mission | `CostServiceError "... already exists in mission ..."` | sent (each cost has its own key) | `services/cost/default_cost.py` · `DefaultCost.add`; `services/cost/grpc_cost.py` · `GrpcCost.add` |
| Cost | unit outside 1-64 chars | accepted | proto rule | proto `CreateCostRequest` |
| Cost | `set_cost_config` | `CostServiceError` on a duplicate name or a rate not finite and > 0 | per its docstring, the Horizon backend answers `UNIMPLEMENTED`: `ServerError` | `services/cost/default_cost.py` · `DefaultCost.set_cost_config`; `services/cost/grpc_cost.py` · `GrpcCost.set_cost_config` |
| Cost | outbox recovery at start | nothing to recover | resends what a stopped process left | `services/cost/grpc_cost.py` · `GrpcCost.recover` |
| Filesystem | file name | only a path escaping the mission folder is refused at upload; the name pattern is checked at rename only | proto length and pattern | `services/filesystem/default_filesystem.py` · `DefaultFilesystem._file_path`, `DefaultFilesystem.update_file` |
| Filesystem | one file of a batch fails | counted failed; a one-file upload raises | counted failed (invalid metadata of a one-file upload raises); a failed first call raises | `services/filesystem/default_filesystem.py` · `DefaultFilesystem.upload_files`; `services/filesystem/grpc_filesystem.py` · `GrpcFilesystem.upload_files` |
| Filesystem | `metadata_model` config declared | construction fails: `TypeError` | accepted | `services/filesystem/default_filesystem.py` · `DefaultFilesystem.__init__` |
| Filesystem | list page outside 1-100 or negative offset | `FilesystemServiceError "Invalid page ..."` | service refusal | `services/filesystem/default_filesystem.py` · `DefaultFilesystem.get_files` |
| Filesystem | unknown order field | `FilesystemServiceError` | the service decides (both drop sort keys after the first, with a warning) | `services/filesystem/default_filesystem.py` · `DefaultFilesystem.get_files`; `services/filesystem/grpc_filesystem.py` · `GrpcFilesystem.get_files` |
| Filesystem | unknown status in a filter | matches nothing | `FilesystemServiceError "Unknown file status in filter"` | `services/filesystem/default_filesystem.py` · `DefaultFilesystem._filter_db`; `services/filesystem/grpc_filesystem.py` · `GrpcFilesystem._filter_to_proto` |
| Filesystem | filter list sizes | not checked | proto rule | proto `FileFilter` |
| Filesystem | update with no change, a bad name or content type, empty content, an absent or deleted file, a taken name | `FilesystemServiceError` | service decides | `services/filesystem/default_filesystem.py` · `DefaultFilesystem.update_file` |
| Filesystem | where files live | a new `tempfile.mkdtemp()` per instance, never removed; uploads are stamped with the mission, so a `SETUP` listing finds none | filesystem service | `services/filesystem/default_filesystem.py` · `DefaultFilesystem._in_context` |
| Registry | search page out of range | `RegistryServiceError "Search page out of range ..."` | the registry's refusal, as `RegistryServiceError` | `services/registry/default_registry.py` · `DefaultRegistry._check_page` |
| Registry | search result and order | `PUBLIC` modules only, without address or port; ordered by name only | the registry's | `services/registry/default_registry.py` · `DefaultRegistry.search` |
| Registry | `register` refused | `RegistryServiceError` | `UNSPECIFIED`: `ValueError`; unknown schema key: `json_format.ParseError`; in-band error: `None`; failed call: `RegistryServiceError` | `services/registry/default_registry.py` · `DefaultRegistry.register`; `services/registry/grpc_registry.py` · `GrpcRegistry.register` |
| Registry | `deregister` | removes the row | logs only, returns `True` | `services/registry/default_registry.py` · `DefaultRegistry.deregister`; `services/registry/grpc_registry.py` · `GrpcRegistry.deregister` |
| Setup | name over 255 chars | `ValueError` | service refusal: `ServerError` | `services/setup/default_setup.py` · `DefaultSetup.create_setup`; `services/setup/grpc_setup.py` · `GrpcSetup.create_setup` |
| Setup | version label outside 1-128 chars | `ValueError` | service refusal | `services/setup/default_setup.py` · `DefaultSetup.create_setup_version` |
| Setup | negative page offset | `ValueError` | sent; the service decides | `services/setup/default_setup.py` · `DefaultSetup.list_setups` |
| Setup | delete a version | refused: `SetupServiceError` (it holds no draft) | drafts only; a published version: `ServerError`, a missing one: `SetupNotFoundError` | `services/setup/default_setup.py` · `DefaultSetup.delete_setup_version` |
| Setup | `ListSetups`, `CreateSetupVersion`, `UpdateSetupVersion`, `DeleteSetupVersion` | implemented | per their docstrings, the Horizon backend answers `UNIMPLEMENTED`: `ServerError` | `services/setup/grpc_setup.py` · `GrpcSetup.list_setups`, `GrpcSetup.create_setup_version` |
| User profile | `check_resource_access` | always `True` | `NOT_FOUND`: `ResourceNotFoundError` | `services/user_profile/default_user_profile.py` · `DefaultUserProfile.check_resource_access`; `services/user_profile/grpc_user_profile.py` · `GrpcUserProfile.check_resource_access` |
| User profile | mission cost | 0.0 | the service's value | `services/user_profile/default_user_profile.py` · `DefaultUserProfile.get_user_profile` |
| Secret | `get_secret` | `None` until `add_secret` | `NOT_FOUND`: `None`; `FAILED_PRECONDITION`: `SecretServiceError` | `services/secret/default_secret.py` · `DefaultSecret.get_secret`; `services/secret/grpc_secret.py` · `GrpcSecret.get_secret` |
| Graph | zstd import, `file_id` import, export to the filesystem | `GraphUnsupportedError` | graph service | `services/graph/embedded/transfer.py` · `TransferMixin.import_graph` |

---

## Knowledge graph

Both strategies (`GrpcGraph`, remote; `DefaultGraph`, local engine) prepare every request the same way: proto
rules, then size, before anything is sent or executed. The same values, grouped by call, are in
[Knowledge graph: Limits](knowledge_graph.md#limits); refusal reasons and the classes that carry them are in
[Knowledge graph: Errors](knowledge_graph.md#errors).

### Request bounds

Proto rules raise `GraphInvalidRequestError "invalid <Request>: <field>: ..."` (up to 10 violations); the service
answers `INVALID_ARGUMENT` for the same rules. Source for every "proto" row: `services/graph/graph_strategy.py` ·
`GraphStrategy.validate_request`.

| What | Default | Min / max | Env var or config key | Past the limit | Source |
|---|---|---|---|---|---|
| Request size | 3 670 016 B (3.5 MiB, under the service's 4 MiB gRPC receive limit) | 1 B to 3.5 MiB; can only be lowered | `GrpcGraph(max_request_bytes=)`, `DefaultGraph(limits=graph_messages_pb2.GraphLimits(max_request_bytes=))` | `QuotaExceededError` `REQUEST_TOO_LARGE`, before sending; a setter value out of range: `ValueError` | `services/graph/graph_strategy.py` · `GraphStrategy.check_size`, `GraphStrategy.max_request_bytes` |
| Idempotency key | a fresh UUIDv4 | 16-128 chars | `idempotency_key=` | `GraphInvalidRequestError`; the same key with another request: `IDEMPOTENCY_KEY_REUSED` | `services/graph/client/codec.py` · `GraphCodec.key`; `services/graph/embedded/idempotency.py` · `IdempotencyMixin._replay` |
| Batch | — | 2-16 distinct graphs; ≤ 1000 operations in all; an item's `expected_version` ≥ 1 when given, optional on an open graph | — | Proto refusal; the same graph under two different refs: `BATCH_DUPLICATE_GRAPH`; over 1000 operations: `PATCH_TOO_LARGE`; a strict graph's item without it: `EXPECTED_VERSION_REQUIRED`; an item's refusal is prefixed "Batch item `<n>`: ..." | `services/graph/embedded/writes.py` · `WriteMixin._batch_plan` |
| Patch operations | — | ≤ 1000 | — | Proto refusal, before `PATCH_TOO_LARGE` | `services/graph/checks.py` · `GraphChecks.patch_operations` |
| Delta of a patch or SPARQL update | — | ≤ 50 000 triples and ≤ 64 MiB of N-Triples text (UTF-16 code units, a line and its newline per triple), after each operation; a pattern reads ≤ 50 000 stored triples, a patch ≤ 200 000 in all | — | `QuotaExceededError` `PATCH_TOO_LARGE "A patch may change at most ..."`, hint: split the change or use Import | `services/graph/embedded/delta.py` · `DeltaBuilder.refuse`, `DeltaBuilder.matching` |
| SPARQL update | — | a `WHERE` operation first; `WHERE` ≤ 50 000 solutions; ≤ 50 000 filled-in template triples per side, duplicates counted, their N-Triples text counted as built | — | `QUERY_REJECTED "A WHERE operation must come first in its update"`; `PATCH_TOO_LARGE "The WHERE matches more than ..."` / `"The update changes more than ... on one side"` / `"A patch may change at most ... bytes of triples"` | `services/graph/embedded/writes.py` · `WriteMixin._update_step` |
| SPARQL text | — | update ≤ 262 144 chars; query ≤ 16 384 chars | — | Proto refusal | proto |
| Bindings, parameters | — | ≤ 32, unique names | — | Proto refusal; a blank node, unknown, missing or ill-typed parameter: `QUERY_PARAMETER_INVALID` | `services/graph/embedded/query.py` · `QueryMixin._query_open`, `QueryMixin._named` |
| Dataset graphs (`over=[...]`) | — | 1-16 | `over=` | Proto refusal | proto |
| `GraphFilter` | — | scopes 1-3; `graph_uids` ≤ 100; `responsible_user_ids` ≤ 20 | `GraphSelection` | Proto refusal | proto |
| Version numbers | — | 0 to 2^53 − 1 (≥ 1 where the proto says so) | — | `GraphInvalidRequestError` | `services/graph/client/terms.py` · `WireInt`; `services/graph/embedded/base.py` · `EmbeddedBase._check_versions` |
| Integer literal | — | 64-bit signed | — | Client: `GraphInvalidRequestError`; engine: `GateViolationError` `LITERAL_FORMAT` | `services/graph/client/terms.py` · `WireInt`; `services/graph/xsd.py` · `XsdLexical.problem` |
| Decimal literal | — | ≤ 18 decimals, below 10^20 | — | `LITERAL_FORMAT` | `services/graph/xsd.py` · `XsdLexical.problem` |
| Literal | — | 65 536 chars; language tag ≤ 35 | — | Proto refusal; in an import, update or pin: `LITERAL_FORMAT` | `services/graph/embedded/rdf.py` · `GraphTerms.refuse_literals` |
| IRI, blank node | — | IRI ≤ 4096 chars; blank node ≤ 256; never empty | — | `GraphInvalidRequestError` | `services/graph/client/terms.py` · `IRI`, `BlankNode`; proto |
| `graph_id` | — | 1-255 chars, no control char, no `/` | — | Proto refusal | proto |
| ACL entries, `gate_ids` per call | — | ≤ 64 each | — | Proto refusal | proto |
| Snapshot label | — | 1-128 chars | — | Proto refusal | proto |
| Visibility | `USERS` scope: `PRIVATE`; other scopes: `INTERNAL` | settable in `USERS` only; `USERS` never `PUBLIC` | `visibility=` | `PUBLIC` on a personal graph, or `visibility=` in another scope: `GraphInvalidRequestError` (proto rule), before any ACL check | proto; `services/graph/embedded/writes.py` · `WriteMixin._new_record` |

### Queries

| What | Default | Min / max | Env var or config key | Past the limit | Source |
|---|---|---|---|---|---|
| Query timeout | 5000 ms when unset | 1-30 000 ms | `timeout=` (seconds) | `QueryRefusedError` `QUERY_TIMEOUT`; over 30 s: `GraphInvalidRequestError` | `services/graph/embedded/query.py` · `QueryMixin._query_stream` |
| Rows per request | 10 000 when unset | 1-100 000 | `page_size=`, `max_rows=` | Result truncated (`MAX_ROWS`); over 100 000: `GraphInvalidRequestError` | `services/graph/embedded/query.py` · `QueryMixin._row_frames` |
| Bytes per request | 4 MiB when unset | 1 B to 64 MiB | `max_bytes=` | Result truncated (`MAX_BYTES`) before the first row that does not fit, possibly the first: a solution counts its encoded `Solution` + 4 B, a TSV / JSON document its UTF-8 text, a CONSTRUCT its N-Triples lines; over 64 MiB: `GraphInvalidRequestError` | `services/graph/embedded/query.py` · `QueryMixin._collect_rows` |
| CONSTRUCT document kept by the client | `query()` and `queries.run`: `max_bytes` or 4 MiB; `construct()`: 4 MiB | ≤ 64 MiB | `max_bytes=` | `QueryRefusedError` `QUERY_RESULT_TOO_LARGE` | `services/graph/client/knowledge_graph.py` · `KnowledgeGraph.construct`; `services/graph/client/registries.py` · `NamedQueries.run`; `services/graph/client/streams.py` · `QueryStream._absorb` |
| Page token | issued only when a result is truncated and ordered (`ORDER BY`) | ≤ 2048 chars | `page_token=` | A forged token: `QUERY_REJECTED` | `services/graph/embedded/query.py` · `QueryMixin._row_frames` |
| Solution page | 1000 rows, one frame of 1 MiB less 1 KiB | fixed | — | A solution larger than a frame: `QUERY_RESULT_TOO_LARGE "A solution runs past 1 MiB: no page holds it"`, hint: ask for `SPARQL_TSV` or `SPARQL_JSON` | `services/graph/embedded/query.py` · `QueryMixin._collect_rows`, `QueryMixin._solution_frames` |
| SPARQL nesting | — | `(`, `{`, `[` ≤ 64 deep outside strings, IRIs and comments, in a query, gate or update | — | `QUERY_REJECTED "SPARQL nested more than 64 deep"`, before parsing | `services/graph/embedded/rdf.py` · `EmbeddedSparql.nesting` |
| Query cost | — | `REGEX` / `REPLACE`: pattern and flags string literals, pattern ≤ 256 UTF-16 code units, flags among `i s m x q`, unless `q` no lookaround, backreference, nested quantifier, repeated group of overlapping alternatives or unbalanced parenthesis; `STR`, `isIRI`, `isURI`, `isBLANK` nested ≤ 3 deep; no cartesian product; at most 3 all-variable patterns (`?s ?p ?o`); no `*` or `+` closure over a negated property set | — | `QueryRefusedError` `QUERY_REJECTED "The query is refused: ..."`, every problem in `hints`; a gate or update `WHERE`: the first problem, bare | `services/graph/checks.py` · `GraphChecks.cost_guard`, `GraphChecks.query_cost` |
| Functions | — | SPARQL 1.1 built-ins and XSD casts | — | `DefinitionInvalidError` `QUERY_FUNCTION_UNSUPPORTED "The function <iri> is not supported"` | `services/graph/embedded/rdf.py` · `EmbeddedSparql.form` |
| SPARQL keywords | — | no `FROM`, `SERVICE`, `LOAD` or update verb in a query | — | `QUERY_REJECTED` | `services/graph/embedded/rdf.py` · `EmbeddedSparql` |
| Named query timeout | the request's, else the query's `budget_ms`, else 5000 ms | ≤ 30 000 ms | `timeout=`, `budget_ms`; the fallback is `EmbeddedLimits.named_query_budget_ms` | `QUERY_TIMEOUT` | `services/graph/embedded/query.py` · `QueryMixin._named` |

### Remote client (`GrpcGraph`)

| What | Default | Min / max | Env var or config key | Past the limit | Source |
|---|---|---|---|---|---|
| Unary budget | 30 s, one budget for every attempt and backoff | — | `GrpcGraph(timeout=)`, else `CLIENT_TIMEOUT` | `GraphTransportError` | `services/graph/grpc_graph.py` · `GrpcGraph` |
| Stream deadline | 300 s | — | `GrpcGraph(stream_timeout=)` | `GraphTransportError` | `services/graph/grpc_graph.py` · `GrpcGraph` |
| Retries | 2, on `UNAVAILABLE` only; backoff 50 ms × 2^i | — | `CLIENT_MAX_RETRIES`, `CLIENT_BACKOFF_BASE_MS` | `GraphTransportError`, retryable | `services/graph/grpc_graph.py` · `GrpcGraph` |
| Breaker | opens after 5 failed calls counted on `UNAVAILABLE`, `UNKNOWN`, `INTERNAL`; half-open after 30 s | — | `CLIENT_CIRCUIT_BREAKER_FAIL_MAX`, `CLIENT_CIRCUIT_BREAKER_RESET_TIMEOUT` | `GraphTransportError` `UNAVAILABLE`, reason `CIRCUIT_OPEN`, retryable | `services/graph/grpc_graph.py` · `GrpcGraph._transport_error` |
| Status mapping | — | — | — | `INVALID_ARGUMENT`: `GraphInvalidRequestError`; `UNIMPLEMENTED`: `GraphUnsupportedError`; `PERMISSION_DENIED`: `GraphTransportError("PERMISSION_DENIED")`; any other: `GraphTransportError`, retryable for `UNAVAILABLE`, `RESOURCE_EXHAUSTED`, `ABORTED` | `services/graph/grpc_graph.py` · `GrpcGraph._transport_error` |
| Stream without a trailer | — | — | — | `GraphTransportError` `INTERNAL`, retryable only when no frame came; `partial` set | `services/graph/grpc_graph.py` · `GrpcGraph._frames` |

### Local engine (`DefaultGraph`)

Limits: `services/graph/embedded/limits.py` · `EmbeddedLimits`, overridden field by field with
`DefaultGraph(limits=graph_messages_pb2.GraphLimits(...))` (the proto message) (0 keeps the default). Admission: `services/graph/embedded/db.py` ·
`EmbeddedGraphDb`, shared by the local strategies of one process (`DefaultGraph(db=)`).

| What | Default | Min / max | Env var or config key | Past the limit | Source |
|---|---|---|---|---|---|
| Triples per graph / per organization | 10 M / 20 M | — | `DefaultGraph(limits=)` | `QuotaExceededError` `QUOTA_TRIPLES` | `services/graph/embedded/writes.py` · `WriteMixin._plan` |
| Graphs per scope | 100 | — | `DefaultGraph(limits=)` | `QuotaExceededError` `QUOTA_GRAPHS` | `services/graph/embedded/writes.py` · `WriteMixin._new_record` |
| Import size | 256 MiB, as sent and inflated | — | `DefaultGraph(limits=)` | `QuotaExceededError` `PATCH_TOO_LARGE "An import holds at most N bytes"`; a `declared_bytes` other than what arrives: `RDF_PARSE` | `services/graph/embedded/transfer.py` · `TransferMixin.import_graph` |
| MERGE import | 500 000 statements | fixed | — | `PATCH_TOO_LARGE "A MERGE imports at most 500000 triples"`, hint: import with REPLACE | `services/graph/embedded/transfer.py` · `TransferMixin._import_triples` |
| Ontology document | 200 000 statements | fixed | — | `PATCH_TOO_LARGE "The document holds more than 200000 triples"` | `services/graph/embedded/bindings.py` · `BindingsMixin._pin_ontology` |
| Upload chunk | 1 MiB | — | — | — | `services/graph/graph_strategy.py` · `GraphStrategy.split_chunks` |
| Versions | every version from 1 to the head is kept; `versions_retained` (1000) is a floor, never a cap | — | `DefaultGraph(limits=)` | Past the head: `VERSION_CONFLICT`; a negative version: `VERSION_NOT_RESTORABLE` | `services/graph/embedded/journal.py` · `JournalMixin._check_version` |
| Past-version read (`at_version`) | 1 M triples; 128 Mi chars of N-Triples for the past versions of one query (fixed); 10 s rebuild (fixed) | — | `DefaultGraph(limits=)` | `DatasetTooLargeError` `AT_VERSION_TOO_LARGE` | `services/graph/embedded/journal.py` · `JournalMixin._check_rebuild_cap`, `JournalMixin._overdue`; `services/graph/embedded/query.py` · `QueryMixin._past_store` |
| Query dataset | 100 graphs, 10 M triples | — | `DefaultGraph(limits=)` | `DatasetTooLargeError` `DATASET_TOO_LARGE` | `services/graph/embedded/query.py` · `QueryMixin._check_dataset_caps` |
| Compare-and-set | — | — | `expected_version` | `VERSION_CONFLICT`; a strict graph without it: `EXPECTED_VERSION_REQUIRED` | `services/graph/embedded/writes.py` · `WriteMixin._cas` |
| Idempotency store | 50 000 entries, FIFO, per (organization, user, RPC, key) | fixed | — | Oldest evicted | `services/graph/embedded/db.py` · `EmbeddedGraphDb` |
| Engine admission | 8 running, 32 queued | — | `EmbeddedGraphDb(engine_slots=, engine_queue=)` | `GraphTransportError` `UNAVAILABLE`, reason `SHARD_UNAVAILABLE`, retryable | `services/graph/embedded/db.py` · `EmbeddedGraphDb.admit` |
| Places per organization once every slot is taken | 3 | — | `EmbeddedGraphDb(org_places=)` | The same refusal, at once | `services/graph/embedded/db.py` · `EmbeddedGraphDb.admit` |
| Slot held by an overdue query | 300 s | — | `EmbeddedGraphDb(overdue_hold_s=)` | The slot is freed while the thread may still run | `services/graph/embedded/db.py` · `EmbeddedGraphDb._reap` |
| Query queued past its deadline | — | — | — | `QUERY_TIMEOUT "waiting for an engine slot"` | `services/graph/embedded/base.py` · `EmbeddedBase._offload` |
| Query overlapping a write's staging | retried once | — | — | `GraphTransportError` `UNAVAILABLE`, retryable | `services/graph/embedded/query.py` · `QueryMixin._answer` |
| `content_sha256` | computed lazily, by graph size: on a write when the graph holds at most 1000 triples; by `versions.list` or `snapshot` when it holds at most 250 000 | fixed | — | Left unset above | `services/graph/embedded/journal.py` · `JournalMixin._stamp` |

### Gates

| What | Default | Min / max | Env var or config key | Past the limit | Source |
|---|---|---|---|---|---|
| Gate budget | LOCAL 250 ms, PATH 1000 ms, GLOBAL 10 000 ms; a LOCAL gate run once: GLOBAL | 1-30 000 ms accepted; runs on at most its class default, in the audit at most GLOBAL's | `budget_ms`; `RuleOptions` (SHACL compiler) emits at most the defaults | Verdict `GATE_ERROR`, hint "`<id>`: over its budget of N ms (fail closed)" | `services/graph/embedded/gates.py` · `EmbeddedGates.default_budget`, `EmbeddedGates._run`; `services/graph/rules/gate_factory.py` · `GateFactory.__init__` |
| Offending rows reported | 20 | 1-50 | `max_rows` | `GATE_DEFINITION_INVALID` (local) or proto refusal | `services/graph/checks.py` · `GraphChecks.gate_max_rows` |
| LOCAL gate batch threshold | on a write: min(500, max(16, triples ÷ 200)) touched nodes, triples counted before the write; otherwise 64 | fixed | — | Above it the gate runs once over the graph, rewritten as the service does (an `ASK` becomes `SELECT DISTINCT ?focus`), on the GLOBAL budget; a gate one pass would change (an outer `OFFSET`, `$this`, `$focus` bound only in a `FILTER` / `BIND` / `OPTIONAL` / `UNION` / `MINUS` / `VALUES` or in a sub-query not projecting it) runs node by node and fails closed past 500 nodes (`GATE_ERROR`, hint: import with REPLACE or smaller MERGEs) | `services/graph/embedded/writes.py` · `WriteMixin._gate_report`; `services/graph/checks.py` · `GraphChecks.one_pass`; `services/graph/embedded/gates.py` · `EmbeddedGates._query` |
| Audit of a LOCAL or PATH `ASK` gate | asked about every IRI subject, one by one, ≤ 10 000 | fixed | `EmbeddedLimits.audit_ask_nodes` | `GATE_ERROR`, hint "`<id>`: more than 10000 nodes to ask one by one; write the gate as a SELECT (fail closed)" | `services/graph/embedded/gates.py` · `EmbeddedGates._query` |
| Gates per registration / per call | — | 1-64 / `call_gates` ≤ 10 | — | Proto refusal | proto |
| `gate_id`, `query_id` | — | gate `^[A-Z0-9][A-Z0-9_-]*(:[A-Za-z0-9_.-]+)?$`, ≤ 128 chars; query `^[A-Za-z][A-Za-z0-9_.-]*$` | — | Proto refusal | proto |
| Gate definition | — | ≤ 4 unique stages; ≤ 16 `graph_patterns` | — | Proto refusal | proto |
| Gate shape | — | LOCAL and PATH gates use `$focus`; a LOCAL SELECT projects `?focus`; `pass_when` fits the query form | `pass_when` | `DefinitionInvalidError` `GATE_DEFINITION_INVALID` (e.g. "pass_when ... does not fit the query form") | `services/graph/embedded/rdf.py` · `EmbeddedSparql.gate_form` |
| Gate cost | — | the query cost rules above | — | `GATE_DEFINITION_INVALID "<id>: the query is too costly to run on every write: ..."` | `services/graph/embedded/rdf.py` · `EmbeddedSparql.gate_form` |
| Functions in a gate | — | the supported function list | — | `DefinitionInvalidError` `QUERY_FUNCTION_UNSUPPORTED` at registration | `services/graph/rules/function_matrix.py` · `FunctionMatrix.check`; `services/graph/embedded/bindings.py` · `BindingsMixin._register_gates`, `BindingsMixin._gates_for` |
| Gate measured at registration (opt-in) | off; a 50 000-node graph (99 915 triples), at the edit stage | — | `EmbeddedGraphDb(measure_gates=True)` | Over budget: `GATE_DEFINITION_INVALID` | `services/graph/embedded/bench.py` · `GateBench.measure` |

### Client calls

| What | Default | Min / max | Env var or config key | Past the limit | Source |
|---|---|---|---|---|---|
| `graphs()`, `graph_page()` | page size 50 | ≤ 100; ≤ 50 with stats | — | `GraphInvalidRequestError` | `services/graph/client/knowledge_graph.py` · `KnowledgeGraph.graphs` |
| `versions.list` | page size 50 | ≤ 100; lowered to 10 with receipts | — | `GraphInvalidRequestError` | `services/graph/client/handle.py` · `Versions.list` |
| `acl.history` | page size 50 | ≤ 100 | — | `GraphInvalidRequestError` | `services/graph/client/handle.py` · `Acl.history` |
| `gates.list`, `queries.list` | page size 50; built-ins included | ≤ 50 | — | `GraphInvalidRequestError` | `services/graph/client/registries.py` · `Gates.list` |
| `versions.diff` | `from_version` 0 | from below to | — | `GraphInvalidRequestError`; an unreached version: `VERSION_CONFLICT` | `services/graph/client/handle.py` · `Versions.diff` |
| `create()` | mode `OPEN` | `STRICT` needs `ontology_sha256` | — | `GraphInvalidRequestError` | `services/graph/client/handle.py` · `GraphHandle.create` |
| `patch()` | `expected_version` None (open graphs only) | ≤ 1000 operations | — | A strict graph without a version: `EXPECTED_VERSION_REQUIRED` | `services/graph/client/handle.py` · `GraphHandle.patch` |
| `get()` | — | — | — | `None` on `GRAPH_NOT_FOUND`; `GraphNotFoundError` on `GRAPH_PURGING` | `services/graph/client/handle.py` · `GraphHandle.get` |
| `ontologies.pin` | hash computed for Turtle and N-Triples | content ≤ 3 670 016 B | — | Another format without a hash: `GraphInvalidRequestError`; `RDF_PARSE`, `ONTOLOGY_MISMATCH`, `ONTOLOGY_PROFILE_VIOLATION` | `services/graph/client/registries.py` · `Ontologies.pin` |
| `remove_matching` | — | a subject or a predicate | — | `GraphInvalidRequestError` | `services/graph/client/patch.py` · `Patch.remove_matching` |

### Agent toolkit (`GraphTools`)

| What | Default | Min / max | Env var or config key | Past the limit | Source |
|---|---|---|---|---|---|
| `describe` budget | 2000 tokens (characters ÷ 4) | `budget_tokens` ≥ 1 | `GraphTools(describe_budget=)`, `budget_tokens=` | Cut; `truncated` names what was left out. Below 1: `invalid_input` `OUT_OF_RANGE` | `community/agno/toolkits/graph/reading.py` · `Reader.describe` |
| Rendered view | 8000 chars | — | `GraphTools(view_chars=)` | Cut | `community/agno/toolkits/graph/kit.py` · `GraphTools.__init__` |
| Search page | min(`limit`, 1000); `limit` 100 | `graph_ids` ≤ 100 | `GraphTools(max_search_rows=)` | Over 100 graphs: proto refusal | `community/agno/toolkits/graph/kit.py` · `GraphTools.search`; `community/agno/toolkits/graph/reading.py` · `Reader.page_rows` |
| Query answer kept | 4 MiB | — | `GraphTools(max_result_bytes=)` | `QUERY_RESULT_TOO_LARGE` | `community/agno/toolkits/graph/kit.py` · `GraphTools.__init__` |
| Inline import and export | 262 144 B | — | `GraphTools(inline_import_bytes=)` | Import over it: `QuotaExceededError` `REQUEST_TOO_LARGE`; export cut with a marker | `community/agno/toolkits/graph/transfer.py` · `Transfer.load`, `Transfer.inline` |
| `export_graph` | 200 triples | `max_triples` ≥ 1 | `max_triples=` | `truncated`, with a marker. Below 1: `invalid_input` `OUT_OF_RANGE` | `community/agno/toolkits/graph/kit.py` · `GraphTools.export_graph`; `community/agno/toolkits/graph/transfer.py` · `Transfer.dump` |
| `drop_graph` | `expected_version` required | — | — | Head moved: `VERSION_CONFLICT`, nothing dropped; organization graph by a member who is not its responsible: `NOT_RESPONSIBLE`; already dropped: `GRAPH_PURGING`; each with a hint | `community/agno/toolkits/graph/writing.py` · `Writer.drop`; `community/agno/toolkits/graph/refusal.py` · `Hints.drop` |
| Literals shown | 500 chars, then `…(+n)` | fixed | — | Clipped | `community/agno/toolkits/graph/text.py` · `Clip` |
| Node removal | 900 incoming references | fixed | — | `QuotaExceededError` `PATCH_TOO_LARGE` | `community/agno/toolkits/graph/writing.py` · `Writer.INCOMING` |
| Schema read of an open graph | 5000 rows | fixed | — | — | `community/agno/toolkits/graph/catalog.py` · `OntologyCatalog.schema_of` |
| Schema mode | `open` | `strict` needs `ontology_sha256` | `GraphTools(schema_mode=)` | `ValueError "schema_mode 'strict' needs ontology_sha256"` | `community/agno/toolkits/graph/kit.py` · `GraphTools.__init__` |

---

## AG-UI and stream frames

Settings: `models/settings/agui.py` · `AgUiSettings` (`DIGITALKIN_AGUI_`). The event list is in
[AG-UI events](agui_events.md).

| What | Default | Min / max | Env var or config key | Past the limit | Source |
|---|---|---|---|---|---|
| Sources per run | 50 | > 0 | `DIGITALKIN_AGUI_MAX_SOURCES` | Dropped, warning "Source from `<host>` dropped: the AG-UI run already has 50 sources" for the first of a run, debug for the next ones | `mixins/agui_mixin.py` · `AgUiRunState.cite` |
| Source title | 300 chars | > 0 | `DIGITALKIN_AGUI_MAX_SOURCE_TITLE_CHARS` | Cut, debug "Source title from `<host>` cut from N to 300 characters" | `mixins/agui_mixin.py` · `AgUiRunState.cite` |
| Source description | 1000 chars | > 0 | `DIGITALKIN_AGUI_MAX_SOURCE_DESCRIPTION_CHARS` | Cut, same log | `mixins/agui_mixin.py` · `AgUiRunState.cite` |
| Source URL | — | http or https | — | `ValidationError` caught, warning "Source citation dropped: invalid …"; the run goes on | `models/events/agent_events.py` · `SourceCitation`; `mixins/agui_mixin.py` · `AgUiMixin._handle_custom` |
| Source outside a run | — | — | — | No run open: warning "Source citation from `<host>` dropped: no AG-UI run was started". After the run ended: warning "Source from `<host>` dropped: AG-UI run `<id>` is already closed (…)" (the first of a run, then debug) | `mixins/agui_mixin.py` · `AgUiMixin._handle_custom`, `AgUiRunState.cite` |
| Inline base64 image in the run input | 13 981 016 chars (about 10 MiB) | > 0 | `DIGITALKIN_AGUI_MAX_INLINE_B64_CHARS` | Not decoded, not passed to the model; warning "Inline image `<id>` (`<mime>`, N characters) not passed to the model: over the size limit" | `community/agno/agui_content.py` · `AgUiContent.resolve_image` |
| Mission title attempts | 3 runs | > 0 | `DIGITALKIN_AGUI_MISSION_TITLE_ATTEMPTS` | The last attempt emits `{"title": null}`; the hook is not called again | `mixins/agui_mixin.py` · `AgUiRunState.title` |
| Mission title hook | 15.0 s | > 0 | `DIGITALKIN_AGUI_MISSION_TITLE_TIMEOUT` | `TimeoutError` caught, "Mission title hook failed (attempt n/3)"; counts as no title | `mixins/agui_mixin.py` · `AgUiRunState.title` |
| Mission title value | — | ≥ 1 char | — | `""` becomes null; a non-string fails `MissionTitle` and counts as no title | `models/events/agent_events.py` · `MissionTitle` |
| Late-usage memory | 1024 closed tasks | fixed | — | Oldest dropped | `mixins/agui_mixin.py` · `AgUiRunState.close` |

Events the producer drops instead of sending:

| Event | Dropped when | Log | Source |
|---|---|---|---|
| Any event | it has no id | warning "Event `<event>` dropped: it has no id (subagent run `<id>`, N bytes)" (the first of each event type in a run, then debug) | `mixins/agui_mixin.py` · `AgUiMixin._unidentified` |
| `TOOL_CALL_START` | it has no tool name | warning "Event tool_call_started of tool call `<id>` dropped: it has no tool name (N bytes)" | `mixins/agui_mixin.py` · `AgUiMixin._handle_tool_call_started` |
| Tool call end or error | the run never opened that call | warning "Event `<event>` of tool call `<id>` dropped: AG-UI run `<id>` never opened that call (N bytes)" | `mixins/agui_mixin.py` · `AgUiMixin._handle_tool_call_completed`, `AgUiMixin._handle_tool_call_error` |
| Run-level event | never: only its `subagent_run_id` is dropped, the event is sent | warning "Subagent run id `<id>` dropped from `<event>`: a run-level event has no subagent" | `mixins/agui_mixin.py` · `AgUiMixin._unattributed` |
| Second terminal event | the run is already closed | debug "RUN_FINISHED dropped: AG-UI run `<id>` is already closed (…)", "RUN_ERROR `<code>` dropped: …" or "Cancel dropped (`<reason>`): …" | `mixins/agui_mixin.py` · `AgUiMixin._handle_run_completed`, `AgUiRunState.fail`, `AgUiRunState.cancel` |
| `RUN_FINISHED` | no thread or run id | warning "RUN_FINISHED dropped: the thread or run id is missing (…)" | `mixins/agui_mixin.py` · `AgUiMixin._handle_run_completed` |
| Cancel | no thread or run id | warning "Cancelled RUN_FINISHED dropped: the thread or run id is missing (…)" | `mixins/agui_mixin.py` · `AgUiMixin._handle_run_error` |

Stream frames: the runner writes no `stream.error` once the task exists, the gateway writes none on a stream that
already ended, and runner messages pass `ToolError.redact` (source: `core/task_manager/module_runner.py` ·
`ModuleRunner.run`; `grpc_servers/gateway_servicer.py` · `GatewayServicer._emit_fatal_to_redis`). Sequence and
control-frame rules are in [Gateway protocol](gateway_protocol.md).

---

## Agno adapter

### Compaction and history

Settings: `community/agno/compaction.py` · `CompactionSettings` (`DIGITALKIN_COMPACTION_`).

| What | Default | Min / max | Env var or config key | Past the limit | Source |
|---|---|---|---|---|---|
| Compaction | on | bool | `DIGITALKIN_COMPACTION_ENABLED` | Off: Agno replays the history as configured, no fold | `community/agno/compaction.py` · `CompactionSettings` |
| Share of the input budget | 0.9 | > 0, ≤ 1 | `DIGITALKIN_COMPACTION_WINDOW_RATIO`; per setup `ContextSize` LARGE 0.9, MEDIUM 0.7, SMALL 0.5 | Out of range: `ValidationError` at settings load | `community/agno/compaction.py` · `CompactionSettings`, `ContextSize` |
| Fold threshold | (context window − max output) × ratio; unknown window: 200 000 tokens | derived | — | The history is folded into a summary before the request, once per distinct history; one mid-run fold when the provider's count reaches it (debug "Folding the history of session `<id>` mid-run"). Each fold logs the info "History of session `<id>` compacted" | `community/agno/compaction.py` · `HistoryCompactor.threshold`, `HistoryCompactor.view` |
| Runs kept verbatim after a fold | 5 | ≥ 0 | `DIGITALKIN_COMPACTION_UNCOMPACTED_RUNS` | Older runs folded | `community/agno/compaction.py` · `CompactionSettings` |
| Summary model | `claude-haiku-5.5` | — | `DIGITALKIN_COMPACTION_SUMMARY_MODEL` | Not served: warning; the agent's own model summarizes | `community/agno/compaction.py` · `HistoryCompactor.load_summary_model` |
| Summarizer call | temperature 0.2; no prompt caching; input up to max(400 000 chars, 2 × the summary model's window) | fixed | — | — | `community/agno/compaction.py` · `HistoryCompactor.summarizer`, `HistoryCompactor.build` |
| Tool result kept in a fold | 150 000 chars (Agno alone would clip at 20 000) | — | `DkCompaction.tool_result_chars` | Cut | `community/agno/compaction.py` · `DkCompaction` |
| Token calibration | 4 samples; slope clamped to 0.8-3.0; needs a 25 % spread | fixed | — | A fallback model's count never calibrates | `community/agno/compaction.py` · `HistoryCompactor.observe`, `TokenCalibration.fit` |
| History of a compacting agent | `num_history_runs=10_000`, no tool-call filter, no session summaries | opt-in | `HistoryCompactor.history_kwargs()` | — | `community/agno/compaction.py` · `HistoryCompactor.history_kwargs` |
| Agno history with no option set | 3 runs; `store_history_messages=False`; `max_tool_calls_from_history=None` | — | `Agent` arguments | — | agno 3.3.0 · `agno.agent.Agent` |

### Session storage (`StorageDb`)

| What | Default | Min / max | Env var or config key | Past the limit | Source |
|---|---|---|---|---|---|
| Session size | 4 MiB of compact JSON | the newest run is never dropped | `StorageDb(max_session_bytes=)` | Oldest runs dropped, with one warning per save giving their ids and sizes, "Session `<id>` is over N bytes, its oldest runs are dropped". The newest run alone over the cap: the write is attempted; a storage failure is logged "Session `<id>` not saved: writing its N bytes failed" and the save is lost | `community/agno/db.py` · `StorageDb._fit`, `StorageDb.upsert_session` |
| Old tool results on save | 50 000 chars, for results older than the 5 most recent | — | `StorageDb(tool_result_chars=)` | Cut, with a note of the original size | `community/agno/db.py` · `StorageDb.upsert_session` |
| Session listing page | 100 | fixed | — | Paged until `list_page` returns no next offset (a short or empty page does not stop it) | `community/agno/db.py` · `StorageDb._list_sessions` |

### Model calls (`SafeLiteLLM`, LiteLLM, Langfuse)

| What | Default | Min / max | Env var or config key | Past the limit | Source |
|---|---|---|---|---|---|
| Tool result sent to the model | 150 000 chars | — | `SafeLiteLLM.max_tool_result_chars` | Cut, "[Tool result truncated: the first N of M ...]" | `community/agno/safe_litellm.py` · `SafeLiteLLM._format_messages` |
| Request trim | 95 % of the input budget | fixed | — | oldest whole turns dropped, with the warning "Request over the context window of model `<model>`: its N oldest turns are left out", then at debug while as many are cut | `community/agno/safe_litellm.py` · `SafeLiteLLM._format_messages` |
| LiteLLM client retries | 0 | fixed | — | The resend below decides | `community/agno/safe_litellm.py` · `SafeLiteLLM.from_spec` |
| Resend | 1, on connection errors, 429 and 5xx, after `delay_between_retries` (Agno default 1 s) | never on a timeout, a budget or permission error, another 4xx; an image rejection is resent once without images (latched) | — | `ModelCallError(code, "<model>: <exc>")`, sent as `RUN_ERROR` with its `RunErrorCode` | `community/agno/safe_litellm.py` · `SafeLiteLLM._resend`, `SafeLiteLLM._raise_classified` |
| Stream dropped before the first chunk | resent once | — | — | Warning "Stream of model `<model>` dropped before any output: resending the request"; an error frame's code decides; an overflow frame forces a fold | `community/agno/safe_litellm.py` · `SafeLiteLLM._ainvoke_stream_once` |
| Text of a value in a debug line, of an error in any line or traceback | 4000 chars, 1000 for a text inside a structure | fixed | — | Cut, with its whole length | `debug_value.py` · `DebugValue` |
| Slow stream | none | — | — | Every stream is told once at its end, at debug: what it received, its duration and its longest silence | `community/agno/safe_litellm.py` · `SafeLiteLLM._ainvoke_stream_once` |
| Empty reply | one "Please continue." retry | — | — | Then a notice to the user | `community/agno/safe_litellm.py` · `SafeLiteLLM.ainvoke`, `SafeLiteLLM._with_continuation` |
| Context overflow | fold, then resend once | — | — | Nothing to fold, or still too long: `ModelCallError` `MODEL_CONTEXT_LENGTH_EXCEEDED` | `community/agno/safe_litellm.py` · `SafeLiteLLM._refit_after_overflow` |
| Content filter | — | — | — | `ContentFilteredError` | `community/agno/safe_litellm.py` · `SafeLiteLLM._raise_on_refusal` |
| Temperature | 0.7 | dropped for the claude opus, sonnet and haiku 5 models and for summarized thinking | — | — | `community/agno/safe_litellm.py` · `SafeLiteLLM.from_spec` |
| Prompt cache TTL | `""` (provider default) | `""`, `5m`, `1h` | `LITELLM_PROMPT_CACHE_TTL` | Another value: `ValidationError` at settings load | `community/litellm/settings.py` · `LiteLLMSettings` |
| Model info read at model load (`/model/info`) | 60 s | ≥ 1 | `LiteLLMConfig(timeout=)` | httpx timeout | `community/litellm/registry.py` · `LiteLLMConfig`, `LiteLLMClient.fetch_raw_models` |
| Model list read | 5 s | fixed | — | — | `community/litellm/registry.py` · `LiteLLMRegistry.fetch_model_names` |
| Unserved model | — | — | — | `ValueError`; nothing served: `LookupError` | `community/litellm/registry.py` · `LiteLLMRegistry.initialize_many`, `LiteLLMRegistry.fetch_default_model_name` |
| Price multiplier | — | clamped to ≥ 1.0, with a warning | — | A fallback call is billed on the served model; the `LLM cost` line names both models | `community/litellm/cost.py` · `CostRegistry.register`, `CostTrackingLogger._track` |
| Langfuse export | 512 span attributes; queue 512; batch 16; every 2 s; trace input cut to 1000 chars | fixed | `LANGFUSE_PUBLIC_KEY`, `LANGFUSE_SECRET_KEY` | Either key empty at the first call: tracing off for the process | `community/langfuse/tracing.py` · `LangfuseTracing.init_tracer_provider`, `LangfuseTracing.run_span` |

### Runner and toolkits

| What | Default | Min / max | Env var or config key | Past the limit | Source |
|---|---|---|---|---|---|
| Auto-continues per run | 100 | fixed | `AgnoHitlRunner.MAX_AUTO_CONTINUES` | `RUN_ERROR` `AUTO_CONTINUE_LIMIT` "The run was stopped after too many consecutive in-process tool loads (load_manager). Send a new message to continue." | `community/agno/hitl.py` · `AgnoHitlRunner._drive` |
| Tool results on resume | every pending id in one input | — | — | `RUN_STARTED` + `RUN_ERROR` `TOOL_RESULTS_PARTIAL`; the pause is kept | `community/agno/hitl.py` · `AgnoHitlRunner.try_resume` |
| New message while paused, no result | — | — | — | The stale pause is dropped, a fresh run starts | `community/agno/hitl.py` · `AgnoHitlRunner.try_resume` |
| Runner storage | — | `storage` or `store` required | — | `ValueError` "AgnoHitlRunner requires either `storage` or `store`." | `community/agno/hitl.py` · `AgnoHitlRunner.__init__` |
| Module tool call | 3600 s | — | `ModuleToolkit(timeout_seconds=)` | `ToolCallError`, error envelope "Tool 'x' timed out after Ns"; Agno hands `str(exc)` to the model | `community/agno/module_toolkit.py` · `ModuleToolkit._create_tool_wrapper` |
| Module tool frames kept | the last result and the last error | — | — | — | `community/agno/module_toolkit.py` · `ModuleToolkit._drain` |
| `outline_chat_history` page | 50 rows | first and last ≤ 200 | tool arguments | `note` on the result | `community/agno/toolkits/chat_history.py` · `ChatHistoryTools.outline_chat_history` |
| `read_chat_messages` | 50 ids; 4000 chars per message | `max_content_chars` ≤ 20 000 | tool arguments | Extra ids dropped and logged by id; `note` on the result | `community/agno/toolkits/chat_history.py` · `ChatHistoryTools.read_chat_messages` |
| Registry toolkit search | 10 results | 1-100 | tool arguments | "refused: ..." or "invalid action: ..." | `community/agno/toolkits/registry/action.py` · `SearchAction` |
| Registry toolkit `list_versions` | 20 | ≤ 100 | tool arguments | Same | `community/agno/toolkits/registry/action.py` · `ListVersionsAction` |
| Registry toolkit status filter | — | `UNSPECIFIED`, `VALIDATING` refused | tool arguments | "refused: ..." | `community/agno/toolkits/registry/action.py` · `SearchAction.reject_unfilterable_statuses` |
| Registry kinds cache | 512 entries, 600 s | fixed | — | — | `community/agno/toolkits/registry/base.py` · `RegistryActionCtx.ensure_kind` |
| Registry permission | — | — | — | Envelope "permission denied: `<op>`: `<reason>`"; never raises | `community/agno/toolkits/registry/base.py` · `RegistryObjectToolKit._guard` |
| `services_manager` map and page | 20 000 JSON chars each | > 0 | `DIGITALKIN_SERVICES_MANAGER_STRUCTURE_MAX_CHARS`, `DIGITALKIN_SERVICES_MANAGER_LOAD_PAGE_CHARS` | An oversize map or part asked unpaged: `ValueError` ("too large to return with get"), answered as a fail envelope carrying its text ("too large to return whole" for `load`) | `community/agno/toolkits/registry/services/action.py` · `GetServiceAction.execute`, `LoadServiceAction.execute` |
| Text page overlap | 500 chars | ≥ 0 | `DIGITALKIN_SERVICES_MANAGER_TEXT_OVERLAP_CHARS` | Capped to a quarter page | `community/agno/toolkits/registry/services/action.py` · `LoadServiceAction.execute` |
| `generate` writers | 4 sections in parallel | > 0 | `DIGITALKIN_SERVICES_MANAGER_WRITER_CONCURRENCY` | Each section gets 2 tries, with the last 2000 chars of a bad reply echoed; then "the writer replied twice with no valid JSON". No writer bound, or every section failed: `ValueError` | `community/agno/toolkits/registry/services/action.py` · `GenerateServiceAction._write`, `GenerateServiceAction.execute` |
| Section size | "under 15 000 characters" | instruction to the writer, not enforced | — | — | `community/agno/toolkits/registry/services/action.py` · `ServiceSection` |
| Setup documentation (toolkit) | — | ≤ 300 chars | tool arguments | Pydantic refusal | `community/agno/toolkits/registry/services/action.py` · `CreateServiceAction` |
| Load manager | no numeric cap | — | — | "tool loading is unavailable in this context"; "invalid load action; accepted actions: ..."; never raises | `community/agno/toolkits/registry/loader/kit.py` · `LoadManager.run_paused` |
| Media viewer | no size cap | — | — | `ToolResult` "Error: could not fetch media `<id>`: `<error>`" | `community/agno/toolkits/media_viewer.py` · `MediaViewerTools._fetch` |
| Run error from the adapter | — | — | — | Content redacted (`ToolError.redact`); a team member's failure becomes `SUBAGENT_ERROR` | `community/agno/agno_adapter.py` · `AgnoStreamAdapter._handle_run_error` |

---

## Refusals and error codes

Where each refusal surfaces and whether the same request may succeed later. "Retryable" gives the SDK's own flag
when it sets one (`TransientServerError`, `ToolError.retryable`, `ModuleCodeModel.retryable`,
`GraphTransportError.retryable`, `RunErrorCode`). A `stream.error` carries no flag: it is fatal, `stream.end`
follows, and a retry is a new `StartStream`. The full `StreamErrorCode` list with each trigger and message is in
[`stream.error` codes](gateway_protocol.md#streamerror-codes); the `RUN_ERROR` codes and their `retryable` value are in
[RUN_ERROR codes](gateway_protocol.md#run_error-codes); the graph refusal reasons are in
[Knowledge graph: Refusals](knowledge_graph.md#refusals).

| Refusal | Raised as | Retryable | Surfaces as | Source |
|---|---|---|---|---|
| Gateway request breaks a proto rule (async server, unary RPC) | gRPC `INVALID_ARGUMENT` | no | RPC status | `grpc_servers/interceptors/validation.py` · `ValidationServerInterceptor` |
| `StartStream` refused | `accepted=false` | capacity or Redis error: yes, the claim is released or never taken; a held claim refuses the same `task_id` until it expires; bad id or address: no | `StartStreamResponse` | `grpc_servers/gateway_servicer.py` · `GatewayServicer.StartStream` |
| `SendSignal` refused | `success=false` | Redis error: yes; the others: no | `SendSignalResponse`; the cause only in the gateway log | `grpc_servers/gateway_servicer.py` · `GatewayServicer.SendSignal` |
| Server at its RPC limit; message over 100 MiB | gRPC `RESOURCE_EXHAUSTED` (gRPC core) | RPC limit: later; size: no | RPC status | `grpc_servers/_base_server.py` · `BaseServer._create_server` |
| Server cannot start | `ConfigurationError` (0 workers or RPCs, port taken), `SecurityError` (certificate files missing), `RedisUnreachableError` (start-up PING), `RuntimeError` (empty Redis URL) | no | exception at start | `grpc_servers/_base_server.py` · `BaseServer._create_server`; `grpc_servers/gateway_servicer.py` · `GatewayServicer.start`; `grpc_servers/module_server.py` · `ModuleServer._register_gateway_servicer` |
| Task admission refused (slots and queue full, queue wait, shutdown) | `RuntimeError` | later, with a new `StartStream` | `stream.error` `MODULE_RUNTIME_ERROR`, after `accepted=true` | `core/task_manager/base_task_manager.py` · `BaseTaskManager._acquire_task_slot`; `core/task_manager/module_runner.py` · `ModuleRunner.run` |
| Preload or `initialize()` fails before the task exists | any exception | depends on the cause | `MODULE_RUNTIME_ERROR "module execution failed: <type>: <redacted text>"` | `core/task_manager/module_runner.py` · `ModuleRunner.run` |
| Input fails the input model; unknown protocol | `ValidationError` | no | `INPUT_VALIDATION_ERROR`; AG-UI modules get `RUN_ERROR` `INPUT_INVALID` first | `core/task_manager/module_runner.py` · `ModuleRunner.run` |
| Setup fails the setup model | `ValidationError` | no | `SETUP_VALIDATION_ERROR` | `core/task_manager/module_runner.py` · `ModuleRunner.run` |
| Setup missing, archived or unknown | `SetupNotFoundError` | no | `NOT_FOUND "setup not found: <setup_id>"` | `core/task_manager/module_runner.py` · `ModuleRunner.run` |
| Setup access denied; any `PERMISSION_DENIED` before the task exists | `PermissionDeniedError` | no | `SETUP_ACCESS_DENIED` | `core/task_manager/module_runner.py` · `ModuleRunner.run` |
| Setup access check failed | `UserProfileServiceError` | later | `SETUP_ACCESS_CHECK_FAILED` | `core/task_manager/module_runner.py` · `ModuleRunner.run` |
| Redis error in the runner, the reader or the dial-back drain | `RedisError` | later | `REDIS_UNAVAILABLE` | `core/task_manager/module_runner.py` · `ModuleRunner.run`; `grpc_servers/gateway_servicer.py` · `GatewayServicer._consume_guarded`, `GatewayServicer._run_dial_attempt` |
| Dial-back fails | — | — | `DIAL_BACK_UNREACHABLE` (channel build), `DIAL_BACK_RPC_ERROR` (BiDi error before the first reply, an unreachable consumer included), `DIAL_BACK_INTERNAL`, `DIAL_BACK_NO_QUERY`, `DIAL_BACK_IDLE_TIMEOUT` | `grpc_servers/gateway_servicer.py` · `GatewayServicer._run_dial_attempt` |
| `Stream` refused | — | no | `INVALID_ARGUMENT` ("invalid task_id", "seq out of range"), `NOT_FOUND "task not found"`, `DIAL_BACK_INTERNAL "unknown outbound task_id"`, each with `stream.end`, seq 0 | `grpc_servers/gateway_servicer.py` · `GatewayServicer.Stream` |
| `Stream` reader silent too long | — | attach again with `from_seq` | `STREAM_IDLE_TIMEOUT` | `grpc_servers/gateway_servicer.py` · `GatewayServicer._consume_guarded` |
| Module `initialize()` fails | any exception; a `ToolError` carries `retryable` | the `ToolError`'s flag, else none | failure frame `MODULE_INIT_FAILED` (redacted), no AG-UI frame (no run is open yet); then `stop()` | `modules/_base_module.py` · `BaseModule.start` |
| Module `run` fails | any exception; a `ToolError` carries `retryable` | the `ToolError`'s flag, else none | failure frame `MODULE_FAILED`; AG-UI `RUN_ERROR` `MODULE_FAILED` | `modules/_base_module.py` · `BaseModule._run_lifecycle` |
| A service refuses the module | `PermissionDeniedError` | no (`RunErrorCode.PERMISSION_DENIED`) | failure frame `PERMISSION_DENIED`; AG-UI `RUN_ERROR` | `modules/_base_module.py` · `BaseModule._notify_permission_denied` |
| Task cancelled | `CancelledError` | — | status `CANCELLED`, `stream.cancelled` then `stream.end` | `modules/_base_module.py` · `BaseModule._run_lifecycle` |
| Config setup fails, times out, or names an unknown job | — | — | `ModuleCodeModel` code `INTERNAL`, `StatusCode.DEADLINE_EXCEEDED` or `StatusCode.NOT_FOUND` | `modules/_base_module.py` · `BaseModule.start_config_setup`; `core/job_manager/single_job_manager.py` · `SingleJobManager.generate_config_setup_module_response` |
| Tool or HTTP failure in module code | `ToolError(message, retryable=)` | as set; `ToolHttpClient` sets true for 408, 425, 429, 5xx | the module's failure frame | `modules/tool_error.py` · `ToolError`; `modules/tool_http.py` · `ToolHttpClient.request` |
| Service call: retryable status after its retries, or circuit open | `TransientServerError` | yes | exception in module code | `grpc_servers/utils/grpc_client_wrapper.py` · `GrpcClientWrapper.exec_grpc_query` |
| Service call: any other final status | `ServerError "[gRPC-client:<svc>.<rpc>] [<CODE>] <details>"` | no | exception in module code | `grpc_servers/utils/grpc_client_wrapper.py` · `GrpcClientWrapper.exec_grpc_query` |
| Service call: `PERMISSION_DENIED` | `PermissionDeniedError` | no | exception; before the task exists `SETUP_ACCESS_DENIED`, inside a module a `PERMISSION_DENIED` frame | `grpc_servers/utils/grpc_client_wrapper.py` · `GrpcClientWrapper.exec_grpc_query`; `grpc_servers/interceptors/permission.py` · `PermissionClientInterceptor` |
| Secret, filesystem or user-profile call fails | `SecretServiceError`, `FilesystemServiceError`, `UserProfileServiceError` | — | exception in module code | `grpc_servers/utils/grpc_error_handler.py` · `GrpcErrorHandlerMixin.handle_grpc_errors` |
| M2M: no call slot | `M2MAtCapacityError` (a `RuntimeError`) | later | exception from `call_module` | `grpc_servers/m2m_call_registry.py` · `M2MCallRegistry.acquire_slot` |
| M2M: target breaker open | `M2MTargetUnavailable` | after the reset time | exception from `call_module` | `services/communication/grpc_communication.py` · `GrpcCommunication.call_module` |
| M2M: `AssociateTask` unconfirmed | `TransientServerError` | yes | exception; no call started | `services/communication/grpc_communication.py` · `GrpcCommunication.call_module` |
| M2M: no output in time | `M2MCallTimeout` | — | exception; target cancelled | `services/communication/grpc_communication.py` · `GrpcCommunication.call_module` |
| M2M: call reaped, or cut and not resumed | `RuntimeError` | — | exception; target cancelled | `services/communication/grpc_communication.py` · `GrpcCommunication.call_module`; `grpc_servers/m2m_call_registry.py` · `M2MCallRegistry._close_unresumed` |
| Agno module tool fails or times out | `ToolCallError` | — | error envelope; Agno hands `str(exc)` to the model | `community/agno/module_toolkit.py` · `ModuleToolkit._create_tool_wrapper` |
| Graph refusal | a `GraphServiceError` subclass chosen by `reason` (`QuotaExceededError`, `QueryRefusedError`, `VersionConflictError`, `GateViolationError`, `GraphPermissionError`, ...) | depends on the reason | exception; the service sends it in-band in the response or frame | `services/graph/errors.py` · `GraphServiceError` |
| Graph request malformed | `GraphInvalidRequestError` (a `ValueError`) | no | raised before sending; the service answers `INVALID_ARGUMENT` | `services/graph/graph_strategy.py` · `GraphStrategy.validate_request`; `services/graph/grpc_graph.py` · `GrpcGraph._transport_error` |
| Graph feature not provided | `GraphUnsupportedError` (a `NotImplementedError`) | no | `UNIMPLEMENTED` | `services/graph/grpc_graph.py` · `GrpcGraph._transport_error` |
| Graph call did not complete | `GraphTransportError(code, reason, retryable)` | `retryable` true for `UNAVAILABLE`, `RESOURCE_EXHAUSTED`, `ABORTED`, an open circuit and a full local engine | exception | `services/graph/grpc_graph.py` · `GrpcGraph._transport_error`; `services/graph/embedded/db.py` · `EmbeddedGraphDb.admit` |
| Model or run failure in an AG-UI module | `RUN_ERROR` with a `RunErrorCode` | true for the transient model codes, `TOOL_RESULTS_PARTIAL`, `AUTO_CONTINUE_LIMIT`, `RUN_INTERRUPTED`; omitted for `MODULE_FAILED`, `MODULE_INIT_FAILED`, `UNKNOWN`; false for the others | AG-UI event | `models/events/run_error_code.py` · `RunErrorCode.retryable` |
