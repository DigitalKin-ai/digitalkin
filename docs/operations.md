# Operations

Deploy, size and tune a module process. Every variable below is a pydantic-settings field under `src/digitalkin/models/settings/`; [environment_variables.md](environment_variables.md) is the full reference and `.env.exemple` the generated template (`task env-template`). This page names only the variables each decision needs.

## Deployment checklist

| Item | Requirement |
|---|---|
| Minimum env | `.env.minimum`: `CLIENT_CHANNEL_HOST`, `CLIENT_CHANNEL_PORT` (services provider), `DIGITALKIN_MODULE_ID`, `DIGITALKIN_REDIS_URL`, `SERVER_CHANNEL_ADVERTISE_HOST`. |
| Redis | Mandatory. The gateway raises `RuntimeError` at startup when `DIGITALKIN_REDIS_URL` is empty. Every key carries a TTL; run HA Redis, it is a single point of failure. Redis must be standalone or Sentinel: **Redis Cluster is not supported**, because the gateway's Lua scripts (`SendSignal`, the `stream.error` writer) touch several keys of one task (`idem:`, `cancel:`, `task:{id}:stream`, the signal channel) that a Cluster places on different slots (`CROSSSLOT`). |
| Advertise host | `SERVER_CHANNEL_ADVERTISE_HOST` is the address sent to the registry. It falls back to `SERVER_CHANNEL_HOST` (`[::]` by default), which other services cannot dial. Always set it. |
| Bind | `SERVER_CHANNEL_HOST` / `SERVER_CHANNEL_PORT` (default `[::]:50055`). |
| Service mode | `SERVICE_MODE=remote` (default) uses the gRPC strategies against the services provider; `local` uses the in-process `Default*` stubs. Redis is required in both modes. |
| TLS | `SERVER_CHANNEL_SECURITY` / `CLIENT_CHANNEL_SECURITY` = `secure` or `insecure` (default). Enable mutual TLS with `*_CHANNEL_MTLS=true`. |
| Certificates | Explicit paths via `*_CHANNEL_CREDENTIALS__KEY_PATH` / `__CERT_PATH` / `__ROOT_CERT_PATH`, otherwise read from directories: server `server.key`, `server.crt`, `ca.crt` in `CERTIFICATE_CERT_VOLUME`; client `ca.crt` (+ `client.key`, `client.crt` under mTLS) in `CERTIFICATE_SERVICES_PROVIDER_CERT_VOLUME`. Both default to `/certificates`. A missing file raises `SecurityError` at startup. |
| Event loop | `DIGITALKIN_UVLOOP=true` installs the uvloop policy at import of the server module. |

## Capacity model

A request passes these gates in order. Defaults are per process.

| Limit | Variable | Default | When hit |
|---|---|---|---|
| Concurrent inbound RPCs | `SERVER_MAX_CONCURRENT_RPCS` | `cpu_count × 200` | gRPC rejects the RPC with `RESOURCE_EXHAUSTED` before SDK code runs. |
| Gateway sessions | `DIGITALKIN_GATEWAY_MAX_STREAMS` | `20000` | `StartStream` returns `accepted=false`; the `idem:{id}` claim is released so the same `task_id` can be retried. |
| Admission gate (running + queued) | `DIGITALKIN_TASK_MANAGER_MAX_CONCURRENT_TASKS` + `DIGITALKIN_TASK_MANAGER_MAX_QUEUED_TASKS` | `500` + `5000` | Waits `DIGITALKIN_TASK_MANAGER_ADMISSION_TIMEOUT` (`5.0` s), then fails the task: `stream.error MODULE_RUNTIME_ERROR`. |
| Execution slot (queued task) | `DIGITALKIN_TASK_MANAGER_QUEUE_SLOT_TIMEOUT` | `600.0` s | Admitted task gave up waiting for a slot: `MODULE_RUNTIME_ERROR`. |
| Execution slot (queue disabled) | `DIGITALKIN_TASK_MANAGER_TASK_WAIT_TIMEOUT` | `30.0` s | Used only when `MAX_QUEUED_TASKS=0`: single semaphore, fails after the timeout. |
| Signal listener registrations | `DIGITALKIN_SIGNAL_MAX_TASKS` | `10000` | Registering one more task raises `RuntimeError`. Keep ≥ running tasks. |
| Redis default pool (XADD, SET, …) | `DIGITALKIN_REDIS_POOL_SIZE_DEFAULT` | `0` → `POOL_SIZE // 2` = `1000` | redis-py raises a connection error: `REDIS_UNAVAILABLE`. |
| Redis blocking pool (XREAD) | `DIGITALKIN_REDIS_POOL_SIZE_BLOCKING` | `0` → `POOL_SIZE // 2` = `1000` | Same. Separate pool so blocked readers never starve writers. |
| Outbound M2M calls (`call_module`) | `DIGITALKIN_M2M_CALL_MAX_CONCURRENT` | `200` | Waits `DIGITALKIN_M2M_CALL_ACQUIRE_TIMEOUT_S` (`30.0`), then raises `M2MAtCapacityError`. |
| M2M per-call output queue | `DIGITALKIN_M2M_CALL_QUEUE_MAXSIZE` | `1024` | Producer output is held until the caller drains. |
| Per-service bulkhead | `DIGITALKIN_BULKHEAD_DEFAULT_MAX`, `DIGITALKIN_BULKHEAD_{SERVICE}_MAX` | `50` | Opt-in: only code that enters `Bulkhead.for_service(id)` is limited. Raises `BulkheadFullError` after `DIGITALKIN_BULKHEAD_TIMEOUT` (`2.0` s). The SDK's own clients do not use it. |
| Setup cache | `DIGITALKIN_MODULE_SERVICER_SETUP_CACHE_MAX` / `_TTL` | `100` / `600.0` s | Oldest entry evicted; next task for that setup re-fetches it. |

`DIGITALKIN_JOB_MANAGER_BACKPRESSURE_STRATEGY` (`block` / `drop_oldest` / `reject`) and `_TIMEOUT` (`300.0` s) govern the in-memory session queue, which only config-setup uses. Task output goes straight to Redis and is not affected.

## Sizing guidance

1. **Execution slots are bounded by one event loop.** Each process runs one asyncio loop; every running task competes for it. A moderate `MAX_CONCURRENT_TASKS` with a deep queue sustains more throughput than a high one with no queue, because individual tasks finish faster without scheduling contention. Scale out with more processes, not more slots.
2. **Queue = expected burst − running slots.** A queued task holds no CPU, only a session entry.
3. **`SERVER_MAX_CONCURRENT_RPCS` ≥ open `Stream` reads + headroom.** `StartStream` and `SendSignal` are unary. Tasks start only through the dial-back, an outbound RPC, but two kinds of inbound `Stream` hold an RPC for a whole task: a client attached with `Stream` (replay/attach) and the dial-back of each of this module's own tool calls (up to `DIGITALKIN_M2M_CALL_MAX_CONCURRENT`). With consumers that attach to every task, set it ≥ `MAX_CONCURRENT_TASKS + MAX_QUEUED_TASKS`. The default (`cpu × 200`, e.g. 800 on 4 vCPU) is below the default task capacity (5500).
4. **`DIGITALKIN_GATEWAY_MAX_STREAMS` ≥ running + queued**, or `StartStream` refuses work the task manager could have queued.
5. **Redis connections.** Pools grow lazily up to `DIGITALKIN_REDIS_POOL_SIZE` (`2000`) per process. Keep `replicas × POOL_SIZE` under Redis `maxclients`. Size the blocking pool ≥ concurrent `Stream` readers.
6. **Keep the timer chain ordered**: `DIGITALKIN_MODULE_HEARTBEAT_INTERVAL_S` < `DIGITALKIN_GATEWAY_STREAM_READ_IDLE_TIMEOUT_S` and `DIGITALKIN_GATEWAY_DIAL_BACK_IDLE_TIMEOUT_S`; `DIGITALKIN_GATEWAY_DIAL_BACK_RECONNECT_WINDOW_S` ≤ `DIGITALKIN_GATEWAY_STREAM_REDIS_STREAM_TTL`.
7. **Containers with ephemeral IPs**: keep `CLIENT_GRPC_OPTIONS_DNS_RESOLUTION_MS` low (default `500`) and lower `CLIENT_GRPC_OPTIONS_MAX_RECONNECT_MS` to recover faster after a peer restart.

Example for a burst of ~3,600 tasks on one process with consumers attached through `Stream`:

```env
DIGITALKIN_TASK_MANAGER_MAX_CONCURRENT_TASKS=200
DIGITALKIN_TASK_MANAGER_MAX_QUEUED_TASKS=3600
SERVER_MAX_CONCURRENT_RPCS=4000
DIGITALKIN_UVLOOP=true
```

## Timeouts and keepalives

| What | Variable | Default |
|---|---|---|
| Unary client call deadline | `CLIENT_TIMEOUT` | `30.0` s |
| Registry search deadline | `DIGITALKIN_REGISTRY_SEARCH_TIMEOUT_S` | `10.0` s |
| Per-tool resolution | `DIGITALKIN_MODULE_TOOL_RESOLVE_TIMEOUT` | `10.0` s |
| Config-setup | `DIGITALKIN_JOB_MANAGER_CONFIG_SETUP_TIMEOUT` | `30.0` s |
| Liveness frame on silence | `DIGITALKIN_MODULE_HEARTBEAT_INTERVAL_S` | `30.0` s |
| `Stream` read with no new entry | `DIGITALKIN_GATEWAY_STREAM_READ_IDLE_TIMEOUT_S` | `300.0` s |
| XREAD block | `DIGITALKIN_GATEWAY_STREAM_STREAM_READ_BLOCK_MS` | `50` ms |
| Dial-back idle (reset on each chunk) | `DIGITALKIN_GATEWAY_DIAL_BACK_IDLE_TIMEOUT_S` | `300.0` s |
| Dial-back absolute ceiling | `DIGITALKIN_GATEWAY_DIAL_BACK_MAX_LIFETIME_S` | `3600.0` s |
| Grace after `stream.end` on dial-back | `DIGITALKIN_GATEWAY_DIAL_BACK_CLOSE_GRACE_S` | `2.0` s |
| Dial-back first reply (query, or resume cursor) | `DIGITALKIN_GATEWAY_DIAL_BACK_HANDSHAKE_TIMEOUT_S` | `30.0` s |
| Unanswered resumes re-dialed before a replay from the start | `DIGITALKIN_GATEWAY_DIAL_BACK_SILENT_RESUME_REDIALS` | `1` |
| Dial-back re-dial window / backoff base / cap | `DIGITALKIN_GATEWAY_DIAL_BACK_RECONNECT_WINDOW_S` / `_BACKOFF_BASE_S` / `_BACKOFF_MAX_S` | `300.0` / `3.0` / `5.0` s |
| M2M call lease (max time with no reader, renewed by every output read) | `DIGITALKIN_M2M_CALL_TTL_S` | `300.0` s |
| M2M per-output deadline | `DIGITALKIN_M2M_CALL_TIMEOUT_S` | `120.0` s |
| M2M resume window after a cut dial-back (keep < the per-output deadline) | `DIGITALKIN_M2M_CALL_RESUME_GRACE_S` | `10.0` s |
| M2M AssociateTask mint | `DIGITALKIN_M2M_CALL_ASSOCIATE_TIMEOUT_S` | `5.0` s |
| Redis per-command read | `DIGITALKIN_REDIS_SOCKET_TIMEOUT` | `15.0` s |
| Redis connection PING interval | `DIGITALKIN_REDIS_HEALTH_CHECK_INTERVAL` | `15` s |
| Client keepalive ping / ack timeout | `CLIENT_GRPC_OPTIONS_KEEPALIVE_TIME` / `_KEEPALIVE_TIMEOUT` | `15000` / `5000` ms |
| Server keepalive ping / ack timeout | `SERVER_GRPC_OPTIONS_KEEPALIVE_TIME` / `_KEEPALIVE_TIMEOUT` | `120000` / `20000` ms |
| Min ping interval (client must be ≥ server) | `CLIENT_GRPC_OPTIONS_MIN_PING_INTERVAL` / `SERVER_GRPC_OPTIONS_MIN_PING_INTERVAL` | `10000` / `10000` ms |
| Message size (each direction, both sides) | `*_GRPC_OPTIONS_MAX_RECEIVE_MESSAGE_LENGTH` / `_MAX_SEND_MESSAGE_LENGTH` | `104857600` B |

`DIGITALKIN_REDIS_SOCKET_TIMEOUT` is a client-side asyncio timer: a stalled event loop trips it and logs "Timeout reading from …" while Redis is healthy. Keep it above the XREAD block time and any tolerable loop stall.

## Retries and circuit breaker

| Layer | Where | Retries | Default | Variables |
|---|---|---|---|---|
| A. Channel retry (gRPC C++) | service config on each client channel | `UNAVAILABLE`, `RESOURCE_EXHAUSTED`, `DEADLINE_EXCEEDED` | **off** | `CLIENT_GRPC_OPTIONS_ENABLE_RETRIES=false`; `CLIENT_GRPC_RETRY_MAX_ATTEMPTS` (`5`), `_INITIAL_BACKOFF` (`0.1s`), `_MAX_BACKOFF` (`10s`), `_BACKOFF_MULTIPLIER` (`2.0`) |
| B. `exec_grpc_query` loop | every SDK unary client call | `UNAVAILABLE`, `INTERNAL`, `DEADLINE_EXCEEDED` | on | `CLIENT_MAX_RETRIES` (`2`, so 3 attempts), `CLIENT_BACKOFF_BASE_MS` (`50`, doubles per attempt) |
| Circuit breaker | per service, around layer B | opens on `UNAVAILABLE`, `INTERNAL`, `DEADLINE_EXCEEDED`, `UNKNOWN` (`RESOURCE_EXHAUSTED` is an answer: the storage service uses it for its quota) | on | `CLIENT_CIRCUIT_BREAKER_FAIL_MAX` (`5`), `CLIENT_CIRCUIT_BREAKER_RESET_TIMEOUT` (`30.0` s) |
| M2M breaker | per target `host:port` for `call_module` | — | on | `DIGITALKIN_M2M_CALL_BREAKER_FAIL_MAX` (`5`), `_RESET_TIMEOUT_S` (`30.0`) |
| XREAD retry | blocking Redis pool only | connection / timeout errors | on | `DIGITALKIN_REDIS_BLOCKING_READ_RETRIES` (`3`). The write pool never retries: a retried XADD duplicates a frame. |

An open breaker fails calls immediately with `TransientServerError` (a `ServerError`), without a network round-trip. Application codes (`NOT_FOUND`, `INVALID_ARGUMENT`, …) never trip it.

### Writes under retry

Layer B resends a write whose answer was lost, so the server may apply it twice. `exec_grpc_query` raises
`TransientServerError` when no answer confirmed a call (every attempt ended on a retryable status, or the circuit was
open): for a write, the outcome is unknown, and only a resend under the same `x-idempotency-key` is safe.

An idempotent write follows five steps: check the request locally, mint one `x-idempotency-key` per logical write
(never per attempt, never from the content: two equal costs are two costs), send it on every attempt, check the
answer is this write, and degrade on `TransientServerError`. A backend that does not read the key behaves as before.

`exec_grpc_query` mints the key for every unary call whose metadata has none, and sends it on all the attempts of that
call: any service can deduplicate a resend once its backend reads the header. A caller that resends one write later,
in another call, passes the key of its first send (a parked cost). `handle_grpc_errors` keeps `TransientServerError`
apart from a refusal, unless the strategy sets `failed_call_as_service_error`.

| Write | Key | A resent write after a lost answer | On `TransientServerError` |
|---|---|---|---|
| `CreateCost` | one per `add()` | answered the cost first recorded, debited once (horizon-back #463) | parked, resent under its key and the task ids of its first send: after the next confirmed cost, in `stop()` before `stream.end`, and at `close()`; one still unconfirmed at `close()` stays in the Redis outbox for the next start (`[VALIDATE COST-HANDED-OFF]`), or is logged with its request (name, type, quantity, ids) when Redis is unreachable too (`[VALIDATE COST-LOST]`) |
| `AssociateTask` | one per `call_module` | names the same sub-task, listed once by the parent (horizon-back #463) | the call fails before `StartStream`: nothing ran on the target |
| `CreateSetup` | one per call, not read by the backend | a second setup: names are not unique | raised |
| `UploadFiles` | one per call, not read by the backend | never resent: sent once per 100 files under `CLIENT_UPLOAD_TIMEOUT` (300 s), since a resent batch would be stored twice | raised; the chunks already sent stay uploaded |
| `CreateRecord` | the record id | `ALREADY_EXISTS` for a record this call created, when the unique index `storage_owner_record_uq` is applied | raised |
| `DeleteRecord` | the record id | `NOT_FOUND` for a record this call deleted | raised |
| `Update*`, `Set*`, `ChangeVisibility`, `RegisterModule`, `Heartbeat` | the target id | the same state again | raised |

#### Why the backend refuses a cost

| Answer | Cause | SDK |
|---|---|---|
| `INVALID_ARGUMENT` | the request breaks a `buf.validate` rule, or carries no mission id | raised: the same request is refused again |
| `UNAUTHENTICATED` "Missing x-task-id metadata" | no task bound to the call | raised; a parked cost carries the ids of its first send, so a resend at shutdown has them |
| `UNAUTHENTICATED` "Invalid or inactive task" | the task's message is no longer `streaming`: the run ended (Horizon caches a task's authentication for 2 min) | raised; parked costs are resent before `stream.end` so they land while the run is live. A resend refused this way is unbillable: `[VALIDATE COST-UNBILLABLE]`, kept in `outbox:dead:cost` |
| `PERMISSION_DENIED` "Access denied" | the request's mission is not the task's | raised |
| `INTERNAL` "Authentication error" | the backend could not read the task | retried, then parked |
| `INTERNAL` "Error creating cost" | a database error, or the first attempt under the key still running (`Once` pending) | retried, then parked: a later resend under the key answers the recorded cost. After a failed insert the backend answers the stored error for the key until its sweep (about 6 min; DEV-1116) |
| `UNAVAILABLE`, `DEADLINE_EXCEEDED`, open circuit | no answer | retried, then parked |

The flush in `stop()` is bounded by `CLIENT_COST_FLUSH_TIMEOUT` (default 10 s), so a cost service that hangs
cannot hold back `stream.end`; what is still parked is tried once more at `close()`, within the same budget, then
left in the outbox.

#### Durable outbox

A parked cost is also written to Redis, so a stopped or crashed process does not lose it:

| Key | Holds | TTL |
|---|---|---|
| `outbox:cost` (hash) | one field per unconfirmed cost: its idempotency key → the request, the task ids of its first send and the cost config | `DIGITALKIN_REDIS_OUTBOX_TTL` (604800 s, 7 days) from the last write |
| `outbox:dead:cost` (hash) | a cost the backend refused for good, or an entry that cannot be read back: the entry, the refusal and the time | same |

- A confirmed resend deletes the field (`[VALIDATE COST-RESENT]`).
- `SingleJobManager.start()` resends, in a background task, what the hash holds (`[VALIDATE COST-RECOVERED]`). The key
  and the task ids of the first send travel with the resend, so a cost the backend recorded before the crash is
  answered, not counted twice. Two processes recovering the same entry are safe for the same reason.
- The outbox recovers only the costs of a task still live. Horizon's `CreateCost` authenticates the call's task and
  accepts it only while the task's message is `streaming` (plus a 2-minute cache). A crashed module leaves its run
  `streaming` until Horizon's reconciler fails it after 10 minutes without output: a restart within that window bills
  the costs. A cost left at `close()` (after `stream.end`) or recovered later is refused.
- A resend refused for good (`INVALID_ARGUMENT`, `PERMISSION_DENIED`) moves to `outbox:dead:cost`
  (`[VALIDATE COST-LOST]`, then `[VALIDATE OUTBOX-DEAD]`, ERROR). A resend refused `UNAUTHENTICATED` (its task is no
  longer live) is logged per cost with its name, quantity, task and mission ids as unbillable
  (`[VALIDATE COST-UNBILLABLE]`, ERROR), and kept there with the reason `task not live, unbillable: …`. Bill those by
  hand from that hash, within its TTL: `HGETALL outbox:dead:cost`. Until Horizon accepts a keyed cost after its run
  closed, a cost that reaches it only after the run ended ends up there.
- Redis failing never fails the cost: the in-memory copy still holds it (`[VALIDATE OUTBOX-UNAVAILABLE]`).

Only costs go through the outbox. A storage or setup write is read back by the module that made it, so parking it
would answer a later read with stale data; those writes raise `TransientServerError` and the module decides. A
fire-and-forget write that nothing reads back (an audit or a metric record) is the next candidate.

`ToolHttpClient` resends only `GET`, `HEAD`, `OPTIONS`, `PUT` and `DELETE`. `StartStream` is never resent: the target's
`idem:{task_id}` claim refuses a second dial of one task.

Leave layer A off. Enabling it stacks it under layer B (up to `5 × 3` attempts per call) and on a cold channel returning `UNAVAILABLE` produced multi-second stalls. Enable it only for a client whose calls bypass `exec_grpc_query`, and then lower `CLIENT_MAX_RETRIES`.

Signals have no retry layer: `SendSignal` is one Redis script (tombstone `SET cancel:{id}` + `PUBLISH signal_ch:{id}`). If Redis is down it returns `success=false` and the client retries.

## Stream retention

| Key | TTL / bound | Variable | Default |
|---|---|---|---|
| `task:{id}:stream` before EOS | sliding, re-armed on every output | `DIGITALKIN_GATEWAY_STREAM_REDIS_STREAM_INITIAL_TTL` | `600` s |
| `task:{id}:stream` after EOS | fixed | `DIGITALKIN_GATEWAY_STREAM_REDIS_STREAM_TTL` | `360` s |
| `task:{id}:stream` length | approximate `MAXLEN ~` trim | `DIGITALKIN_GATEWAY_STREAM_REDIS_STREAM_MAXLEN` | `1000` entries |
| `idem:{id}` claim | until EOS, then the post-EOS stream TTL | `DIGITALKIN_REDIS_IDEM_TTL` | `3600` s |
| `cancel:{id}` tombstone | fixed | same as `REDIS_STREAM_INITIAL_TTL` | `600` s |
| Resume `seq` upper bound | the stream's real last seq (read with `XREVRANGE`, only when `from_seq > 0`) | none | — |

A resume cursor (`from_seq` on a client `Stream`, the cursor of a `stream.resume`) is accepted up to the stream's real last label and refused past it (`INVALID_ARGUMENT`, `seq out of range`); a stream whose newest entries carry no seq cannot be measured, so any cursor is served. `DIGITALKIN_M2M_CALL_TTL_S` is a lease: the time an outbound call may go with no reader, renewed by every output the caller consumes, heartbeats included; a lapsed lease reaps the call and cancels its target. A task emitting more than `MAXLEN` frames loses its oldest frames for late readers or resumes. Raise `MAXLEN` for chatty modules that must be fully replayable. Keep the post-EOS TTL ≥ the dial-back reconnect window so a finished stream survives a consumer reboot.

## Shutdown order

`ModuleServer.stop_async(grace)` (`src/digitalkin/grpc_servers/module_server.py`):

| Step | Action |
|---|---|
| 1 | Health service enters graceful shutdown (`NOT_SERVING`). |
| 2 | Deregister the module from the registry. |
| 3 | Stop the gRPC server; in-flight RPCs get `grace` seconds. |
| 4 | `job_manager.stop()`: cancel running tasks (reason `shutdown`), release the Redis signal listener. Each task gets the 10 s signal wait, then a forced cancel and 10 s more; a task that still runs (it swallows `CancelledError`) is abandoned (`[VALIDATE CANCEL-ABANDONED]`) and the shutdown goes on, its session cleanup bounded the same way. |
| 5 | Gateway servicer stop. |
| 6 | Module servicer resource shutdown. |
| 7 | Close the gateway Redis client. |
| 8 | Clear module shared state, close the registry client, close all cached gRPC channels. |

Each step logs and continues on failure. Give the orchestrator's termination grace period more than `grace` plus a few seconds for steps 4-8.

## Observability

| Signal | Source |
|---|---|
| Console level | `DIGITALKIN_LOG_LEVEL` (`INFO`) |
| Rotating file | `DIGITALKIN_LOG_DIR` (empty = off) or `DIGITALKIN_LOG_FILE`; level `DIGITALKIN_LOG_FILE_LEVEL` (`DEBUG`) |
| Production format | When `RAILWAY_SERVICE_NAME` is set, logs are compact single-line JSON; otherwise indented, coloured JSON. |
| Correlation IDs | Every SDK gRPC call carries `x-task-id`, `x-setup-id`, `x-mission-id` metadata (client interceptor); the server interceptor binds them to the context so every log record includes them. |
| Validation markers | `[VALIDATE <ID>]` log lines mark fixes awaiting production confirmation; see [validation_checklist.md](validation_checklist.md). |
| Profiling | `DIGITALKIN_PROFILER` (`none`, `pyinstrument`, `yappi`, `viztracer`), output in `DIGITALKIN_PROFILE_OUTPUT_DIR`. |

There is no built-in metrics or tracing in `src/digitalkin`. `examples/monitoring/` is an optional add-on to copy into a project: a metrics collector, a gRPC interceptor, a `/metrics` HTTP exporter, and a Prometheus + Grafana compose stack with a dashboard.

## Failure modes

| Symptom | `stream.error` code | Likely cause | Knob |
|---|---|---|---|
| `StartStream` → `accepted=false` | none | No or invalid `x-client-address` (the dial-back is the only start), gateway at `MAX_STREAMS`, invalid IDs, or `task_id` already claimed | `DIGITALKIN_GATEWAY_MAX_STREAMS` |
| RPC fails `RESOURCE_EXHAUSTED` | none | `SERVER_MAX_CONCURRENT_RPCS` reached | `SERVER_MAX_CONCURRENT_RPCS` |
| Task fails ~5 s after start under load | `MODULE_RUNTIME_ERROR` (admission rejected) | Running + queued at capacity | `DIGITALKIN_TASK_MANAGER_MAX_QUEUED_TASKS`, more replicas |
| Task fails after a long wait | `MODULE_RUNTIME_ERROR` (queue slot timeout) | Slots held by long tasks | `DIGITALKIN_TASK_MANAGER_MAX_CONCURRENT_TASKS`, `_QUEUE_SLOT_TIMEOUT` |
| Module raised | `MODULE_RUNTIME_ERROR` | Module code | — |
| Bad input / setup | `INPUT_VALIDATION_ERROR` / `SETUP_VALIDATION_ERROR` | Payload does not match the module models | — |
| Setup refused | `SETUP_ACCESS_DENIED` | Caller lacks access to the setup | — |
| Setup not found | `NOT_FOUND` (`setup not found: <setup_id>`) | The setup is missing or archived in the setup service | — |
| Setup access unknown | `SETUP_ACCESS_CHECK_FAILED` | The user-profile service failed or refused `CheckResourceAccess` (`UNAUTHENTICATED` for a task it does not know); the status is in the module log | — |
| Redis errors, "Too many connections" | `REDIS_UNAVAILABLE` | Redis down, pool exhausted, loop stall tripping the socket timer | `DIGITALKIN_REDIS_POOL_SIZE*`, `DIGITALKIN_REDIS_SOCKET_TIMEOUT` |
| Reader stops after silence | `STREAM_IDLE_TIMEOUT` | Producer died without EOS, or a module silent past the timeout | `DIGITALKIN_GATEWAY_STREAM_READ_IDLE_TIMEOUT_S`, heartbeat |
| Dial-back stops after silence | `DIAL_BACK_IDLE_TIMEOUT` | No output for the idle window | `DIGITALKIN_GATEWAY_DIAL_BACK_IDLE_TIMEOUT_S`, heartbeat |
| Consumer never reached | `DIAL_BACK_UNREACHABLE` | Bad callback address, firewall/NAT | — |
| Dial-back BiDi broke before output | `DIAL_BACK_RPC_ERROR` | Consumer server error or channel closed | keepalives |
| Consumer accepted but never replied | `DIAL_BACK_NO_QUERY` | Consumer sent no first reply within the handshake timeout, or answered with a `stream.*` sentinel (a refusal) | `DIGITALKIN_GATEWAY_DIAL_BACK_HANDSHAKE_TIMEOUT_S` |
| Unexpected gateway error | `DIAL_BACK_INTERNAL` | Bug; see gateway logs. Also the answer to a dial-back (`stream.init` or `stream.resume`) for a tool call this process no longer holds | — |
| Tool call fails `cut and not resumed before stream.end` | none (`RuntimeError` in `call_module`) | The target's dial-back dropped and no `stream.resume` came within the resume window; the target task is cancelled | `DIGITALKIN_M2M_CALL_RESUME_GRACE_S` |
| Multi-second gap on first calls to a cold service | none | Channel retry (layer A) enabled | `CLIENT_GRPC_OPTIONS_ENABLE_RETRIES=false` |
| Calls fail instantly with `ServerError` | none | Circuit breaker open | `CLIENT_CIRCUIT_BREAKER_*` |

Codes are defined in `src/digitalkin/models/grpc_servers/stream_error_codes.py`; the wire format is in [gateway_protocol.md](gateway_protocol.md).

## Reference load test

2026-06-18, hosted gateway, 50 workers for 1200 s, dial-back over ngrok, agentic module (~27 events per call), uvloop, client gzip off, 180 s call timeout.

| Metric | p50 / p95 / p99 |
|---|---|
| `StartStream` → first message | 86 / 145 / 294 ms |
| Second message | 181 / 273 / 843 ms |
| → first model text | 13.8 / 21.0 / 25.4 s |
| → `stream.end` | 21.5 / 30.2 / 34.7 s |

2,734 calls, 0 failures, flat throughput. Call duration was dominated by the model, not transport.
