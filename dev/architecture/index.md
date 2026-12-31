# Architecture

How a DigitalKin module process is built, how one task runs through it, where state lives, and why it is built this way. Messages, sentinels and error codes are in [Gateway protocol](https://digitalkin.com/dev/gateway_protocol/index.md). Every limit, default and refusal is in [Limits](https://digitalkin.com/dev/limits/index.md); variable names are in [Environment variables](https://digitalkin.com/dev/environment_variables/index.md); tuning and deployment are in [Operations](https://digitalkin.com/dev/operations/index.md). A plain-language version of the choices is in [Why it is built this way](https://digitalkin.com/dev/overview/choices/index.md).

Paths are relative to `src/digitalkin/` unless they start with `tests/` or are a root file.

## 1. Scope and dependencies

The SDK is a Python library for building **modules**. Each module runs as one gRPC server process. That process embeds its own gateway: there is no standalone gateway process. Redis is required.

| Dependency                | Role                                                                                                                                                                                                                                                | SDK side                                                                                                                                                                                                                                                                                                                          | Source                                                                                                                                |
| ------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------- |
| Backend services provider | `StorageService`, `CostService`, `FilesystemService`, `SetupService`, `UserProfileService` (also `CheckResourceAccess` and `GetSetupSecret`), `GraphService` (knowledge graph), `GatewayService.AssociateTask` (mints module-to-module child tasks) | gRPC clients only: the `Grpc*` strategies in `services/`. All dial one backend, `CLIENT_CHANNEL_HOST` / `CLIENT_CHANNEL_PORT`, unless a module passes its own `client_config`                                                                                                                                                     | `services/services_config.py` · `ServicesConfig.init_strategy`; `utils/env_manager.py` · `EnvManager.client_config`                   |
| Registry service          | Module catalogue and search                                                                                                                                                                                                                         | `RegisterModule` once at start, after a 1 s health check, on the same client config. A failed check or registration raises `RuntimeError` and the server does not start. `deregister()` at stop only logs. The SDK sends no `Heartbeat` (`GrpcRegistry.heartbeat` has no caller): expiry of an entry is the registry's own policy | `grpc_servers/module_server.py` · `ModuleServer._init_and_register`; `services/registry/grpc_registry.py` · `GrpcRegistry.deregister` |
| Consumer (BFF)            | Starts tasks; hosts its own `GatewayService.Stream` endpoint                                                                                                                                                                                        | Passes that endpoint in `x-client-address`; the module dials back to it                                                                                                                                                                                                                                                           | `grpc_servers/gateway_servicer.py` · `GatewayServicer.StartStream`                                                                    |
| Redis                     | Output streams, idempotency claims, cancel tombstones, signal pub/sub, cost outbox                                                                                                                                                                  | `core/task_manager/redis/` (keys in §5)                                                                                                                                                                                                                                                                                           | `core/task_manager/redis/redis_client.py` · `RedisClient`                                                                             |
| `agentic-mesh-protocol`   | Proto stubs and `buf.validate` rules                                                                                                                                                                                                                | Imported as `agentic_mesh_protocol.<service>.v1`                                                                                                                                                                                                                                                                                  | `pyproject.toml`                                                                                                                      |

In local mode (`SERVICE_MODE=local`) the `Default*` strategies replace the backend: no service is dialed, and the graph runs on the in-process engine (§2). Remote mode builds the server's client config from the environment; local mode builds none. The registry is contacted only when the server has one, and the dial-back needs one too, so a local server runs tasks only when it is given a `client_config` (source: `grpc_servers/module_server.py` · `ModuleServer.__init__`, `ModuleServer.start_async`; `grpc_servers/gateway_servicer.py` · `GatewayServicer._run_dial_attempt`).

The local strategies are deprecated: `DefaultStorage`, `DefaultCost`, `DefaultFilesystem`, `DefaultRegistry`, `DefaultCommunication`, `DefaultUserProfile`, `DefaultSecret` and `DefaultSetup` raise a `DeprecationWarning` (PEP 702) when built or subclassed, and are no longer kept equal to the services. Use the `Grpc*` strategy or `SERVICE_MODE=remote`, the `ModuleSettings` default, which builds none of them. Two local classes stay supported: `DefaultGraph`, the local graph engine kept aligned on the graph service, and `DefaultIdentity`, used in both modes (there is no remote identity strategy). `ServicesConfig()` built without a mode still defaults to local (source: `services/services_config.py` · `ServicesConfig`; `models/settings/module.py` · `ModuleSettings.services_mode`).

## 2. Topology

```
flowchart LR
    C["Consumer / BFF<br/>hosts GatewayService.Stream"]
    subgraph P["Module process (one port)"]
        MS["ModuleService<br/>ConfigSetupModule, Get*"]
        GW["GatewayService<br/>StartStream · Stream · SendSignal"]
        RUN["ModuleRunner → SingleJobManager → module"]
        SV["services/ strategies<br/>Grpc* (remote) or Default* (local)"]
        KG["DefaultGraph + EmbeddedGraphDb<br/>(local mode)"]
    end
    R[("Redis")]
    B["Backend services provider<br/>Storage · Cost · Filesystem · Setup · UserProfile<br/>GraphService · AssociateTask"]
    REG["Registry"]
    C -- "StartStream · SendSignal · Stream (replay)" --> GW
    GW -- "dial-back Stream to x-client-address" --> C
    GW --> RUN
    GW <--> R
    RUN <--> R
    RUN --> SV
    SV -- "gRPC (CLIENT_CHANNEL_*)" --> B
    SV -.-> KG
    P -- "RegisterModule (once, at start)" --> REG
```

| Served on the module port                                                                                                                                                       | Implemented by                | Notes                                                                                                                                 | Source                                                                    |
| ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------- | ------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------- |
| `ModuleService`: `ConfigSetupModule`, `GetModuleInput`, `GetModuleSelectInput`, `GetModuleOutput`, `GetModuleSetup`, `GetModuleSecret`, `GetConfigSetupModule`, `GetModuleCost` | `ModuleServicer`              | `StartModule`, `StopModule` and `GetModuleUserInfo` are in the proto, not implemented: gRPC answers `UNIMPLEMENTED`                   | `grpc_servers/module_servicer.py` · `ModuleServicer`                      |
| `GatewayService`: `StartStream`, `Stream`, `SendSignal`                                                                                                                         | `GatewayServicer`             | `AssociateTask` answers `UNIMPLEMENTED`: the backend serves it                                                                        | `grpc_servers/gateway_servicer.py` · `GatewayServicer.AssociateTask`      |
| `grpc.health.v1`, reflection                                                                                                                                                    | `BaseServer`                  | Health turns `NOT_SERVING` first at shutdown                                                                                          | `grpc_servers/_base_server.py` · `BaseServer`                             |
| Request ids                                                                                                                                                                     | `RequestIdServerInterceptor`  | Async server only; binds `x-task-id`, `x-setup-id`, `x-mission-id` from metadata for logs, outbound calls and the `SendSignal` checks | `grpc_servers/interceptors/request_ids.py` · `RequestIdServerInterceptor` |
| `buf.validate` on unary requests                                                                                                                                                | `ValidationServerInterceptor` | Async server only; malformed requests abort `INVALID_ARGUMENT`; streaming RPCs pass through                                           | `grpc_servers/interceptors/validation.py` · `ValidationServerInterceptor` |

### Package map (`src/digitalkin/`)

| Package                                             | Contents                                                                                                                                                                                                                                                                                       |
| --------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `modules/`                                          | `BaseModule` lifecycle, `ArchetypeModule`, `ToolModule`, `TriggerHandler`, trigger discovery                                                                                                                                                                                                   |
| `models/`                                           | Pydantic models: `DataModel`, `SetupModel`, `ModuleContext`, `ModuleStatus`, `StreamErrorCode`, settings (`models/settings/`)                                                                                                                                                                  |
| `mixins/`                                           | Context helpers for modules: AG-UI (`AgUiMixin`), cost, storage, filesystem, file history, logger                                                                                                                                                                                              |
| `services/`                                         | One strategy per service (local `Default*`, deprecated except `DefaultGraph` and `DefaultIdentity`; remote `Grpc*`), `ServicesConfig`, `GrpcCommunication` (module-to-module)                                                                                                                  |
| `services/graph/`                                   | Knowledge graph: `GraphStrategy`; `GrpcGraph` (remote); `DefaultGraph` over `EmbeddedGraphDb`, a pyoxigraph engine (`embedded/`); the typed client `KnowledgeGraph` behind `context.graph` (`client/`); the SHACL-to-gate compiler (`rules/`)                                                  |
| `services/knowledge/`                               | The user's connected sources and MCP connections behind `context.knowledge`: `KnowledgeStrategy` (`search`, `get_connection_tools`, `call_connection_tool`); `GrpcKnowledge` (remote, the Service Provider's `ContextService`); `DefaultKnowledge` (local, an in-memory corpus, no connection) |
| `core/job_manager/`                                 | `SingleJobManager`: preloads and runs module instances in-process, tracks config-setup sessions apart from task slots                                                                                                                                                                          |
| `core/task_manager/`                                | `BaseTaskManager` (slots and admission queue), `LocalTaskManager`, `TaskExecutor`, `TaskSession`, `ModuleRunner`                                                                                                                                                                               |
| `core/task_manager/redis/`                          | `RedisClient` (split pools), `ProtoStreamReader`, `RedisIdempotency`, `SharedRedisListener`, `RedisOutbox`                                                                                                                                                                                     |
| `core/resilience/`, `core/profiling/`               | `log_unhandled`; `StepTimer`, `TaskProfiler`                                                                                                                                                                                                                                                   |
| `grpc_servers/`                                     | `ModuleServer`, `ModuleServicer`, `GatewayServicer`, `StreamRegistry`, `M2MCallRegistry`                                                                                                                                                                                                       |
| `grpc_servers/interceptors/`, `grpc_servers/utils/` | Server request-ID and validation interceptors; client request-ID and permission interceptors; `GrpcClientWrapper.exec_grpc_query`, `CircuitBreaker`, validators                                                                                                                                |
| `community/agno/`                                   | Agno adapter: `AgnoStreamAdapter`, HITL runner, `ModuleToolkit`, AG-UI tools                                                                                                                                                                                                                   |
| `community/agno/toolkits/graph/`                    | `GraphTools`, the agent toolkit over `context.graph`: ten protocols (describe, search, edit, validate, inspect, import, export, schema, rules, drop)                                                                                                                                           |
| `utils/`                                            | Schema helpers, env manager, package discovery, proto utils                                                                                                                                                                                                                                    |

### Where the graph sits

`context.graph` is a `KnowledgeGraph` wrapping the `graph` strategy that `ServicesConfig` picks for the mode. Remote: `GrpcGraph` calls `GraphService` on the same backend as the other services. Local: `DefaultGraph`, an in-process stand-in for that service, on one `EmbeddedGraphDb` per `ServicesConfig`. Every local RPC runs in a worker thread under the database lock, so the event loop never blocks. Queries run on engine threads: 8 run and 32 wait; once all are taken, an organization already holding 3 places is refused at once, and any query past the queue is refused `UNAVAILABLE` (`SHARD_UNAVAILABLE`, retryable) (source: `services/graph/embedded/strategy.py` · `DefaultGraph`; `services/graph/embedded/db.py` · `EmbeddedGraphDb`). Scopes, rights and graph limits are in [Knowledge graph](https://digitalkin.com/dev/knowledge_graph/index.md).

## 3. Flows

### 3.1 Run flow

```
sequenceDiagram
    participant C as Consumer
    participant G as GatewayServicer
    participant R as Redis
    participant MR as ModuleRunner
    participant JM as SingleJobManager / LocalTaskManager
    participant M as Module
    C->>G: StartStream{task_id, setup_id, mission_id} + x-client-address
    G->>G: validate ids + address, local dedup
    G->>R: EVAL claim idem:{id}
    G->>G: StreamRegistry.register (cap)
    G->>R: pipeline DEL · XADD stream.start (seq 0) · EXPIRE · GET cancel:{id}
    G-->>C: accepted=true
    G->>C: dial-back Stream: stream.init
    C-->>G: first reply = query
    G->>MR: run(query)
    MR->>MR: resolve setup · setup model · tool cache · input model
    MR->>R: EXISTS cancel:{id}
    MR->>JM: preload_instance (ModuleFactory + prepare)
    MR->>R: EXISTS cancel:{id}
    MR->>JM: run_instance → create_task (slot, may queue)
    JM->>M: TaskExecutor: module.start() as one asyncio task
    MR->>R: EXISTS cancel:{id}
    M->>MR: callbacks.send_message → _on_output
    MR->>R: XADD task:{id}:stream + EXPIRE stream, idem
    G->>R: XREAD (ProtoStreamReader)
    G->>C: StreamRequest frames … stream.end
```

1. **Admission** (`GatewayServicer.StartStream`). On the async server, `buf.validate` runs first: a `task_id` outside `[a-zA-Z0-9_:.-]{1,256}`, a `setup_id` without the `setups:` prefix or a `mission_id` without `missions:` aborts with `INVALID_ARGUMENT`. Then ids failing `GatewayValidator`, or a missing or invalid `x-client-address` (host 1-253 characters, port 1-65535, no wildcard), give `accepted=false`: the dial-back is the only way to start a task. A task already in the local registry is refused. The `idem:{id}` claim must return `CLAIMED`; `RECLAIMED`, `TAKEN` or a Redis error give `accepted=false`.
1. **Capacity.** `StreamRegistry.register` refuses past `DIGITALKIN_GATEWAY_MAX_STREAMS` (20000) and the claim is released. Nothing is evicted.
1. **Seed.** One pipeline drops any stale stream, writes `stream.start` (seq 0), arms the 600 s TTL and reads a pre-start tombstone. A tombstone from another mission is deleted (compare-and-delete). A seed failure, or a `StartStream` cut before the dial-back is scheduled, releases the claim and the session.
1. **Dial-back** (`GatewayServicer._dial_consumer`). The gateway opens the consumer's `Stream` and sends `stream.init`. The query arrives as the consumer's **first reply** on that bidi, never in `StartStream`. No reply within `DIGITALKIN_GATEWAY_DIAL_BACK_HANDSHAKE_TIMEOUT_S` (30 s), or a `stream.*` sentinel as first reply, gives `DIAL_BACK_NO_QUERY` and releases the claim. The dial-back channel reuses the process's client config (security, credentials, options); a server built without one fails the dial with `DIAL_BACK_INTERNAL`.
1. **Setup** (`ModuleServicer.resolve_setup`). `CheckResourceAccess`, then the setup cache (100 entries, 600 s TTL, concurrent misses coalesced), then `SetupStrategy.get_setup`. Then the setup model, the per-setup tool cache and the input model, in sequence.
1. **Instance.** `ModuleRunner.run` checks `cancel:{id}`, calls `SingleJobManager.preload_instance` (`ModuleFactory` + `prepare()`), checks the tombstone again, then `run_instance`. `LocalTaskManager.create_task` takes a slot (§4.3) and hands `module.start()` to `TaskExecutor` as one asyncio task. A third tombstone check follows.
1. **Heartbeat.** From the start of `ModuleRunner.run`, before setup resolution, the runner writes a liveness frame after `DIGITALKIN_MODULE_HEARTBEAT_INTERVAL_S` (30 s) of silence: `stream.heartbeat` while there is no module or no open AG-UI run, an AG-UI state delta on `/run/heartbeatAt` once one is open. Setup, preload and the slot wait beat too. The beat stops at `stream.end`, before a runner `stream.error`, on every early exit, and with the task once the task exists.
1. **Output** (`_on_output`). Writes are serialized per task, so entries land in seq order. Each output is one pipeline: `XADD {pb, seq}` with `MAXLEN ~1000`, `EXPIRE` stream (600 s), `EXPIRE` idem (3600 s). `stream.end` becomes a separate `XADD {eos: true}` with no `MAXLEN`, then two `EXPIRE` to 360 s. A write Redis refuses (`ResponseError`) gives its seq back; a write whose reply was lost keeps it, since the entry may have landed. An output after `stream.end` is dropped and logged.
1. **Relay.** The gateway reads with `ProtoStreamReader` (`XREAD`, 50 entries, 50 ms block, on the blocking pool). Entries are raw bytes parsed with `ParseFromString`; a corrupt entry is dropped and logged by id and size; a seq jump is logged as a gap. The read position lives in memory only. Every relay ends with `stream.end`.
1. **Reconnect.** If the bidi dies before `stream.end`, the gateway re-dials the same address with `stream.resume`; the consumer answers its cursor in `seq`. A resume unanswered for the handshake timeout is a cut and is re-dialed; after `DIGITALKIN_GATEWAY_DIAL_BACK_SILENT_RESUME_REDIALS` (1) silent re-dials, the next silent resume delivers the stream from its start. Re-dials wait a uniform 3-5 s within a 300 s window per outage; a consumer that answers re-arms the window. The module is never re-run. `FAILED_PRECONDITION`, `NOT_FOUND` and `INVALID_ARGUMENT` from the consumer are never re-dialed. A dial-back that gives up before `stream.end` cancels the task with reason `grpc_service_error` (`stream.cancelled` + `stream.end`); a runner that has not reached `create_task` ends with `stream.error` `MODULE_RUNTIME_ERROR` instead. A task read through `Stream` at that moment runs on for that reader. An idle dial-back (300 s without output) ends with `DIAL_BACK_IDLE_TIMEOUT` + `stream.end` and cancels the module.
1. **Late client.** A consumer may open the gateway's `Stream` with `from_seq` to replay or attach. When the session is gone but the Redis stream exists, it is replayed. `Stream` never starts a task: the first frame's `data` is dropped. A `from_seq` past the stream's last seq gives `INVALID_ARGUMENT` ("seq out of range").
1. **No multi-turn input.** Follow-up frames from the consumer are logged and dropped.

Task output always goes through Redis: `preload_instance` takes the output callback as a required argument. The in-memory session queue serves `ConfigSetupModule` only (source: `core/job_manager/single_job_manager.py` · `SingleJobManager.preload_instance`, `SingleJobManager.create_config_setup_instance_job`).

### 3.2 Cancel flow

```
sequenceDiagram
    participant C as Caller
    participant G as GatewayServicer.SendSignal
    participant R as Redis
    participant L as SharedRedisListener
    participant E as TaskExecutor / TaskSession
    participant M as Module
    C->>G: SendSignal(cancel{task_id}) + x-mission-id
    G->>R: EVAL: owner check on idem:{id} · SET cancel:{id} EX 600 · PUBLISH signal_ch:{id}
    G-->>C: success (false: foreign mission, unknown task, Redis error)
    R-->>L: PSUBSCRIBE signal_ch:* (one per process)
    L->>E: dispatch_signal → task.cancel() (first cancel only)
    E->>M: CancelledError → status CANCELLED → stop()
    M->>R: stream.cancelled + stream.end
```

- **One Lua script** (`GatewayServicer.SendSignal`). It reads `idem:{id}`. When the task is claimed by another mission than the caller's `x-mission-id`, it returns at once and writes nothing (`success=false`). Otherwise it sets `cancel:{id}` to the caller's mission with `EX 600` and publishes `{action: "cancel", task_id, published_at_ns}`. A caller without `x-mission-id` passes unchecked; the gateway logs it.
- **Unknown task.** Without an idem key the tombstone is still written and `success=false` is returned. A later `StartStream` for that id honours it, unless the tombstone names another mission (§3.1 step 3).
- **Race with startup.** `ModuleRunner` checks `cancel:{id}` before preload, after preload and after `run_instance`. A hit writes `stream.cancelled` + `stream.end`, stops the preloaded instance, or cancels the new task.
- **Dispatch.** One `PSUBSCRIBE signal_ch:*` per process (`SharedRedisListener`, ref-counted, released by `SingleJobManager.stop()`). Its process id is a UUID, since `getpid()` is 1 in Docker. An identical consecutive payload for a task is dropped, and only the first cancel of a task lands (`pending_signal_action`). The loop re-subscribes after an error with a backoff of 0.1 s doubling to 10 s. Cancel latency is logged at DEBUG as `[perf] signal_dispatch: e2e_ms=` (source: `core/task_manager/redis/redis_signal.py` · `SharedRedisListener`).
- **Ending.** The `CancelledError` reaches `BaseModule._run_lifecycle` (status `CANCELLED`); `start()`'s `finally` calls `stop()`, which writes `stream.cancelled` + `stream.end`. The later `TaskSession.cleanup()` → `stop()` is a no-op.
- **Stop.** `SendSignalRequest` is a oneof of `cancel` and `invalidate`: there is no stop signal. A `stop` action published on `signal_ch:{id}` by another process is handled as a cancel; only the recorded reason differs.

### 3.3 Module-to-module flow

`GrpcCommunication.call_module` (source: `services/communication/grpc_communication.py` · `GrpcCommunication.call_module`):

1. Per-target circuit breaker (§6.2): open, or half-open with its probe in flight, fails fast with `M2MTargetUnavailable`.
1. A concurrency slot from `M2MCallRegistry` (200 calls; wait up to 30 s, then `M2MAtCapacityError`).
1. Backend `AssociateTask(parent_task_id)` mints the child `task_id` (5 s per attempt). One `x-idempotency-key` rides every attempt, so a retried mint names the same sub-task. A call outside a running task is refused before it; a mint no answer confirmed fails the call with `TransientServerError` before `StartStream`.
1. The call is registered in `M2MCallRegistry` with its query and an output queue (1024 items).
1. `StartStream` on the target, advertising this process's own gateway in `x-client-address`.
1. The target dials back into this process's `Stream` with `stream.init`. The gateway sees a known outbound `task_id` and hands the bidi to `M2MCallRegistry.handle_dial_back_receive`, which sends the query first, then queues outputs until `stream.end` or a fatal `stream.error`.
1. A dial-back cut before either keeps the call for `DIGITALKIN_M2M_CALL_RESUME_GRACE_S` (10 s, twice the target's 5 s re-dial backoff cap). The target's re-dial opens with `stream.resume`; the registry answers with the last `seq` received. Without a re-dial the call fails with `RuntimeError`.
1. Each output must arrive within `DIGITALKIN_M2M_CALL_TIMEOUT_S` (120 s, else `M2MCallTimeout`). A call nobody reads for `DIGITALKIN_M2M_CALL_TTL_S` (300 s, a lease renewed by every read, heartbeats included) is reaped by a sweeper every 30 s. A cancelled caller, a cut nobody resumed, a silent call and a reaped call send a best-effort `SendSignal(cancel)` (2 s) to the target.

### 3.4 Invalidation flow

```
sequenceDiagram
    participant C as Caller
    participant G as GatewayServicer (process A)
    participant H as Cache handler
    participant R as Redis
    participant L as SharedRedisListener (every process)
    C->>G: SendSignal(invalidate{scope}) + x-setup-id
    G->>H: _handle_cache_invalidation(scope, setup_id)
    G->>R: PUBLISH signal_ch:_global_ {action, setup_id, origin}
    G-->>C: success=true
    R-->>L: pmessage (process A skips its own origin)
    L->>H: same handler in each other process
```

`SendSignal(invalidate)` runs the local handler, then publishes on `signal_ch:_global_` tagged with this process's id. Every other process runs the same handler; the sender skips its own message. A failed publish leaves the invalidation local and still answers `success=true` (source: `grpc_servers/module_server.py` · `ModuleServer._handle_cache_invalidation`).

| Scope      | Effect in each process                                                                                                                                                                     |
| ---------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `CHANNELS` | Closes every cached outbound channel: in-flight backend calls and dial-back streams on them are cut (a cut dial-back is re-dialed, §3.1 step 10). Clears stubs and client circuit breakers |
| `MODELS`   | Clears the `SetupModel` clean-model cache                                                                                                                                                  |
| `SETUP`    | Drops the setup cache entry and in-flight resolution of `x-setup-id`; without it, skipped with a warning                                                                                   |
| `TOOLS`    | Drops the tool cache entry of `x-setup-id`; without it, skipped with a warning                                                                                                             |
| `SHARED`   | `clear_shared()`: new instances get an empty `context.shared`; running tasks keep the old dict                                                                                             |
| `ALL`      | The whole setup and tool caches, then `SHARED`, `MODELS` and `CHANNELS`                                                                                                                    |

## 4. Lifecycle, capacity and shutdown

### 4.1 Module lifecycle

| Step                            | What happens                                                                                                                                                                                | Source                                           |
| ------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------ |
| `prepare(setup, callback)`      | Idempotent. Sets `callbacks.send_message`; archetypes only: builds the tool cache and `rehydrate_loaded_tools()`; then `initialize()`, then `init_handlers()`                               | `modules/_base_module.py` · `BaseModule.prepare` |
| `start(input, setup, callback)` | `prepare()`, then `run()` dispatching on `input.root.protocol` to a `TriggerHandler`; `stop()` in `finally`                                                                                 | `modules/_base_module.py` · `BaseModule.start`   |
| `stop(cancel_reason)`           | Idempotent. `cleanup()`, flush of file history and parked costs, then `stream.cancelled` when cancelled, and `stream.end`. No `stream.end` when `send_message` was never set (config setup) | `modules/_base_module.py` · `BaseModule.stop`    |

`TaskSession.cleanup()` calls `module.stop()` before `context.cleanup()`; a second `stop()` is a no-op.

Runtime loads outlive the turn through the mission's `loaded_tools` storage collection (`LoadedToolStore`): a tool module (`load_manager` action `tool`) comes back in `prepare()` through `rehydrate_loaded_tools()`; a user's connection (action `connection`) comes back in `AgnoHitlRunner.handle_agui_input`, before every run and resume, through `LoadManager.restore_connections()`, which rebuilds only the connections the run's `connection_tools` entry still lists, and tells the model which loaded ones are gone. A resumed run's stored system message gets the same list. Neither adds a message to the history. `load_manager` action `unload_connection` drops a connection and its record.

### 4.2 Statuses

`ModuleStatus`: `CREATED`, `STARTING`, `RUNNING`, `STOPPING`, `STOPPED`, `FAILED`, `CANCELLED`, `NOT_FOUND`. On the run path: a run that ends goes `CREATED → STOPPING → STOPPED`; a cancel sets `CANCELLED`, which `stop()` moves to `STOPPING`, then `STOPPED`; a failure sets `FAILED`, which `stop()` keeps. `STARTING` is never set. `RUNNING` is set only by `start_config_setup` (source: `modules/_base_module.py` · `BaseModule._run_lifecycle`, `BaseModule.stop`). Task status lives in `TaskSession`: `pending → running → completed | cancelled | failed`.

### 4.3 Task slots and the admission queue

| Limit (per process)                | Default                                              | At the limit                                                                       | Source                                                                           |
| ---------------------------------- | ---------------------------------------------------- | ---------------------------------------------------------------------------------- | -------------------------------------------------------------------------------- |
| Task slots                         | 500 (`DIGITALKIN_TASK_MANAGER_MAX_CONCURRENT_TASKS`) | The task waits for a slot (queue mode)                                             | `core/task_manager/base_task_manager.py` · `BaseTaskManager.__init__`            |
| Admission gate                     | slots + 5000 (`..._MAX_QUEUED_TASKS`)                | Waits 5 s (`..._ADMISSION_TIMEOUT`), then `RuntimeError` "System at full capacity" | `core/task_manager/base_task_manager.py` · `BaseTaskManager._acquire_with_queue` |
| Queue wait                         | 600 s (`..._QUEUE_SLOT_TIMEOUT`)                     | `RuntimeError` "Queued task waited … for execution slot, giving up"                | `core/task_manager/base_task_manager.py` · `BaseTaskManager._acquire_with_queue` |
| Legacy mode (`MAX_QUEUED_TASKS=0`) | one wait of 30 s (`..._TASK_WAIT_TIMEOUT`)           | `RuntimeError` "Maximum concurrent tasks … reached"                                | `core/task_manager/base_task_manager.py` · `BaseTaskManager._acquire_direct`     |
| After shutdown                     | —                                                    | `RuntimeError` "Task manager is shut down"                                         | `core/task_manager/base_task_manager.py` · `BaseTaskManager._acquire_task_slot`  |

- Admission runs in `create_task`, after `StartStream` returned, the dial-back got the query and the module was preloaded. A queued task holds its preloaded module, its `ModuleRunner` coroutine and its outbound dial-back bidi. It holds no inbound RPC, so `SERVER_MAX_CONCURRENT_RPCS` does not bound the queue.
- A refusal or a queue timeout surfaces as `stream.error` `MODULE_RUNTIME_ERROR` + `stream.end`, and the preloaded instance is stopped (source: `core/task_manager/module_runner.py` · `ModuleRunner.run`).
- Waiters get slots in FIFO order. Completion releases the slot and the gate in the shielded `_cleanup_task`.
- Sizing rule: `QUEUE_SLOT_TIMEOUT` must cover (queue depth / slots) × task duration, or deep queues time out. A queued dial-back task beats while it waits (§3.1 step 7), so the 300 s dial-back idle timeout does not end it.
- Fewer than 20 % free slots logs a warning. Config-setup sessions (`ConfigSetupModule`) take no slot; a config setup that does not answer within `DIGITALKIN_JOB_MANAGER_CONFIG_SETUP_TIMEOUT` (30 s) returns `DEADLINE_EXCEEDED` (source: `core/job_manager/single_job_manager.py` · `SingleJobManager`).

### 4.4 Shutdown order

`ModuleServer.stop_async(grace)` (source: `grpc_servers/module_server.py` · `ModuleServer.stop_async`):

| Step                            | What happens                                                                                                                                                                                                                                                                          |
| ------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 1. Health                       | `NOT_SERVING`                                                                                                                                                                                                                                                                         |
| 2. Registry                     | `deregister()`: logs only; the entry stays until the registry expires it                                                                                                                                                                                                              |
| 3. Server stop                  | No new RPC. `grace` defaults to `None`: in-flight inbound RPCs (a late-client `Stream`, a `ConfigSetupModule`) are aborted at once; a number gives them that many seconds                                                                                                             |
| 4. `job_manager.stop()`         | Stops the cost-outbox recovery; marks every task `shutdown`; for all tasks in parallel, publishes a cancel, waits up to 10 s, force-cancels, waits up to 10 s more; a task still running is abandoned and logged. New admissions are refused. Then releases the shared Redis listener |
| 5. Gateway stop                 | Cancels the M2M sweeper and open resume windows; `StreamRegistry` cancels the dial-back tasks and tears down remaining sessions                                                                                                                                                       |
| 6. `module_servicer.shutdown()` | Closes the `GrpcSetup` and `GrpcUserProfile` channels, the servicer's `RedisClient` and the registry cache channel; clears the setup, tool and model caches                                                                                                                           |
| 7. Gateway Redis                | Closes the gateway's `RedisClient`                                                                                                                                                                                                                                                    |
| 8. Shared state                 | `clear_shared()`                                                                                                                                                                                                                                                                      |
| 9. Registry client              | Closed                                                                                                                                                                                                                                                                                |
| 10. Channels                    | `close_all_cached_channels()`: every outbound channel closed, circuit breakers cleared                                                                                                                                                                                                |

The SDK installs no `SIGTERM` handler and no caller in `src/` passes a `grace`: the host process decides both.

## 5. Redis

### 5.1 Keys

| Key                  | Type and value                                                                            | Written by                                                                                                                                                              | TTL                                                                | Notes                                                                                                                                                           | Source                                                                                                                        |
| -------------------- | ----------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------- |
| `task:{id}:stream`   | Stream of `{pb, seq}` entries, last entry `{eos: true}`                                   | `StartStream` seed (`stream.start`, seq 0); `ModuleRunner._on_output` (one entry per output); `_emit_fatal_to_redis` (`stream.error` at the next seq + EOS, one script) | 600 s from the seed, re-armed by every output; 360 s after EOS     | `MAXLEN ~1000` (approximate) on per-output `XADD` only; the seed, EOS and fatal writes trim nothing, and the seed entry is trimmed with the head like any other | `grpc_servers/gateway_servicer.py` · `GatewayServicer.StartStream`; `core/task_manager/module_runner.py` · `ModuleRunner.run` |
| `idem:{id}`          | String `{process_id}\|{mission_id}`                                                       | `RedisIdempotency.claim` (Lua: set only when absent)                                                                                                                    | 3600 s, re-armed by every output; 360 s after EOS or a fatal error | Deleted when the registry is full, the seed fails, `StartStream` is cut, or the dial fails before the runner starts                                             | `core/task_manager/redis/redis_idempotency.py` · `RedisIdempotency.claim`                                                     |
| `cancel:{id}`        | String: caller mission (empty without `x-mission-id`)                                     | `SendSignal` (Lua)                                                                                                                                                      | 600 s (`DIGITALKIN_GATEWAY_STREAM_REDIS_STREAM_INITIAL_TTL`)       | `StartStream` deletes a tombstone of another mission                                                                                                            | `grpc_servers/gateway_servicer.py` · `GatewayServicer.SendSignal`                                                             |
| `signal_ch:{id}`     | Pub/sub, JSON with `action: "cancel"` and `task_id` (`SendSignal` adds `published_at_ns`) | `SendSignal`; `RedisTaskManager.send_signal` (task-manager cancels, shutdown)                                                                                           | —                                                                  | Received by every process (`PSUBSCRIBE signal_ch:*`)                                                                                                            | `services/task_manager/redis_task_manager.py` · `RedisTaskManager.send_signal`                                                |
| `signal_ch:_global_` | Pub/sub, JSON `{action: "invalidate_<scope>", setup_id, published_at_ns, origin}`         | `SendSignal(invalidate)`                                                                                                                                                | —                                                                  | The sender skips its own `origin`                                                                                                                               | `grpc_servers/gateway_servicer.py` · `GatewayServicer.SendSignal`                                                             |
| `outbox:cost`        | Hash: idempotency key → unconfirmed cost                                                  | `RedisOutbox.keep` (from `GrpcCost`)                                                                                                                                    | 604800 s from the last write                                       | Resent by the next `SingleJobManager.start()`; see [Operations](https://digitalkin.com/dev/operations/index.md)                                                 | `core/task_manager/redis/redis_outbox.py` · `RedisOutbox.keep`                                                                |
| `outbox:dead:cost`   | Hash: idempotency key → `{entry, reason, at}`                                             | `RedisOutbox.bury`                                                                                                                                                      | 604800 s from the last write                                       | Costs refused for good, for billing reconciliation                                                                                                              | `core/task_manager/redis/redis_outbox.py` · `RedisOutbox.bury`                                                                |

TTL variables: `DIGITALKIN_GATEWAY_STREAM_REDIS_STREAM_INITIAL_TTL` (600), `DIGITALKIN_GATEWAY_STREAM_REDIS_STREAM_TTL` (360), `DIGITALKIN_GATEWAY_STREAM_REDIS_STREAM_MAXLEN` (1000), `DIGITALKIN_REDIS_IDEM_TTL` (3600), `DIGITALKIN_REDIS_OUTBOX_TTL` (604800).

### 5.2 Two clients per process

| Client          | Created in                                | Used by                                                                                                                                 | Source                                                                      |
| --------------- | ----------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------- |
| Gateway client  | `ModuleServer._register_gateway_servicer` | `GatewayServicer` (claim, seed, cancel and invalidation scripts, `XREAD` relay) and `ModuleRunner` (output pipelines, tombstone checks) | `grpc_servers/module_server.py` · `ModuleServer._register_gateway_servicer` |
| Servicer client | `ModuleServicer.__init__`                 | `SingleJobManager`: `RedisTaskManager` and its `SharedRedisListener` (`PSUBSCRIBE`, `PUBLISH`), `RedisOutbox`                           | `grpc_servers/module_servicer.py` · `ModuleServicer.__init__`               |

Each `RedisClient` opens two pools on the same URL, each half of `DIGITALKIN_REDIS_POOL_SIZE` (2000) unless `DIGITALKIN_REDIS_POOL_SIZE_DEFAULT` / `_POOL_SIZE_BLOCKING` are set. A process can therefore hold up to 2 × `POOL_SIZE` connections. Past a pool's size, redis-py raises `ConnectionError` "Too many connections".

| Pool     | Commands                                                | Retries                                                                                                | Source                                                             |
| -------- | ------------------------------------------------------- | ------------------------------------------------------------------------------------------------------ | ------------------------------------------------------------------ |
| Default  | `XADD`, pipelines, `EVAL`, `PUBLISH`, `EXISTS`, pub/sub | None: a retried `XADD` would duplicate a frame                                                         | `core/task_manager/redis/redis_client.py` · `RedisClient.__init__` |
| Blocking | `XREAD`                                                 | 3 (`DIGITALKIN_REDIS_BLOCKING_READ_RETRIES`), exponential 0.01-0.5 s, on connection and timeout errors | `core/task_manager/redis/redis_client.py` · `RedisClient.__init__` |

Both pools return raw bytes, use a 15 s socket timeout and a 15 s connection health check. At gateway start both pools of the gateway client are pinged (5 s); a failure raises `RedisUnreachableError` and the server does not start (source: `grpc_servers/gateway_servicer.py` · `GatewayServicer.start`).

## 6. Resilience

### 6.1 Outbound gRPC calls

| Layer                          | Behaviour                                                                                                                                                                                                                                                                  | Source                                                                                  |
| ------------------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------- |
| Channel retry (gRPC core)      | **Off.** On only with `CLIENT_GRPC_OPTIONS_ENABLE_RETRIES=true`: 5 attempts, 0.1-10 s, ×2 (`CLIENT_GRPC_RETRY_*`)                                                                                                                                                          | `models/settings/client/grpc.py` · `GrpcClientSettings`                                 |
| `exec_grpc_query` (unary)      | 2 retries (`CLIENT_MAX_RETRIES`), 50 ms then 100 ms (`CLIENT_BACKOFF_BASE_MS`), on `UNAVAILABLE`, `INTERNAL`, `DEADLINE_EXCEEDED`. `CLIENT_TIMEOUT` (30 s) applies per attempt, so a call can last 3 × 30 s + 0.15 s. One `x-idempotency-key` per call rides every attempt | `grpc_servers/utils/grpc_client_wrapper.py` · `GrpcClientWrapper.exec_grpc_query`       |
| Final errors                   | Retryable codes after the last attempt: `TransientServerError`; `PERMISSION_DENIED`: `PermissionDeniedError`; any other status: `ServerError`                                                                                                                              | `grpc_servers/utils/grpc_client_wrapper.py` · `GrpcClientWrapper.exec_grpc_query`       |
| Streams                        | Retried only before the first frame; a client stream never; an upload (300 s, `CLIENT_UPLOAD_TIMEOUT`) is never resent                                                                                                                                                     | `grpc_servers/utils/grpc_client_wrapper.py` · `GrpcClientWrapper.exec_grpc_stream`      |
| `GrpcGraph`                    | Retries `UNAVAILABLE` only; `CLIENT_TIMEOUT` is one budget for the whole call, retries included; streams 300 s                                                                                                                                                             | `services/graph/grpc_graph.py` · `GrpcGraph`                                            |
| Schema reads of another module | `get_module_schemas`, `get_module_config_schema`: sent once, no breaker                                                                                                                                                                                                    | `services/communication/grpc_communication.py` · `GrpcCommunication.get_module_schemas` |

### 6.2 Circuit breakers

**Client breaker**, one per `service_name` (so `GrpcSecret` and `GrpcUserProfile` share `UserProfileService`). It opens after 5 consecutive failures (`CLIENT_CIRCUIT_BREAKER_FAIL_MAX`) and lets one probe through after 30 s (`CLIENT_CIRCUIT_BREAKER_RESET_TIMEOUT`). Failures are `UNAVAILABLE`, `INTERNAL`, `DEADLINE_EXCEEDED` and `UNKNOWN` (`GrpcGraph`: `UNAVAILABLE`, `UNKNOWN`, `INTERNAL`). Any other status, `RESOURCE_EXHAUSTED` (a storage quota) and `PERMISSION_DENIED` included, counts as an answer. It counts one outcome per call, not per attempt. An open circuit raises `TransientServerError` without a call. It also guards `exec_grpc_stream` and `exec_grpc_client_stream` (source: `grpc_servers/utils/circuit_breaker.py` · `CircuitBreaker`).

**Epoch rule.** Every state change bumps the breaker's epoch. A call reads the epoch when it is admitted and records its outcome with it. An outcome of an older epoch is ignored: a reply landing after the circuit opened does not close it; only the half-open probe does. An outcome recorded without an epoch always counts.

**M2M breaker**, one per target `host:port` (`DIGITALKIN_M2M_CALL_BREAKER_FAIL_MAX` 5, `DIGITALKIN_M2M_CALL_BREAKER_RESET_TIMEOUT_S` 30 s), kept for the 256 most recent targets (source: `grpc_servers/m2m_call_registry.py` · `M2MCallRegistry.breaker_for`). It follows the epoch rule: `GrpcCommunication.call_module` reads the epoch when the call is admitted and tags every outcome with it, and the sweeper charges a reaped call with the epoch stored on its registry entry. A late success no longer closes an open circuit, and a stale reap no longer extends the open window (source: `services/communication/grpc_communication.py` · `GrpcCommunication.call_module`; `grpc_servers/m2m_call_registry.py` · `M2MCallRegistry._sweep_loop`; `models/grpc_servers/m2m.py` · `_M2MCallEntry.breaker_epoch`).

### 6.3 Server and channel options

| Option                         | Server (`SERVER_GRPC_OPTIONS_*`) | Client (`CLIENT_GRPC_OPTIONS_*`)          | gRPC key                                                                                              |
| ------------------------------ | -------------------------------- | ----------------------------------------- | ----------------------------------------------------------------------------------------------------- |
| Keepalive time                 | 120000 ms                        | 15000 ms                                  | `grpc.keepalive_time_ms`                                                                              |
| Keepalive timeout              | 20000 ms                         | 5000 ms                                   | `grpc.keepalive_timeout_ms`                                                                           |
| Minimum ping interval          | 10000 ms                         | 10000 ms                                  | server `grpc.http2.min_ping_interval_without_data_ms`; client `grpc.http2.min_time_between_pings_ms`  |
| Pings without calls            | permitted                        | permitted                                 | `grpc.keepalive_permit_without_calls`                                                                 |
| Pings without data             | 0 (unlimited)                    | —                                         | `grpc.http2.max_pings_without_data`                                                                   |
| Message size, send and receive | 100 MiB                          | 100 MiB                                   | `grpc.max_send_message_length`, `grpc.max_receive_message_length`                                     |
| DNS re-resolution              | —                                | 500 ms                                    | `grpc.dns_min_time_between_resolutions_ms`                                                            |
| Reconnect backoff              | —                                | 1000 ms initial, 500 ms min, 10000 ms max | `grpc.initial_reconnect_backoff_ms`, `grpc.min_reconnect_backoff_ms`, `grpc.max_reconnect_backoff_ms` |

Server-wide: at most `cpu_count × 200` concurrent RPCs (`SERVER_MAX_CONCURRENT_RPCS`, then `RESOURCE_EXHAUSTED`); requests over 96 KiB (`SERVER_GRPC_VALIDATION_OFFLOAD_BYTES`) are validated in a worker thread (source: `models/settings/server/server.py` · `ServerSettings`; `models/settings/server/grpc.py` · `GrpcServerSettings`).

### 6.4 Failure paths

The gateway `Stream` never aborts: a fatal error is `stream.error` (fatal) + `stream.end`. Only the unary `StartStream` and `SendSignal` can be aborted, with `INVALID_ARGUMENT`, by the validation interceptor (and `AssociateTask`, always `UNIMPLEMENTED`). Codes are listed in [Gateway protocol](https://digitalkin.com/dev/gateway_protocol/index.md).

| Failure                                                                                 | What the stream gets                                                                                                              | Claim                                                                                                       | Source                                                                                                                             |
| --------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------- |
| Dial-back fails before the runner starts (unreachable, no query, sentinel reply)        | `stream.error` `DIAL_BACK_*` + EOS                                                                                                | Released: the task id can be retried                                                                        | `grpc_servers/gateway_servicer.py` · `GatewayServicer._dial_consumer`                                                              |
| Setup unknown or denied, setup or input invalid, admission refused, module runner error | `stream.error` + EOS; a preloaded instance is stopped                                                                             | Kept, 360 s                                                                                                 | `core/task_manager/module_runner.py` · `ModuleRunner.run`                                                                          |
| Runner cancelled before `create_task`                                                   | `stream.error` `MODULE_RUNTIME_ERROR` + EOS; the cancel is re-raised                                                              | Kept, 360 s                                                                                                 | `core/task_manager/module_runner.py` · `ModuleRunner.run`                                                                          |
| Module raises                                                                           | `ModuleCodeModel` `MODULE_FAILED` (AG-UI modules also `RUN_ERROR`), then `stream.end` from `stop()`                               | Kept, 360 s                                                                                                 | `modules/_base_module.py` · `BaseModule._run_lifecycle`                                                                            |
| Producer dies without EOS                                                               | Reader: `STREAM_IDLE_TIMEOUT` after 300 s; dial-back: `DIAL_BACK_IDLE_TIMEOUT` after 300 s                                        | Expires 3600 s after the last output (`DIGITALKIN_REDIS_IDEM_TTL`), or 360 s after the dial-back idle error | `grpc_servers/gateway_servicer.py` · `GatewayServicer._consume_guarded`, `GatewayServicer._run_dial_attempt`                       |
| Redis error                                                                             | Reader and dial-back: `REDIS_UNAVAILABLE` sent straight to the consumer; runner: written to the stream when Redis takes the write | —                                                                                                           | `grpc_servers/gateway_servicer.py` · `GatewayServicer._consume_guarded`; `core/task_manager/module_runner.py` · `ModuleRunner.run` |
| Cancel during task cleanup                                                              | Cleanup is shielded: it finishes, then the cancel is re-raised                                                                    | —                                                                                                           | `core/task_manager/base_task_manager.py` · `BaseTaskManager._cleanup_task`                                                         |

Idle guards: reader `DIGITALKIN_GATEWAY_STREAM_READ_IDLE_TIMEOUT_S` (300 s), dial-back `DIGITALKIN_GATEWAY_DIAL_BACK_IDLE_TIMEOUT_S` (300 s), dial-back RPC lifetime `DIGITALKIN_GATEWAY_DIAL_BACK_MAX_LIFETIME_S` (3600 s, then a re-dial).

## 7. Technical choices and alternatives

Each choice lists what was chosen, the alternatives considered, why, what it costs, and where the code shows it. The alternatives and the history of each choice are the project's account: they are not in the current code, and this repository holds no record of them.

### 7.1 Redis Streams as the only transport

- **Chosen.** Every task output is an entry of `task:{id}:stream`; the gateway reads it back with `XREAD`. Redis is the only infrastructure dependency.
- **Alternatives.** Taskiq workers over RabbitMQ (`aio-pika`, `rstream`); gRPC straight from the module to the consumer, with no log in between.
- **Why.** One system instead of two (Taskiq + RabbitMQ + SurrealDB). Output is durable, numbered by `seq`, replayable, and survives a consumer cut.
- **Cost.** One Redis round trip per output plus the read; retention bounded by `MAXLEN` and TTL; Redis on the path of every task.
- **Evidence.** `pyproject.toml` lists `redis[hiredis]` and no Taskiq or RabbitMQ client; `core/task_manager/module_runner.py` · `ModuleRunner.run`; `core/task_manager/redis/proto_streams.py` · `ProtoStreamReader`.

### 7.2 SurrealDB removed

- **Chosen.** No database in the SDK. Task state lives in process memory (`TaskSession`, `StreamSession`); what must outlive the process is in Redis: the stream, the claim, the tombstone, the cost outbox.
- **Alternative.** SurrealDB for distributed task state.
- **Why.** It was part of the second moving system; durability moved to the stream.
- **Cost.** No queryable task history in the SDK. A run stays on the process that accepted it: another replica can replay its stream, not take the run over.
- **Evidence.** No SurrealDB dependency in `pyproject.toml`; `docker-compose.yml` runs no database: only `tests-redis` and the `tests` runner; `grpc_servers/stream_session.py` · `StreamSession` holds only the task id, its readers and a stop event.

### 7.3 gRPC and Protobuf

- **Chosen.** gRPC (`grpc.aio`) for every call between processes; messages and `buf.validate` rules from `agentic-mesh-protocol`.
- **Alternatives.** None recorded.
- **Why.** A typed contract shared across languages, streaming RPCs, compact binary encoding.
- **Cost.** A consumer must host a gRPC server for the dial-back; the contract lives in a separate package; request rules are enforced only on the async server.
- **Evidence.** `pyproject.toml` (`agentic-mesh-protocol`, `grpcio-*`, `protovalidate`); `grpc_servers/interceptors/validation.py` · `ValidationServerInterceptor`.

### 7.4 Gateway embedded in the module process

- **Chosen.** `ModuleServer` registers `GatewayServicer` next to `ModuleServicer` on one port; the gateway hands the query to `ModuleRunner` in-process.
- **Alternatives.** A standalone gateway process calling the module's `StartModule` over a gRPC loopback (deleted); a standalone gateway behind a load balancer (never built).
- **Why.** One port; no loopback hop and no second RPC surface; module-to-module dial-backs land on the caller's own gateway.
- **Cost.** Gateway and module share one event loop and one process's limits.
- **Evidence.** `grpc_servers/module_server.py` · `ModuleServer._register_gateway_servicer`, which also hands the gateway's `M2MCallRegistry` to `GrpcCommunication.set_m2m_call_registry`.

### 7.5 Dial-back as the only start path

- **Chosen.** `StartStream` is unary and returns once the task is seeded. The module dials the consumer's `GatewayService.Stream` at `x-client-address` and receives the query as the first reply.
- **Alternatives.** A server-streaming response on the start RPC (`StartModule`); a split `ProduceStream` / `ConsumeStream` pair; dial-back as an opt-in "push mode".
- **Why.** The same three RPCs with the direction inverted, no extra proto. The module can re-dial and resume from the consumer's cursor. Module-to-module calls reuse the path.
- **Cost.** The consumer must host a gRPC server the module can reach; a missing or invalid address refuses the task; a server without a client config cannot dial back.
- **Evidence.** `grpc_servers/gateway_servicer.py` · `GatewayServicer.StartStream`, `GatewayServicer._dial_consumer`.

### 7.6 Redis mandatory, no in-memory fallback

- **Chosen.** An empty `DIGITALKIN_REDIS_URL` raises `RuntimeError` when the server is built; a failed PING at gateway start raises `RedisUnreachableError`.
- **Alternative.** Fall back to an in-memory queue when Redis is absent or down.
- **Why.** One code path, embedded or deployed.
- **Cost.** A Redis outage stops starts (`accepted=false`) and output (`REDIS_UNAVAILABLE`); Redis must be run highly available.
- **Evidence.** `grpc_servers/module_server.py` · `ModuleServer._register_gateway_servicer`; `grpc_servers/module_servicer.py` · `ModuleServicer.__init__`; `grpc_servers/gateway_servicer.py` · `GatewayServicer.start`.

### 7.7 In-band `stream.*` sentinels instead of gRPC status

- **Chosen.** Lifecycle and errors travel as data in the stream: seven `stream.*` protocols. `Stream` never aborts.
- **Alternatives.** gRPC status codes and proto enums; envelope messages (`GatewayResponse`, `StreamStatus`, `ServerHeartbeat`, `Checkpoint`).
- **Why.** One observation surface across languages. Errors are stored in Redis and replayed with the output.
- **Cost.** Consumers must read the `protocol` field of every frame; a gRPC error on the bidi itself still means a cut.
- **Evidence.** `grpc_servers/gateway_servicer.py` · `GatewayServicer.Stream`, `GatewayServicer._emit_fatal_to_redis`; `models/module/utility.py` · `UtilityProtocol`.

### 7.8 Split Redis pools

- **Chosen.** Each `RedisClient` has a default pool (writes, no retry) and a blocking pool (`XREAD`, 3 retries).
- **Alternative.** One shared pool.
- **Why.** A blocking `XREAD` holds its connection for up to the block time; on a shared pool, readers starve `XADD` and `PUBLISH`. Only the read is idempotent, so only it retries.
- **Cost.** Each kind of command gets half the pool; each active reader holds a blocking-pool connection.
- **Evidence.** `core/task_manager/redis/redis_client.py` · `RedisClient.__init__`; `models/settings/redis.py` · `RedisPoolSettings`; `tests/core/redis/test_redis_client_commands.py`.

### 7.9 One `PSUBSCRIBE` per process

- **Chosen.** `SharedRedisListener` holds one `PSUBSCRIBE signal_ch:*` and calls `task.cancel()` directly.
- **Alternatives.** One subscription per task; a polled per-task queue fed by batched sends (50 items or 100 ms) with priority eviction.
- **Why.** No per-task subscription, queue or poller: a cancel is one dispatch.
- **Cost.** Every process receives every task's signals and filters them locally. Past `DIGITALKIN_SIGNAL_MAX_TASKS` (10000) a task runs without cancel delivery (warning only).
- **Evidence.** `core/task_manager/redis/redis_signal.py` · `SharedRedisListener`; `tests/integration/redis/test_signal_pubsub_real.py`.

### 7.10 Idempotency claim

- **Chosen.** `StartStream` claims `idem:{id}` = `{process_id}|{mission_id}` in one Lua script; only `CLAIMED` proceeds.
- **Alternatives.** Local dedup only. The claim was removed once, then restored.
- **Why.** A retried or duplicated `StartStream`, after the session was torn down or on another replica, must not re-run the module. The value also ties a cancel to the owning mission.
- **Cost.** One script per start. A task id that reached the runner cannot start again until its claim expires (360 s after EOS): a retry uses a new task id, or replays with `Stream`.
- **Evidence.** `core/task_manager/redis/redis_idempotency.py` · `RedisIdempotency.claim`; `tests/core/redis/test_redis_idempotency.py`.

### 7.11 Cancel tombstone

- **Chosen.** `SendSignal(cancel)` writes `cancel:{id}` in the same script as the `PUBLISH`; `ModuleRunner` checks it three times around registration.
- **Alternatives.** Pub/sub only; a `signal:{id}` hash.
- **Why.** A cancel can arrive before the task exists, or while it starts; pub/sub alone loses it.
- **Cost.** Three `EXISTS` per start; a tombstone outlives its cancel by up to 600 s.
- **Evidence.** `grpc_servers/gateway_servicer.py` · `GatewayServicer.SendSignal`; `core/task_manager/module_runner.py` · `ModuleRunner.run`; `tests/core/test_module_runner_cancel_tombstone.py`, `tests/integration/redis/test_ttl_real.py`.

### 7.12 One direct `XADD` per output

- **Chosen.** Each output is one pipeline (`XADD` + two `EXPIRE`), written at once and serialized per task.
- **Alternatives.** An adaptive batch writer (`ProtoStreamWriter`); `RedisStreamBatchWriter` (20 items or 50 ms).
- **Why.** No buffer to lose on a crash; the batch writer's flush timer raised P50 latency (no measurement kept).
- **Cost.** One Redis round trip per output.
- **Evidence.** `core/task_manager/module_runner.py` · `ModuleRunner.run` (`_on_output`).

### 7.13 Local graph engine

- **Chosen.** In local mode, `DefaultGraph` runs the graph in-process on pyoxigraph and decides like the graph service: rights, versions and compare-and-set, journal, gates, quotas, refusals. `GrpcGraph` and `DefaultGraph` share `GraphStrategy`, and modules see both through `KnowledgeGraph`.
- **Alternatives.** Require the remote graph service in development and tests; a stub without the service's rules.
- **Why.** A module and its tests run without a backend and get the same refusals the service sends.
- **Cost.** A second implementation to keep in step. Parity is proven only where a shared corpus case or a contract test exists. Not enforced locally: SHACL shapes, billing, the heavy-work slots of a shard, Filesystem sources and destinations, zstd, organization membership. `SCHEMA_LOCKED` and `FUNCTIONAL_PROPERTY` are reserved: neither side sends them. The other known departures are listed in [Knowledge graph: Local engine](https://digitalkin.com/dev/knowledge_graph/#local-engine).
- **Evidence.** `services/graph/embedded/strategy.py` · `DefaultGraph`; `services/services_config.py` · `ServicesConfig` (one `EmbeddedGraphDb` per config); `tests/services/graph/test_shared_corpus.py`, `tests/services/graph/test_embedded_limits.py`, `tests/services/graph/contract/conftest.py` (each case on the local and gRPC strategies, and on a live service when `DK_GRAPH_LIVE_TARGET` is set).

### 7.14 Comparison

| Choice               | Chosen                       | Alternative                      | Deciding factor                    | Cost                             |
| -------------------- | ---------------------------- | -------------------------------- | ---------------------------------- | -------------------------------- |
| Transport            | Redis Streams                | Taskiq + RabbitMQ                | One system; replay by `seq`        | One round trip per output        |
| Task state           | Process memory + Redis keys  | SurrealDB                        | Durability moved to the stream     | No run takeover, no task history |
| RPC                  | gRPC + Protobuf              | —                                | Typed, streaming contract          | Consumer hosts a gRPC server     |
| Gateway              | Embedded in the module       | Standalone gateway + loopback    | No hop, one port                   | Shared event loop                |
| Start path           | Dial-back                    | Server-streaming response        | Re-dial and resume; M2M reuse      | Consumer must be reachable       |
| Redis                | Mandatory                    | In-memory fallback               | One code path                      | Outage stops tasks               |
| Lifecycle and errors | In-band `stream.*`           | gRPC status                      | Stored and replayed with output    | Consumers parse `protocol`       |
| Redis pools          | Default + blocking           | One pool                         | Readers never starve writers       | Half the pool per kind           |
| Signals              | One `PSUBSCRIBE` per process | Per-task subscribe, polled queue | One dispatch per cancel            | Every process sees every signal  |
| At-most-once start   | `idem:{id}` claim            | Local dedup only                 | Holds across replicas and teardown | Same id blocked until expiry     |
| Early cancel         | `cancel:{id}` tombstone      | Pub/sub only                     | Cancel before the task exists      | Three `EXISTS` per start         |
| Output write         | Direct `XADD` per output     | Batch writer                     | Nothing buffered to lose           | Round trip per output            |
| Local graph          | Embedded engine              | Remote service only              | Tests without a backend            | Parity to maintain               |

## 8. Measurements

| Measurement                  | Value                                                                                                                                                                                                                                        | Conditions                                                                                                                                                                                             | Date                   | Reproducible                                                                                                                                                                                                                                                                                                                                                                              |
| ---------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ---------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Cloud load test, 50 workers  | Transport first byte p50 / p95 / p99: 86 / 146 / 294 ms (max 696 ms). Second message: 181 / 274 / 843 ms. First model text: 13.8 / 21.0 / 25.4 s. Full call: 21.5 / 30.2 / 34.7 s. 2,734 calls, 0 failed, 2.28 calls/s, 27 messages per call | 50 workers × 1200 s; harness on a laptop calling a module hosted on Railway, dial-back to the harness over ngrok, insecure channel, 180 s call timeout; agentic module (one tool call per call at p50) | 2026-06-18             | One-off. Harness in the separate `cloud-load-tests` repository, run file `runs/2026-06-18T09-48-00Z__w50__d1200s.txt`; not in this repo                                                                                                                                                                                                                                                   |
| Cloud load test, 500 workers | 47,649 calls: 180 ok, 47,469 failed. 46,656 failed at once on the harness's own per-target M2M breaker (`M2MTargetUnavailable`), 813 timed out (`M2MCallTimeout`)                                                                            | Same harness and target, 500 workers × 120 s                                                                                                                                                           | 2026-06-18             | One-off, run file `runs/2026-06-18T10-20-22Z__w500__d120s.txt` in `cloud-load-tests`, not in this repo. What started the failures is not characterised                                                                                                                                                                                                                                    |
| `bench_module` sweep         | p50 14.8 ms at concurrency 1; about 67 requests/s from concurrency 5 on; 0 errors in 50,003 requests up to concurrency 1000, where p50 reaches 9.2 s                                                                                         | Echo module (template-tool), module and Redis containers on the host network, module limited to 1 vCPU / 1 GB, local services, `STREAM_READ_BLOCK_MS=100`, 3 × 30 s per level                          | 2026-04-21             | One-off: the bench module was removed in 1.1.0. Its server (`server.py`, `docker-compose.yml`) and results stay in commit `267671aa`, under `examples/bench_module/` (report: `results/host_network/sweep_report_wave.md`). The sweep client the compose file names (`scripts/bench_sweep.py`) is not in that commit. Measured on the code of that date; the block default is 50 ms today |
| Other `bench_module` sweeps  | `results/sweep`: p50 5.4 ms at concurrency 1, about 258 requests/s from concurrency 5 on; `results/prod_twin`: p50 418.7 ms at concurrency 1, 2.4 requests/s                                                                                 | Conditions only partly recorded                                                                                                                                                                        | 2026-04-16, 2026-04-21 | One-off, results in commit `267671aa` under `examples/bench_module/`. They disagree with each other; quote none without its conditions                                                                                                                                                                                                                                                    |

What they show: in the 50-worker run the platform's share of a call is the first byte (86 ms p50) against 13.8 s before the model's first text: the model dominates. Behaviour at high concurrency on the hosted setup is not characterised. No cancel latency was measured; production logs it at DEBUG as `[perf] signal_dispatch: e2e_ms=`. Figures reported for earlier designs (the v0.3.x loopback, the batch writer) measured code that no longer exists and are not carried over.

## 9. Known limits and trust model

| Fact                                                                                                                                                                                                                                                                                                 | Deployment requirement                                                                                              | Source                                                                                                                                   |
| ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------- |
| The gateway authenticates no caller. The server's interceptors bind request ids and check `buf.validate` rules; the permission interceptor is client-side. `ModuleServer` accepts extra server interceptors, and the SDK ships none that authenticates                                               | Expose the module port only on a private network, reachable from the backend and the consumer                       | `grpc_servers/_base_server.py` · `BaseServer`; `grpc_servers/interceptors/permission.py` · `PermissionClientInterceptor`                 |
| `Stream` replays, or attaches to, any task whose id the caller knows: there is no owner check                                                                                                                                                                                                        | Use unguessable task ids and treat them as read access to the task's output                                         | `grpc_servers/gateway_servicer.py` · `GatewayServicer.Stream`                                                                            |
| `SendSignal(invalidate)` is unauthenticated and fans out to every process; `CHANNELS` and `ALL` cut the in-flight outbound calls of every process                                                                                                                                                    | Same private network; only the backend sends invalidations                                                          | `grpc_servers/gateway_servicer.py` · `GatewayServicer.SendSignal`                                                                        |
| A cancel checks the mission only when `x-mission-id` is present. Without it, any task can be cancelled, and a tombstone for a future id binds its start for 600 s                                                                                                                                    | Callers always send `x-mission-id`                                                                                  | `grpc_servers/gateway_servicer.py` · `GatewayServicer.SendSignal`, `GatewayServicer.StartStream`                                         |
| `MAXLEN ~1000` trims the head of a long stream, `stream.start` included. A reader behind the trim and a replay from seq 0 see a seq jump; the gateway logs it as a gap only when the jump follows an entry it already read, so a replay of a trimmed head is not logged; nothing else marks the loss | Consumers persist what they read; raise `DIGITALKIN_GATEWAY_STREAM_REDIS_STREAM_MAXLEN` for tasks with more outputs | `core/task_manager/module_runner.py` · `ModuleRunner.run`; `core/task_manager/redis/proto_streams.py` · `ProtoStreamReader.read_structs` |
| A run stays on the process that accepted it: if that process dies, the task is not resumed; another replica can only replay what reached Redis                                                                                                                                                       | Retry with a new task id                                                                                            | `grpc_servers/stream_session.py` · `StreamSession`                                                                                       |
| Redis is a single point of failure for every task                                                                                                                                                                                                                                                    | Run Redis highly available                                                                                          | `grpc_servers/gateway_servicer.py` · `GatewayServicer.start`                                                                             |
| `stop_async(grace=None)` aborts in-flight RPCs at once, and the SDK installs no `SIGTERM` handler                                                                                                                                                                                                    | The host handles `SIGTERM` and passes a `grace`                                                                     | `grpc_servers/module_server.py` · `ModuleServer.stop_async`                                                                              |

Every limit, default and refusal of the components above, with sources, is in [Limits](https://digitalkin.com/dev/limits/index.md).
