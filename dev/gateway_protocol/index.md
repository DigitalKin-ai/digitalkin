# Gateway protocol

Every module server embeds the **gateway**: one gRPC service, `GatewayService`, on the module's port. A consumer (the backend, a web BFF, another module making a tool call) starts a task through it and receives the task's output on a **dial-back**. This page is the wire contract for consumer authors; examples use Python and TypeScript.

## Overview

Four RPCs, one BiDi data channel, in-band lifecycle. A task starts only through the dial-back: the consumer hosts its own `GatewayService.Stream` and the gateway calls it.

```text
  Consumer                    Gateway                       SDK module
   │                             │                              │
   │ ── StartStream ────────────►│  (x-client-address: consumer) │
   │ ◄────────── ack ────────────│                              │
   │ ◄── Stream: stream.init ────│  (gateway dials the consumer) │
   │ ── reply: <query> ─────────►│ ── run (query) ─────────────►│
   │                             │ ◄── output (Redis) ──────────│
   │ ◄── StreamRequest{stream.start}──                           │
   │ ◄── StreamRequest{<output>}──                              │
   │      ...                    │                              │
   │ ◄── StreamRequest{stream.end}──                             │
```

1. **`StartStream`**: unary, with the `x-client-address` header. Claims the task (`idem:{task_id}`), seeds its stream with `stream.start` and schedules the dial-back. The task slot is taken later, once the query arrived. Returns `{ accepted, task_id }`.
1. **`Stream`**: BiDi, used two ways. The gateway calls the **consumer's** `Stream` (the dial-back): the consumer's first reply is the **query**, then the gateway pushes the outputs. A client may also open the **gateway's** `Stream` to replay or attach to a task's output from `from_seq`; it never starts a task.
1. **`SendSignal`**: unary. Cancel a task, or invalidate caches.
1. **`AssociateTask`**: in the service for nested runs, but the SDK gateway answers it `UNIMPLEMENTED` (`AssociateTask is served by the backend`): a module calling another module mints the sub-task id at the backend (source: `grpc_servers/gateway_servicer.py` · `GatewayServicer.AssociateTask`).

Lifecycle and errors travel **inside the data channel** as Struct sentinels (`stream.start`, `stream.error`, `stream.end`, …). `Stream` never answers with a gRPC status (source: `grpc_servers/gateway_servicer.py` · `GatewayServicer.Stream`).

No caller authentication

The SDK installs no authentication on the module port. The gateway `Stream` replays any task whose `task_id` the caller knows, and `SendSignal(invalidate)` is accepted from anyone. Only a cancel checks ownership, through `x-mission-id`, and a cancel without that header is let through. Expose the module port on a private network only (source: `grpc_servers/module_server.py` · `ModuleServer.__init__`; `grpc_servers/gateway_servicer.py` · `GatewayServicer.Stream`, `GatewayServicer.SendSignal`).

______________________________________________________________________

## Service surface

```proto
service GatewayService {
  rpc AssociateTask(AssociateTaskRequest) returns (AssociateTaskResponse);
  rpc StartStream(StartStreamRequest) returns (StartStreamResponse);
  rpc Stream(stream StreamRequest) returns (stream StreamResponse);
  rpc SendSignal(SendSignalRequest) returns (SendSignalResponse);
}
```

Messages live in `agentic_mesh_protocol/gateway/v1/` (package `agentic-mesh-protocol==1.3.0.dev2`): requests and responses of the unary RPCs in `gateway_dto.proto`, the stream frames and signals in `gateway_messages.proto`, `CacheScope` in `gateway_enums.proto`. `AssociateTaskRequest` carries `parent_task_id`; `AssociateTaskResponse` carries `task_id` and `parent_task_id`.

**Request validation.** On a server in async communication mode (the default), `ValidationServerInterceptor` checks every unary request against its `buf.validate` rules before the servicer runs:

- a violation aborts `INVALID_ARGUMENT` with `invalid <Message>: <field path>: <rule message>` (the first 10 violations, `;`-separated);
- a validator that cannot run aborts `INTERNAL` with `could not validate <Message>`;
- a request above `SERVER_GRPC_VALIDATION_OFFLOAD_BYTES` (96 KiB) is validated in a worker thread.

A sync-mode server logs `sync server: buf.validate request checks disabled` and checks nothing. `Stream` frames are never refused this way: a bad frame is answered in-band (source: `grpc_servers/interceptors/validation.py` · `ValidationServerInterceptor.intercept_service`; `grpc_servers/module_server.py` · `ModuleServer.__init__`).

### `StartStream`

| Field        | Type     | `buf.validate` rule                                    | Notes                                                               |
| ------------ | -------- | ------------------------------------------------------ | ------------------------------------------------------------------- |
| `task_id`    | `string` | Required, at most 256 characters of `[A-Za-z0-9_:.-]`. | Chosen by the client; use a fresh one per attempt (a UUIDv4 works). |
| `setup_id`   | `string` | Required, prefix `setups:`, 8 to 256 characters.       | The gateway also requires `[A-Za-z0-9_:.-]`, else `accepted=false`. |
| `mission_id` | `string` | Required, prefix `missions:`, 10 to 256 characters.    | Same character check.                                               |

The `x-client-address: host:port` metadata header is required: it is the consumer `Stream` endpoint the gateway dials (see [Dial-back](#dial-back-how-a-task-starts)). The host is 1 to 253 characters of `[a-zA-Z0-9_.-]` (an IPv6 literal is refused), the port 1 to 65535, and the wildcards `0.0.0.0`, `::` and `[::]` are refused (source: `grpc_servers/utils/validators.py` · `GatewayValidator.validate_address`).

Returns `{ accepted: bool, task_id: string }`. `accepted=true` means the task is claimed, its stream seeded and the dial-back scheduled. `accepted=false` carries no reason; the checks run in this order (source: `grpc_servers/gateway_servicer.py` · `GatewayServicer.StartStream`):

1. An ID fails the gateway's character check (logged `Invalid ID in StartStream`).
1. `x-client-address` is missing or invalid (logged `StartStream rejected: <reason>`).
1. A session for this `task_id` is live in this process (no log).
1. Redis fails on the claim (no log).
1. The `idem:{task_id}` claim is already held, by this or another replica.
1. The process holds `DIGITALKIN_GATEWAY_MAX_STREAMS` (20000) sessions; the claim is released (logged `Session rejected (capacity)`).
1. Redis fails while seeding the stream; claim and session are released.

A request cut while the stream is seeded releases both and re-raises. Before all of these, the validation interceptor answers `INVALID_ARGUMENT` for what the `buf.validate` rules catch.

A full task manager is **not** a refusal. The task slot is taken after `accepted=true`: when the module process cannot admit the task (500 running and 5000 queued by default, 5 s to be admitted, 600 s in the queue), the stream ends on `stream.error` `MODULE_RUNTIME_ERROR` `module execution failed: RuntimeError: …` (source: `core/task_manager/base_task_manager.py` · `BaseTaskManager.create_task`; `core/task_manager/module_runner.py` · `ModuleRunner.run`).

If the dial-back fails before the module starts (unreachable consumer, no reply, a refusal), the gateway writes `stream.error` + `stream.end` to the task's stream and releases the claim, so the same `task_id` can be started again; the new claim deletes the old stream (source: `grpc_servers/gateway_servicer.py` · `GatewayServicer._dial_consumer`).

### `Stream` on the gateway — replay and attach

A client opens the gateway's `Stream` to read a task's output from Redis, from `from_seq` on: a task still running (attach), or finished within the post-EOS retention (replay). It does not start a task.

`StreamRequest` (client → gateway):

```text
{ uint64 from_seq, string task_id, google.protobuf.Struct data }
```

- **First message** (mandatory): `task_id` and the cursor `from_seq` (`0` replays the whole stream). Its `data` is not used. With a live session in this process the gateway logs its size and top-level keys (never its content), otherwise it drops it silently.
- **Later messages**: not used; logged the same way while a session is live, then dropped. `task_id` and `from_seq` are read from the first message only.
- A first message whose `data` is `stream.init` or `stream.resume` is another gateway dialing back an outbound call of this process (a module-to-module call, see [Calls between modules](#calls-between-modules)).

Refusals, each followed by `stream.end`, both with seq 0 (source: `grpc_servers/gateway_servicer.py` · `GatewayServicer.Stream`):

| Condition                                                                             | `stream.error` code and message                 |
| ------------------------------------------------------------------------------------- | ----------------------------------------------- |
| `task_id` fails the character check                                                   | `INVALID_ARGUMENT` `invalid task_id`            |
| `stream.init` / `stream.resume` for an outbound call this process does not hold       | `DIAL_BACK_INTERNAL` `unknown outbound task_id` |
| Redis error while measuring the stream                                                | `REDIS_UNAVAILABLE` `redis unavailable`         |
| `from_seq` past the stream's end (see [Resume semantics](#resume-semantics-from_seq)) | `INVALID_ARGUMENT` `seq out of range`           |
| No live session and no retained stream                                                | `NOT_FOUND` `task not found`                    |

An empty request stream gets no answer.

`StreamResponse` (gateway → client):

```text
{ uint64 seq, string task_id, google.protobuf.Struct data }
```

- `seq`: the frame's delivery label (see [Sequence numbers](#sequence-numbers)). Stateful clients keep the highest one and pass it back as `from_seq` on reconnect; stateless clients ignore it.
- `data`: a Struct whose `root.protocol` names the payload, or a module failure frame, which has no `root` (see [the sentinel namespace](#the-stream-sentinel-namespace)).

### `SendSignal`

`SendSignalRequest` holds exactly one signal (`oneof signal`, required):

| Signal                            | Fields                                                                         | Effect                                 |
| --------------------------------- | ------------------------------------------------------------------------------ | -------------------------------------- |
| `cancel` — `CancelSignal`         | `task_id` (required, at most 256 characters of `[A-Za-z0-9_:.-]`)              | Cancels one task.                      |
| `invalidate` — `InvalidateSignal` | `scope: CacheScope` (required, a defined value, not `CACHE_SCOPE_UNSPECIFIED`) | Clears caches in every module process. |

Returns `{ success: bool, task_id: string }`; `task_id` is empty for an invalidation. The response carries no reason: the gateway log names it. `success=false` when (source: `grpc_servers/gateway_servicer.py` · `GatewayServicer.SendSignal`):

- the request holds no signal or an invalid `task_id` (on an async server, `buf.validate` answers `INVALID_ARGUMENT` first);
- the cancel's `x-mission-id` differs from the mission that claimed the task: nothing is published and no tombstone is written;
- no `idem:{task_id}` claim exists (the task is unknown, or ended more than `DIGITALKIN_GATEWAY_STREAM_REDIS_STREAM_TTL`, 360 s, ago): the tombstone is still written and the cancel published, so a task started later under that id is cancelled (see [Cancelling](#cancelling));
- Redis fails, or any other exception, the cache handler of an invalidation included.

**Cancel.** One Lua script checks the owner, writes the `cancel:{task_id}` tombstone (TTL `DIGITALKIN_GATEWAY_STREAM_REDIS_STREAM_INITIAL_TTL`, 600 s) and publishes on `signal_ch:{task_id}`, whichever replica runs the task. The module receives it through its process's `SharedRedisListener`.

**Invalidate.** The gateway applies the scope in its own process, then publishes it on `signal_ch:_global_`; every other module process applies it on receipt. A failed fan-out publish is logged and leaves the invalidation local, with `success=true` (source: `grpc_servers/gateway_servicer.py` · `GatewayServicer.SendSignal`; `core/task_manager/redis/redis_signal.py` · `SharedRedisListener`).

```text
enum CacheScope {
  CACHE_SCOPE_UNSPECIFIED = 0;
  ALL      = 1;  // every scope below
  CHANNELS = 2;  // cached gRPC channels, stubs, circuit breakers
  MODELS   = 3;  // SetupModel filtered-model cache
  SETUP    = 4;  // cached setup of one setup_id
  TOOLS    = 5;  // resolved tools of one setup_id
  SHARED   = 6;  // BaseModule._shared (litellm, toolkits, ...)
}
```

| Scope      | Clears                                                                                                         | Effect on running tasks                                                           | Source                                                                                      |
| ---------- | -------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------- |
| `ALL`      | Setup and tool caches of every setup, then `SHARED`, `MODELS`, `CHANNELS`.                                     | As `CHANNELS`.                                                                    | `grpc_servers/module_server.py` · `ModuleServer._handle_cache_invalidation`                 |
| `CHANNELS` | Closes every cached gRPC channel of the process (dial-back channels included), its stubs and circuit breakers. | In-flight service calls fail; a live dial-back is cut and re-dialed like any cut. | `grpc_servers/utils/grpc_client_wrapper.py` · `GrpcClientWrapper.close_all_cached_channels` |
| `MODELS`   | The filtered-model cache of `SetupModel`.                                                                      | Models already built stay in use.                                                 | `models/module/setup_types.py` · `SetupModel.clear_clean_model_cache`                       |
| `SETUP`    | The cached setup of the caller's `x-setup-id`; skipped with a warning without it.                              | The next task re-fetches the setup.                                               | `grpc_servers/module_server.py` · `ModuleServer._invalidate_setup`                          |
| `TOOLS`    | The resolved tools of the caller's `x-setup-id`; skipped with a warning without it.                            | The next task resolves its tools again.                                           | `grpc_servers/module_server.py` · `ModuleServer._invalidate_tools`                          |
| `SHARED`   | Swaps `BaseModule._shared` for a fresh dict.                                                                   | Running tasks keep their reference to the old dict.                               | `modules/_base_module.py` · `BaseModule.clear_shared`                                       |

______________________________________________________________________

## The `stream.*` sentinel namespace

Every lifecycle entry is a Struct shaped:

```text
data = { "root": { "protocol": "stream.<verb>", ... } }
```

Domain output uses protocols without the `stream.` prefix (`text_chunk`, `agui_<event>` such as `agui_tool_call_start`, …), so it cannot collide with a sentinel. AG-UI frames and the run state are catalogued in [AG-UI events](https://digitalkin.com/dev/agui_events/index.md).

| `protocol`         | Model                   | Fields                                      | Meaning                                                                                                                                                                                                                                                                                                             |
| ------------------ | ----------------------- | ------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `stream.start`     | `StreamStartOutput`     | `task_id, mission_id, setup_id, started_at` | First entry of every stream, seeded by the gateway at `StartStream`. A long run can lose it to the stream cap (see [Resume semantics](#resume-semantics-from_seq)).                                                                                                                                                 |
| `stream.end`       | `EndOfStreamOutput`     | —                                           | Last frame of every read the gateway serves. In Redis it is an `eos` entry. Missing only when the transport drops (the module process dies).                                                                                                                                                                        |
| `stream.error`     | `StreamErrorOutput`     | `code, message, fatal`                      | Failure event. Every SDK emitter sets `fatal=true` and follows it with `stream.end`. A frame without `fatal` is read as non-fatal (a diagnostic): only `fatal=true` ends a call.                                                                                                                                    |
| `stream.cancelled` | `StreamCancelledOutput` | `reason`                                    | The task was cancelled; `reason` is a `CancellationReason` value. Written by the module's `stop()`, or by the `ModuleRunner` for a cancel that landed before preload, then `stream.end`.                                                                                                                            |
| `stream.heartbeat` | `StreamHeartbeatOutput` | —                                           | The task is alive but wrote nothing for `DIGITALKIN_MODULE_HEARTBEAT_INTERVAL_S` (30 s). Sent from the start of the run, setup, preload and slot wait included. Ignore it. Once an AG-UI run is open, the task beats as a `STATE_DELTA` on `/run/heartbeatAt` instead. Never forwarded to callers of `call_module`. |
| `stream.init`      | `StreamInitHandshake`   | —                                           | First `StreamRequest` of a dial-back: the consumer answers with its query.                                                                                                                                                                                                                                          |
| `stream.resume`    | `StreamResumeHandshake` | —                                           | First `StreamRequest` of a re-dial: the consumer answers with its cursor in `seq` and no `data`.                                                                                                                                                                                                                    |

Models live in `models/module/utility.py`; `StreamFrame.classify(dict | Struct)` is the one parser every SDK reader uses. Gateway-built sentinels carry only the listed fields; the module-emitted ones (`stream.cancelled`, `stream.heartbeat`) also carry `created_at` and a sibling `annotations`.

A module failure frame has no `root`: `{code, message, short_description, retryable}` (`ModuleCodeModel`, `models/module/module.py`). `BaseModule` sends it with `code` `MODULE_FAILED` (the module raised, `short_description` `Module execution failed`), `MODULE_INIT_FAILED` (initialization raised) or `PERMISSION_DENIED` (a service refused the module); a module may send its own code. The frame reaches a calling agent as a failed tool call (source: `modules/_base_module.py` · `BaseModule._run_lifecycle`, `BaseModule.start`).

**Invariant:** every read ends with exactly one `stream.end`. A fatal error is two writes, `stream.error(fatal=true)` then `stream.end`: the diagnostic and the terminator have separate jobs. The `ModuleRunner` writes no `stream.error` once the task exists, and the gateway writes none on a stream that already ended (source: `core/task_manager/module_runner.py` · `ModuleRunner.run`; `grpc_servers/gateway_servicer.py` · `GatewayServicer._emit_fatal_to_redis`).

`stream.error` `code` values come from `StreamErrorCode` (`models/grpc_servers/stream_error_codes.py`; a value is never renamed or given another meaning, and `BACKPRESSURE_TIMEOUT`, which nothing emitted, is gone in 1.1.0): `DIAL_BACK_UNREACHABLE`, `DIAL_BACK_RPC_ERROR`, `DIAL_BACK_INTERNAL`, `DIAL_BACK_NO_QUERY`, `DIAL_BACK_IDLE_TIMEOUT`, `STREAM_IDLE_TIMEOUT`, `REDIS_UNAVAILABLE`, `MODULE_RUNTIME_ERROR`, `INPUT_VALIDATION_ERROR`, `SETUP_VALIDATION_ERROR`, `SETUP_ACCESS_DENIED`, `SETUP_ACCESS_CHECK_FAILED`, `INVALID_ARGUMENT`, `NOT_FOUND`. A code the reader does not know is kept as a string, never dropped.

### `stream.error` codes

The `message` names the failure, never a peer's own text (which can name internal hosts or certificate paths); the `ModuleRunner`'s messages also pass `ToolError.redact`. Details stay in the logs.

| Code                        | Emitted by                                        | When                                                                                                                                                                                                                                                                                                                                                                                                                        | `message`                                                                                                                                                             | Source                                                                                                                                                                                                                                                            |
| --------------------------- | ------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `DIAL_BACK_UNREACHABLE`     | gateway, fresh dial                               | The consumer channel cannot be built: the address fails `GatewayValidator.validate_address` (`InvalidConsumerAddressError`; `StartStream` already refuses such an address), or a certificate file of a secure client config cannot be read (`OSError`). Building the channel opens no connection, so a consumer that refuses the connection or cannot be reached is `DIAL_BACK_RPC_ERROR` `[UNAVAILABLE]`, never this code. | `dial-back channel build failed: <error type>`                                                                                                                        | `grpc_servers/gateway_servicer.py` · `GatewayServicer._run_dial_attempt`; `services/communication/grpc_communication.py` · `GrpcCommunication.dial_consumer_stream`; `grpc_servers/utils/grpc_client_wrapper.py` · `GrpcClientWrapper._build_channel_credentials` |
| `DIAL_BACK_RPC_ERROR`       | gateway, fresh dial                               | The BiDi fails before the consumer's first reply: a gRPC error (`[UNAVAILABLE]` for a consumer that refuses the connection or cannot be reached; `[DEADLINE_EXCEEDED]` adds the `dial_back_max_lifetime_s` detail), or the channel closed before the call started.                                                                                                                                                          | `dial-back BiDi failed: [<status>]`, `dial-back channel closed before BiDi could start`                                                                               | `grpc_servers/gateway_servicer.py` · `GatewayServicer._run_dial_attempt`                                                                                                                                                                                          |
| `DIAL_BACK_INTERNAL`        | gateway                                           | The gateway has no client config or no `ModuleRunner`; a `RuntimeError`, `AssertionError` or `ValueError` in the attempt; a gateway `Stream` handshake for an unknown outbound call.                                                                                                                                                                                                                                        | `gateway has no client_config to dial back with`, `gateway has no ModuleRunner configured`, `dial-back internal error (see gateway logs)`, `unknown outbound task_id` | `grpc_servers/gateway_servicer.py` · `GatewayServicer._run_dial_attempt`, `GatewayServicer.Stream`                                                                                                                                                                |
| `DIAL_BACK_NO_QUERY`        | gateway, fresh dial                               | No first reply within the handshake timeout; a `stream.*` first reply (a refusal); the BiDi closed without a reply.                                                                                                                                                                                                                                                                                                         | `consumer sent no reply within 30s`, `consumer refused the dial (<protocol>)`, `consumer never replied (dial-back BiDi closed without reply)`                         | `grpc_servers/gateway_servicer.py` · `GatewayServicer._run_dial_attempt`                                                                                                                                                                                          |
| `DIAL_BACK_IDLE_TIMEOUT`    | gateway, fresh or resumed dial                    | No module output for `DIGITALKIN_GATEWAY_DIAL_BACK_IDLE_TIMEOUT_S` (300 s). Written to Redis and pushed; the task is cancelled; no re-dial.                                                                                                                                                                                                                                                                                 | `dial-back idle timeout: no module output in 300s`                                                                                                                    | `grpc_servers/gateway_servicer.py` · `GatewayServicer._run_dial_attempt`                                                                                                                                                                                          |
| `STREAM_IDLE_TIMEOUT`       | gateway `Stream`                                  | No new entry for `DIGITALKIN_GATEWAY_STREAM_READ_IDLE_TIMEOUT_S` (300 s).                                                                                                                                                                                                                                                                                                                                                   | `no stream output or EOS within 300s`                                                                                                                                 | `grpc_servers/gateway_servicer.py` · `GatewayServicer._consume_guarded`                                                                                                                                                                                           |
| `REDIS_UNAVAILABLE`         | gateway `Stream`, dial-back drain, `ModuleRunner` | A Redis error. The dial-back drain pushes it to the consumer without writing it to Redis.                                                                                                                                                                                                                                                                                                                                   | `redis unavailable`, `redis unavailable during stream read: <error type>`, `redis unavailable: <error type>`                                                          | `grpc_servers/gateway_servicer.py` · `GatewayServicer.Stream`, `GatewayServicer._consume_guarded`, `GatewayServicer._run_dial_attempt`; `core/task_manager/module_runner.py` · `ModuleRunner.run`                                                                 |
| `MODULE_RUNTIME_ERROR`      | `ModuleRunner`                                    | An exception before the task exists: preload or `initialize()`, a refused task slot, a `ValidationError` raised by module code; the runner cancelled before the task started.                                                                                                                                                                                                                                               | `module execution failed: <type>: <text>`, `module runner cancelled before the task started`                                                                          | `core/task_manager/module_runner.py` · `ModuleRunner.run`                                                                                                                                                                                                         |
| `INPUT_VALIDATION_ERROR`    | `ModuleRunner`                                    | The query fails the module's input model. An AG-UI module sends `RUN_ERROR` `INPUT_INVALID` first.                                                                                                                                                                                                                                                                                                                          | `input validation failed for <Model>: top_keys=[...] missing_fields=[...]`                                                                                            | `core/task_manager/module_runner.py` · `ModuleRunner.run`                                                                                                                                                                                                         |
| `SETUP_VALIDATION_ERROR`    | `ModuleRunner`                                    | The setup content fails the module's setup model.                                                                                                                                                                                                                                                                                                                                                                           | `setup validation failed for <setup_id>: missing_fields=[...]`, or `: see logs`                                                                                       | `core/task_manager/module_runner.py` · `ModuleRunner.run`                                                                                                                                                                                                         |
| `SETUP_ACCESS_DENIED`       | `ModuleRunner`                                    | A `PermissionDeniedError` before the task exists: the setup access check (`access denied to setup <setup_id>`), or any service answering `PERMISSION_DENIED` during preload.                                                                                                                                                                                                                                                | the error text                                                                                                                                                        | `core/task_manager/module_runner.py` · `ModuleRunner.run`                                                                                                                                                                                                         |
| `SETUP_ACCESS_CHECK_FAILED` | `ModuleRunner`                                    | The user-profile service failed or refused `CheckResourceAccess` (`UNAUTHENTICATED` for a task it does not know). The access is unknown: not a denial.                                                                                                                                                                                                                                                                      | `access check of setup <setup_id> failed`                                                                                                                             | `core/task_manager/module_runner.py` · `ModuleRunner.run`                                                                                                                                                                                                         |
| `NOT_FOUND`                 | `ModuleRunner`; gateway `Stream`                  | The setup service answers the setup missing or archived, or the access check does not know it (a retry fails the same way); a `Stream` for a task with no session and no retained stream.                                                                                                                                                                                                                                   | `setup not found: <setup_id>`, `task not found`                                                                                                                       | `grpc_servers/module_servicer.py` · `ModuleServicer.resolve_setup`; `grpc_servers/gateway_servicer.py` · `GatewayServicer.Stream`                                                                                                                                 |
| `INVALID_ARGUMENT`          | gateway `Stream`                                  | Invalid `task_id`; a cursor past the stream's end.                                                                                                                                                                                                                                                                                                                                                                          | `invalid task_id`, `seq out of range`                                                                                                                                 | `grpc_servers/gateway_servicer.py` · `GatewayServicer.Stream`                                                                                                                                                                                                     |

`SETUP_ACCESS_CHECK_FAILED` keeps the gRPC status and details in the module's log (`[VALIDATE RUNNER-ACCESS-CHECK-FAILED]`): they can name internal addresses.

### Sequence numbers

Two writers share a task's stream; the gateway labels what it delivers (source: `core/task_manager/module_runner.py` · `ModuleRunner.run`; `grpc_servers/gateway_servicer.py` · `GatewayServicer._consume_from_redis`, `GatewayServicer._emit_fatal_to_redis`):

- **Stored seq.** The gateway stores `stream.start` with seq 0 at `StartStream`. The `ModuleRunner` stores outputs with seq 1..n under one write lock: a write Redis refused gives its seq back, a write of unknown outcome (timeout, dropped connection) keeps it, so a gap can appear. A gateway `stream.error` takes the last stored seq + 1 in the same Lua script as its `eos`. The `eos` entry has no seq.
- **Delivery label.** Each frame is delivered as stored seq + 1 (`stream.start` is 1); an entry stored without seq takes the next label; `stream.end` is the last label + 1. The dial-back push carries the same label in `StreamRequest.from_seq`.
- **Cursor.** `from_seq` is the highest label seen; frames labelled above it are delivered. A cursor above the last stored seq + the seq-less entries after it + 2 is refused (`seq out of range`).
- **Control frames carry 0**: the gateway `Stream` refusals, idle and Redis-error frames and their `stream.end`, the trailing error + end of a failed dial-back drain, and the handshake `StreamRequest`.

### Frame order on failure

| Situation                                                          | Frames, in order                                                                                                                                                                            |
| ------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Module raises while running                                        | failure frame (`MODULE_FAILED`, no `root`); with an open AG-UI run, `STATE_DELTA` `run.status=failed` + `run.error` and `RUN_ERROR` `MODULE_FAILED`; history and cost flushes; `stream.end` |
| Runner fails before the task exists (setup, access, preload, slot) | `stream.error` (`fatal=true`, code from the table above), `stream.end`, written in one script                                                                                               |
| Run input invalid, AG-UI module                                    | `RUN_ERROR` `INPUT_INVALID` (no `RUN_STARTED` before it), `stream.error` `INPUT_VALIDATION_ERROR`, `stream.end`                                                                             |
| User cancel (`SendSignal` cancel)                                  | open text, reasoning, tool calls and subagents closed; `STATE_DELTA`; `RUN_FINISHED` `outcome.type=cancelled`; `stream.cancelled`; `stream.end`                                             |
| Platform cancel (shutdown, timeout, dial-back give-up)             | `STATE_DELTA`; `RUN_ERROR` `RUN_INTERRUPTED`; `stream.cancelled`; `stream.end`                                                                                                              |
| Cancel that landed before preload                                  | `stream.cancelled` (`signal_service_cancel`), `stream.end`; no AG-UI frame                                                                                                                  |
| Dial-back idle                                                     | `stream.error` `DIAL_BACK_IDLE_TIMEOUT`, `stream.end`; the task's own `stream.cancelled` + `stream.end` are dropped                                                                         |
| Module process dies                                                | the dial-back BiDi drops with a transport error and no `stream.end`; a gateway `Stream` reader on another replica gets `STREAM_IDLE_TIMEOUT` after 300 s                                    |

The AG-UI frames apply to a module whose output is `AgUiOutput`; [AG-UI events](https://digitalkin.com/dev/agui_events/#what-the-front-sees-per-situation) lists them per situation.

______________________________________________________________________

## RUN_ERROR codes

An AG-UI `RUN_ERROR` (and `SUBAGENT_ERROR`) carries `code` from `RunErrorCode` (`models/events/run_error_code.py`). Consumers switch on `code` only; `message` is technical text. `RUN_ERROR.metadata.retryable` is a hint: `true` when a new attempt started later can succeed, `false` when the same request fails again, omitted when the SDK cannot tell. It is set after the SDK's own retries (proxy, litellm client, stream resend) are spent, so it never means "retry now". Values are append-only.

A run the user stops (`SendSignal(cancel)`, or the internal `stop` signal) did not fail: it ends on `RUN_FINISHED` with `outcome: {type: "cancelled"}`, after the SDK closes what the run left open (text and reasoning messages, tool calls with an `{"error": "run cancelled"}` result, subagents with `SUBAGENT_ERROR` `RUN_CANCELLED`). A cancel the user did not ask for (server shutdown, timeout, a failed service, a dial-back give-up, an unknown cause) ends on `RUN_ERROR` `RUN_INTERRUPTED`. Both are followed by `stream.cancelled` carrying the cause, then `stream.end` (source: `modules/_base_module.py` · `BaseModule.stop`).

`RUN_FINISHED.usage` and `RUN_ERROR.usage` carry the run's token counts, one AG-UI `TokenUsage` per provider and model, from the LLM calls its task made while the run was open (a call made after it closed, such as a session summary, belongs to no run); absent when none reported usage.

| `code`                          | Emitted when                                                                                                                                                                                                       | `retryable` | Source                                                                  |
| ------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ----------- | ----------------------------------------------------------------------- |
| `MODEL_CONTENT_FILTERED`        | The provider stopped on `finish_reason: content_filter` (Claude refusal, Gemini safety/recitation, Bedrock guardrail, Azure moderation), or rejected the request on content policy                                 | `false`     | `SafeLiteLLM`                                                           |
| `MODEL_CONTEXT_LENGTH_EXCEEDED` | The provider refused the prompt as longer than the model's context window (`ContextWindowExceededError`, or a 400 worded as an overflow)                                                                           | `false`     | `SafeLiteLLM`, agno `model_provider_error` worded as an overflow        |
| `MODEL_BUDGET_EXCEEDED`         | 402, or a proxy budget is spent                                                                                                                                                                                    | `false`     | `SafeLiteLLM`                                                           |
| `MODEL_REQUEST_INVALID`         | 400 / 422                                                                                                                                                                                                          | `false`     | `SafeLiteLLM`, agno `model_provider_error` worded as an invalid request |
| `MODEL_AUTHENTICATION_FAILED`   | 401                                                                                                                                                                                                                | `false`     | `SafeLiteLLM`, agno `model_authentication_error`                        |
| `MODEL_PERMISSION_DENIED`       | 403                                                                                                                                                                                                                | `false`     | `SafeLiteLLM`, agno `model_provider_error` worded as a permission error |
| `MODEL_NOT_FOUND`               | 404, unknown model                                                                                                                                                                                                 | `false`     | `SafeLiteLLM`, agno `model_provider_error` worded as not found          |
| `MODEL_RATE_LIMITED`            | 429                                                                                                                                                                                                                | `true`      | `SafeLiteLLM`, agno `model_provider_error` worded as a rate limit       |
| `MODEL_OVERLOADED`              | The provider reports an overload (529). litellm turns a 529 into a 500, so the error text containing "overloaded" decides                                                                                          | `true`      | `SafeLiteLLM`, agno `model_provider_error` worded as an overload        |
| `MODEL_TIMEOUT`                 | Request timeout                                                                                                                                                                                                    | `true`      | `SafeLiteLLM`, agno `model_provider_error` worded as a timeout          |
| `MODEL_STREAM_INTERRUPTED`      | The stream dropped after it started                                                                                                                                                                                | `true`      | `SafeLiteLLM`                                                           |
| `MODEL_UNAVAILABLE`             | 5xx, connection failure                                                                                                                                                                                            | `true`      | `SafeLiteLLM`, agno `model_provider_error` worded as an outage          |
| `INPUT_INVALID`                 | The run input failed validation (AG-UI modules only, `message` `invalid run input`)                                                                                                                                | `false`     | `ModuleRunner`                                                          |
| `INPUT_REJECTED`                | An agno input guardrail refused the input                                                                                                                                                                          | `false`     | agno `input_check_error`                                                |
| `OUTPUT_REJECTED`               | An agno output guardrail refused the output                                                                                                                                                                        | `false`     | agno `output_check_error`                                               |
| `TOOL_RESULTS_PARTIAL`          | A HITL resume lacked some pending tool results                                                                                                                                                                     | `true`      | `AgnoHitlRunner`                                                        |
| `AUTO_CONTINUE_LIMIT`           | The HITL in-process auto-continue cap was reached                                                                                                                                                                  | `true`      | `AgnoHitlRunner`                                                        |
| `RUN_CANCELLED`                 | A subagent cut short by a user stop (`SUBAGENT_ERROR`); never on `RUN_ERROR`: agno's `run_cancelled_error` ends the run as `RUN_FINISHED` cancelled                                                                | `false`     | `AgUiRunState.cancel`, agno `run_cancelled_error`                       |
| `PERMISSION_DENIED`             | A platform service refused the module                                                                                                                                                                              | `false`     | `BaseModule`                                                            |
| `MODULE_FAILED`                 | The module raised while running (`message` `module execution failed`)                                                                                                                                              | —           | `BaseModule`                                                            |
| `MODULE_INIT_FAILED`            | The module raised while initializing (sent as `ModuleCodeModel.code`; on the dial-back path the run ends on `stream.error` `MODULE_RUNTIME_ERROR` instead, or `SETUP_ACCESS_DENIED` for a `PermissionDeniedError`) | —           | `BaseModule`                                                            |
| `UNKNOWN`                       | Any other failure (logged as `[VALIDATE RUN-ERROR-CODE-UNMAPPED]` with its type and text), and an agno `model_provider_error` whose wording names no cause                                                         | —           | `AgnoStreamAdapter`                                                     |
| `RUN_INTERRUPTED`               | The task was cancelled by the platform, not the user: shutdown, timeout, a failed service, a dial-back give-up, an unknown cause (`message` = `run interrupted (<cause>)`)                                         | `true`      | `BaseModule`                                                            |

______________________________________________________________________

## Resume semantics — `from_seq`

`from_seq` is the cursor of a `Stream` a client opens on the gateway (replay or attach). On the dial-back the gateway resumes on its own, from the `seq` the consumer answers to `stream.resume` (see [Buffer and recovery](#buffer-and-recovery)). Two profiles, no extra field:

**Stateless** (web UIs, simple callers)

- Always send `from_seq = 0`: the stream is replayed from its first retained entry.
- Ignore `seq` on `StreamResponse`.
- After a disconnect, reconnect with `from_seq = 0` and expect duplicates.

**Stateful** (durable consumers)

- Track `highest_seq`, the highest label received.
- On reconnect send `from_seq = highest_seq`: only frames labelled above it are delivered.
- Optional gap detection: `next.seq != prev.seq + 1` means entries are missing.

A seq gap has three causes: the stream cap trimmed the head, an output write of unknown outcome kept its seq, or an entry with an unreadable payload was dropped (logged by the reader) (source: `core/task_manager/redis/proto_streams.py` · `ProtoStreamReader.read_structs`).

The window is bounded by retention: the stream's TTL, and its length. Each output write trims the stream to about `DIGITALKIN_GATEWAY_STREAM_REDIS_STREAM_MAXLEN` (1000) entries (`XADD MAXLEN ~`), so a long run loses its head: a replay from 0 then starts later, with a seq jump, and may lack `stream.start`. A cursor that predates the oldest retained entry is served from that entry (source: `core/task_manager/module_runner.py` · `ModuleRunner.run`).

A `from_seq` past the stream's real end (measured on its 3 newest entries when `from_seq > 0`) is refused with `stream.error` `INVALID_ARGUMENT` `seq out of range`; every cursor up to it, however long the stream, is served once. The same bound applies to the cursor of a `stream.resume` (a refused one is logged and the stream left intact). A stream whose 3 newest entries carry no seq cannot be measured: any cursor is served (source: `grpc_servers/gateway_servicer.py` · `GatewayServicer._label_ceiling`).

______________________________________________________________________

## Dial-back: how a task starts

The dial-back is the only way to start a task. The consumer runs its own `GatewayService` server (same proto) and tells the gateway where to dial. The gateway's own `Stream` only replays or attaches to output a dial-back started.

### How to start

Add the gRPC metadata header `x-client-address: host:port` to the `StartStream` call. The gateway schedules the dial task, acks the unary, then opens a BiDi to the address you advertised.

```python
metadata = (("x-client-address", "10.0.0.5:50080"),)
ack = await stub.StartStream(req, metadata=metadata)
```

### Init handshake

One extra round on the BiDi at startup; everything after is a `Stream` flow inverted in direction.

```text
Gateway (gRPC client)                              Consumer (gRPC server)
        │                                                  │
        │ ── StreamRequest(data={protocol:"stream.init"}) ─►│
        │                                                   │
        │ ◄── StreamResponse(data=<query>) ─────────────────│  ← consumer sends the query
        │                                                   │
        │ ── StreamRequest(from_seq=N, data=<output_N>) ───►│  ← gateway pushes outputs
        │ ── StreamRequest(from_seq=N+1, data=<output_N+1>)►│
        │      ...                                          │
        │ ── StreamRequest(data={protocol:"stream.end"}) ──►│  ← terminator
```

The query becomes the module's first input; the module starts only once it has arrived. The gateway then resolves the setup, preloads the module and waits for a task slot before the module runs.

The gateway waits `DIGITALKIN_GATEWAY_DIAL_BACK_HANDSHAKE_TIMEOUT_S` (30 s) for the first reply (source: `grpc_servers/gateway_servicer.py` · `GatewayServicer._run_dial_attempt`):

- No reply: `stream.error` `DIAL_BACK_NO_QUERY` (`consumer sent no reply within 30s`) + `stream.end`, the BiDi is closed and the claim released.
- A `stream.*` first reply (an SDK consumer answers `stream.error` + `stream.end` for a task it does not know) is a refusal, never the query: the module does not start, the stream gets `DIAL_BACK_NO_QUERY` (`consumer refused the dial (<protocol>)`) + `stream.end`, the claim is released.
- A reply with no `data` is neither: the gateway waits again, for a whole handshake timeout.

Heartbeat from the start of the run

The runner beats from the start of `ModuleRunner.run`, before setup resolution. Setup resolution, preload (`initialize()`) and the slot wait (up to `DIGITALKIN_TASK_MANAGER_QUEUE_SLOT_TIMEOUT`, 600 s) send `stream.heartbeat` after every `DIGITALKIN_MODULE_HEARTBEAT_INTERVAL_S` (30 s) of silence while no AG-UI run is open, so a slow start no longer ends the dial-back on `DIAL_BACK_IDLE_TIMEOUT` (source: `core/task_manager/module_runner.py` · `ModuleRunner.run`).

### Field semantics in the dial-back direction

The gateway is the gRPC client here: it sends `StreamRequest` and reads `StreamResponse`, the same messages as on the gateway's `Stream`. On the **gateway → consumer** push:

- `StreamRequest.task_id`: repeated on every message; a consumer can multiplex many pushes by task.
- `StreamRequest.from_seq`: the frame's delivery label (see [Sequence numbers](#sequence-numbers)); 0 on the handshake and on the trailing error + end of a failed drain.
- `StreamRequest.data`: the output, identical to what the gateway `Stream`'s `StreamResponse.data` carries.

On the **consumer → gateway** upstream:

- The first `StreamResponse.data` is the query, handed to the module by value. On a re-dial the first reply carries the cursor in `seq` and no `data`.
- Later upstream messages are not used: logged (size and keys, never content) and dropped.

### Buffer and recovery

Outputs are persisted to the Redis stream `task:<task_id>:stream` with a sliding TTL of `DIGITALKIN_GATEWAY_STREAM_REDIS_STREAM_INITIAL_TTL` (600 s, re-armed on every output), cut to `DIGITALKIN_GATEWAY_STREAM_REDIS_STREAM_TTL` (360 s) at `stream.end`; the `idem` claim gets the same 360 s at that point. If the dial-back BiDi drops mid-stream (source: `grpc_servers/gateway_servicer.py` · `GatewayServicer._dial_consumer`):

- The module keeps writing to Redis: a flaky consumer puts no back-pressure on it.
- The gateway re-dials the same address with `stream.resume`, after a delay drawn uniformly between `DIGITALKIN_GATEWAY_DIAL_BACK_RECONNECT_BACKOFF_BASE_S` and `_MAX_S` (3 to 5 s), within `DIGITALKIN_GATEWAY_DIAL_BACK_RECONNECT_WINDOW_S` (300 s) counted from the first disconnect of an outage. A consumer that answers a re-dial re-arms the window for its next cut. The consumer answers with the highest `seq` it received and the push resumes after it. The module is never re-run.
- One dial-back BiDi lasts at most `DIGITALKIN_GATEWAY_DIAL_BACK_MAX_LIFETIME_S` (3600 s), its gRPC deadline. Past it the call is cut and, once the consumer has replied, re-dialed with `stream.resume` like any cut.
- A `stream.resume` left unanswered for the handshake timeout is a cut: the gateway cancels the call and re-dials a resume (same backoff and window; a silent re-dial does not re-arm the window). Per `GatewaySettings`, the Horizon backend is silent when its init fails or outlasts the timeout, and its next connection answers its cursor, so the push resumes after it with no duplicate. After `DIGITALKIN_GATEWAY_DIAL_BACK_SILENT_RESUME_REDIALS` (1) silent re-dials in a row, the next silent resume gets the stream from its start: per the same source, the backend also stays silent when it stored no event, and then nothing is duplicated. An answered resume restarts the count. A null-tail resume so waits up to two handshake timeouts plus two backoffs (70 s with the defaults) before the replay starts; `0` replays at the first silence (a backend whose init failed then stores the replayed events twice). A cursor sent after the replay started is logged and ignored.
- `FAILED_PRECONDITION`, `NOT_FOUND` and `INVALID_ARGUMENT` from the consumer end the dial-back for good: never re-dialed (the run ended, or the consumer does not know the task).
- When the dial-back gives up before `stream.end` (the window elapsed, the stream expired or is unreadable, a terminal status, a refused resume cursor, a Redis failure pushed in band), nothing reads the task any more: the gateway cancels it locally (no signal) with reason `grpc_service_error`. Its stream ends with `stream.cancelled` then `stream.end` (an AG-UI run ends on `RUN_ERROR` `RUN_INTERRUPTED`). The claim is kept: the task is not started again. A task a client is reading through the gateway `Stream` at that moment is not cancelled: it runs on for that reader.
- An idle dial-back, fresh or resumed (no output for `DIGITALKIN_GATEWAY_DIAL_BACK_IDLE_TIMEOUT_S`, 300 s), ends the consumer's call and the stream on `DIAL_BACK_IDLE_TIMEOUT` `stream.error` + `stream.end` and is not re-dialed: the task is cancelled at once and its own `stream.cancelled` + `stream.end` are dropped, so nothing follows that end.
- After `stream.end` the gateway gives the consumer `DIGITALKIN_GATEWAY_DIAL_BACK_CLOSE_GRACE_S` (2 s) to close its side, then closes the BiDi.
- A consumer can also open the gateway's `Stream` with `from_seq=<last_seq>` to read the rest. A second `StartStream` for the same `task_id` is refused (`accepted=false`): the claim holds it.
- Data stays readable for the retention window.

### Calls between modules

A module that calls another module (`call_module`, every module tool call) is such a consumer: the target dials back into the caller's own gateway (source: `services/communication/grpc_communication.py` · `GrpcCommunication.call_module`; `grpc_servers/m2m_call_registry.py` · `M2MCallRegistry`):

- `stream.start` and `stream.heartbeat` are filtered out; the call ends at a fatal `stream.error` (the following `stream.end` is not yielded) or at `stream.end`.
- When the dial-back is cut before `stream.end`, the caller keeps the call open for `DIGITALKIN_M2M_CALL_RESUME_GRACE_S` (10 s) and answers the target's `stream.resume` with the last `seq` it received. Without a re-dial in that window the call fails and the caller sends `SendSignal(cancel)` to the target, so the target task does not run on orphaned.
- A call that receives no output for `DIGITALKIN_M2M_CALL_TIMEOUT_S` (120 s) fails with `M2MCallTimeout` and the target is cancelled the same way.
- The call is leased for `DIGITALKIN_M2M_CALL_TTL_S` (300 s) without a reader, renewed by every output the caller reads (heartbeats included): a live call is never reaped whatever its duration, an abandoned one is reaped and its target cancelled.
- The headers handed to `call_module` are lower-cased; one gRPC cannot carry (illegal key or value characters) is dropped and logged by name, never by value (a header is often a credential).

### Consumer-side skeleton (Python)

```python
class ConsumerCallback(gateway_service_pb2_grpc.GatewayServiceServicer):
    def __init__(self):
        self.highest_seq = {}  # task_id -> highest seq received, the cursor a re-dial is answered with

    async def Stream(self, request_iterator, context):
        # 1. The first incoming StreamRequest is stream.init (fresh dial) or stream.resume (re-dial after a cut).
        first = await anext(request_iterator)
        handshake = first.data.fields["root"].struct_value.fields["protocol"].string_value
        if handshake == "stream.resume":
            # 2a. Re-dial: answer with the cursor, no data. The push resumes after it; the module is not re-run.
            yield gateway_messages_pb2.StreamResponse(seq=self.highest_seq.get(first.task_id, 0), task_id=first.task_id)
        else:
            # 2b. stream.init: send the query as the first StreamResponse reply.
            query = struct_pb2.Struct()
            query.update({
                "root": {
                    "protocol": "agui_stream",
                    "thread_id": "thread-1",
                    "run_id": "run-1",
                    "messages": [{"id": "msg-1", "role": "user", "content": "Hello"}],
                },
            })
            yield gateway_messages_pb2.StreamResponse(seq=0, task_id=first.task_id, data=query)

        # 3. Read pushed outputs; from_seq is the frame's seq.
        async for msg in request_iterator:
            self.highest_seq[msg.task_id] = msg.from_seq
            proto = msg.data.fields.get("root")
            if proto and proto.struct_value.fields["protocol"].string_value == "stream.end":
                return
            handle(msg.data)
```

The consumer implements only `Stream`; `StartStream` and `SendSignal` are gateway-only. Most gRPC servers let you implement one method of a service.

### Replay and attach

A consumer that lost its output (it restarted, or the re-dial window elapsed) reads it back by opening the gateway's `Stream` with the task's `task_id` and the highest `seq` it holds as `from_seq` (`0` for everything). The answer is the retained frames labelled above `from_seq`, then `stream.end`; while the task runs, the read follows its output live. This does not start a task, and the `data` of the first `StreamRequest` is dropped.

There is no start without a dial-back. A consumer that cannot accept a connection from the gateway (behind NAT or a firewall) cannot start a task.

______________________________________________________________________

## Limits and timeouts

What a consumer meets on this protocol. Every other limit is in [Limits and refusals](https://digitalkin.com/dev/limits/index.md).

| Limit                                   | Default                                                          | Env var                                                                                                                                            | At the limit                                                                        | Source                                                                                                           |
| --------------------------------------- | ---------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------- |
| Gateway sessions per process            | 20000                                                            | `DIGITALKIN_GATEWAY_MAX_STREAMS`                                                                                                                   | `accepted=false`, claim released                                                    | `grpc_servers/stream_registry.py` · `StreamRegistry.register`                                                    |
| Task slots                              | 500 running, 5000 queued; 5 s to be admitted, 600 s in the queue | `DIGITALKIN_TASK_MANAGER_MAX_CONCURRENT_TASKS`, `_MAX_QUEUED_TASKS`, `_ADMISSION_TIMEOUT`, `_QUEUE_SLOT_TIMEOUT`                                   | `stream.error` `MODULE_RUNTIME_ERROR` after `accepted=true`                         | `core/task_manager/base_task_manager.py` · `BaseTaskManager.create_task`                                         |
| Dial-back handshake                     | 30 s                                                             | `DIGITALKIN_GATEWAY_DIAL_BACK_HANDSHAKE_TIMEOUT_S`                                                                                                 | fresh dial: `DIAL_BACK_NO_QUERY`; resume: cut and re-dialed                         | `models/settings/gateway.py` · `GatewaySettings`                                                                 |
| Silent resume re-dials                  | 1                                                                | `DIGITALKIN_GATEWAY_DIAL_BACK_SILENT_RESUME_REDIALS`                                                                                               | next silent resume replays from the start                                           | `models/settings/gateway.py` · `GatewaySettings`                                                                 |
| Dial-back idle                          | 300 s                                                            | `DIGITALKIN_GATEWAY_DIAL_BACK_IDLE_TIMEOUT_S`                                                                                                      | `DIAL_BACK_IDLE_TIMEOUT`, task cancelled, no re-dial                                | `models/settings/gateway.py` · `GatewaySettings`                                                                 |
| Dial-back BiDi lifetime                 | 3600 s                                                           | `DIGITALKIN_GATEWAY_DIAL_BACK_MAX_LIFETIME_S`                                                                                                      | the call is cut, then re-dialed with `stream.resume`                                | `models/settings/gateway.py` · `GatewaySettings`                                                                 |
| Close grace after `stream.end`          | 2 s                                                              | `DIGITALKIN_GATEWAY_DIAL_BACK_CLOSE_GRACE_S`                                                                                                       | BiDi closed                                                                         | `models/settings/gateway.py` · `GatewaySettings`                                                                 |
| Re-dial window                          | 300 s                                                            | `DIGITALKIN_GATEWAY_DIAL_BACK_RECONNECT_WINDOW_S`                                                                                                  | give-up: task cancelled (`grpc_service_error`) unless a `Stream` reader is attached | `models/settings/gateway.py` · `GatewayDialReconnectSettings`                                                    |
| Re-dial delay                           | uniform 3 to 5 s                                                 | `DIGITALKIN_GATEWAY_DIAL_BACK_RECONNECT_BACKOFF_BASE_S`, `_MAX_S`                                                                                  | capped by the window                                                                | `models/settings/gateway.py` · `GatewayDialReconnectSettings`                                                    |
| Gateway `Stream` read idle              | 300 s                                                            | `DIGITALKIN_GATEWAY_STREAM_READ_IDLE_TIMEOUT_S`                                                                                                    | `STREAM_IDLE_TIMEOUT`                                                               | `models/settings/gateway.py` · `GatewayStreamSettings`                                                           |
| Stream TTL before `stream.end`          | 600 s, re-armed per output                                       | `DIGITALKIN_GATEWAY_STREAM_REDIS_STREAM_INITIAL_TTL`                                                                                               | stream expires: a later read gets `NOT_FOUND`, a re-dial gives up                   | `models/settings/gateway.py` · `GatewayStreamSettings`                                                           |
| Stream and claim TTL after `stream.end` | 360 s                                                            | `DIGITALKIN_GATEWAY_STREAM_REDIS_STREAM_TTL`                                                                                                       | replay no longer possible; a cancel answers `success=false`                         | `models/settings/gateway.py` · `GatewayStreamSettings`                                                           |
| Stream length                           | about 1000 entries                                               | `DIGITALKIN_GATEWAY_STREAM_REDIS_STREAM_MAXLEN`                                                                                                    | oldest entries trimmed                                                              | `models/settings/gateway.py` · `GatewayStreamSettings`                                                           |
| Claim TTL while running                 | 3600 s, re-armed per output                                      | `DIGITALKIN_REDIS_IDEM_TTL`                                                                                                                        | claim expires: a new `StartStream` for the `task_id` can claim it                   | `models/settings/redis.py` · `RedisSettings`                                                                     |
| Cancel tombstone                        | 600 s                                                            | `DIGITALKIN_GATEWAY_STREAM_REDIS_STREAM_INITIAL_TTL`                                                                                               | once expired, a task started under that id runs                                     | `grpc_servers/gateway_servicer.py` · `GatewayServicer.SendSignal`                                                |
| Heartbeat interval                      | 30 s                                                             | `DIGITALKIN_MODULE_HEARTBEAT_INTERVAL_S`                                                                                                           | one liveness frame per silent interval                                              | `models/settings/module.py` · `ModuleSettings`                                                                   |
| gRPC message size                       | 100 MiB, sent and received, server and client                    | `SERVER_GRPC_OPTIONS_MAX_RECEIVE_MESSAGE_LENGTH`, `_SEND_MESSAGE_LENGTH`; `CLIENT_GRPC_OPTIONS_MAX_RECEIVE_MESSAGE_LENGTH`, `_SEND_MESSAGE_LENGTH` | gRPC `RESOURCE_EXHAUSTED`                                                           | `models/settings/server/grpc.py` · `GrpcServerSettings`; `models/settings/client/grpc.py` · `GrpcClientSettings` |
| `call_module` output wait               | 120 s                                                            | `DIGITALKIN_M2M_CALL_TIMEOUT_S`                                                                                                                    | `M2MCallTimeout`, target cancelled                                                  | `models/settings/gateway.py` · `GatewayM2MSettings`                                                              |
| `call_module` resume grace              | 10 s                                                             | `DIGITALKIN_M2M_CALL_RESUME_GRACE_S`                                                                                                               | call fails, target cancelled                                                        | `models/settings/gateway.py` · `GatewayM2MSettings`                                                              |
| `call_module` lease                     | 300 s without a reader                                           | `DIGITALKIN_M2M_CALL_TTL_S`                                                                                                                        | call reaped, target cancelled                                                       | `models/settings/gateway.py` · `GatewayM2MSettings`                                                              |

______________________________________________________________________

## Quick start — Python

```python
import asyncio
import uuid
import grpc
from google.protobuf import struct_pb2
from agentic_mesh_protocol.gateway.v1 import gateway_dto_pb2, gateway_messages_pb2, gateway_service_pb2_grpc

class Consumer(gateway_service_pb2_grpc.GatewayServiceServicer):
    """The dial-back target: answers stream.init with the query, then reads the pushed outputs."""

    def __init__(self, query):
        self.query = query
        self.done = asyncio.Event()

    async def Stream(self, request_iterator, context):
        first = await anext(request_iterator)  # stream.init (see the skeleton above for stream.resume)
        data = struct_pb2.Struct()
        data.update({"root": {"protocol": "agui_stream", "messages": [self.query]}})
        yield gateway_messages_pb2.StreamResponse(seq=0, task_id=first.task_id, data=data)
        async for msg in request_iterator:
            proto = msg.data.fields["root"].struct_value.fields["protocol"].string_value
            if proto == "stream.start":
                continue
            if proto == "stream.error":
                err = msg.data.fields["root"].struct_value.fields
                print(f"ERROR {err['code'].string_value}: {err['message'].string_value}")
                continue  # if fatal, stream.end follows
            if proto == "stream.end":
                break
            handle(msg.data)  # domain output
        self.done.set()

async def call(gateway_host, consumer_address, setup_id, mission_id, query):
    # 1. Serve GatewayService.Stream where the gateway can reach it.
    consumer = Consumer(query)
    server = grpc.aio.server()
    gateway_service_pb2_grpc.add_GatewayServiceServicer_to_server(consumer, server)
    server.add_insecure_port(consumer_address)
    await server.start()

    # 2. StartStream with the address to dial back.
    async with grpc.aio.insecure_channel(gateway_host) as channel:
        stub = gateway_service_pb2_grpc.GatewayServiceStub(channel)
        ack = await stub.StartStream(
            gateway_dto_pb2.StartStreamRequest(task_id=str(uuid.uuid4()), setup_id=setup_id, mission_id=mission_id),
            metadata=(("x-client-address", consumer_address),),
        )
    if not ack.accepted:
        raise RuntimeError("rejected")

    # 3. The gateway dials Consumer.Stream: wait for stream.end.
    await consumer.done.wait()
    await server.stop(grace=1)
```

A module failure frame has no `root`: a consumer that may receive one checks `"root" in msg.data.fields` before reading `protocol`.

## Quick start — TypeScript / Node

```ts
import * as grpc from "@grpc/grpc-js";
import { v4 as uuid } from "uuid";
import { Struct } from "google-protobuf/google/protobuf/struct_pb";
import { GatewayServiceClient, GatewayServiceService } from "./gen/gateway_service_grpc_pb";
import { StartStreamRequest } from "./gen/gateway_dto_pb";
import { StreamResponse } from "./gen/gateway_messages_pb";

function protocolOf(data: Struct): string {
  return data.getFieldsMap().get("root").getStructValue().getFieldsMap().get("protocol").getStringValue();
}

async function call(gatewayHost: string, consumerAddress: string, setupId: string, missionId: string, query: any) {
  // 1. Serve GatewayService.Stream: the gateway dials it with stream.init, the first reply is the query.
  const server = new grpc.Server();
  server.addService(GatewayServiceService, {
    stream: (call: any) => {
      let first = true;
      call.on("data", (msg: any) => {
        const proto = protocolOf(msg.getData());
        if (first) {
          first = false;  // stream.init (a stream.resume is answered with the highest seq instead)
          const data = Struct.fromJavaScript({ root: { protocol: "agui_stream", messages: [query] } });
          call.write(new StreamResponse().setTaskId(msg.getTaskId()).setData(data));
          return;
        }
        if (proto === "stream.start") return;
        if (proto === "stream.error") {
          const err = msg.getData().getFieldsMap().get("root").getStructValue().getFieldsMap();
          console.error(`ERROR ${err.get("code").getStringValue()}: ${err.get("message").getStringValue()}`);
          return;  // if fatal, stream.end follows
        }
        if (proto === "stream.end") { call.end(); return; }
        handle(msg.getData());  // domain output
      });
    },
  });
  await new Promise((resolve, reject) =>
    server.bindAsync(consumerAddress, grpc.ServerCredentials.createInsecure(), (e, port) => e ? reject(e) : resolve(port)));

  // 2. StartStream with the address to dial back.
  const client = new GatewayServiceClient(gatewayHost, grpc.credentials.createInsecure());
  const metadata = new grpc.Metadata();
  metadata.set("x-client-address", consumerAddress);
  const req = new StartStreamRequest().setTaskId(uuid()).setSetupId(setupId).setMissionId(missionId);
  const ack = await new Promise<any>((resolve, reject) =>
    client.startStream(req, metadata, (err, resp) => err ? reject(err) : resolve(resp)));
  if (!ack.getAccepted()) throw new Error("rejected");
}
```

______________________________________________________________________

## Patterns & gotchas

### One client per task

Each task is its own gRPC stream. Do not multiplex tasks onto one gateway `Stream` call: `task_id` is bound on the first message.

### The query is the consumer's first reply on the dial-back

`StartStream` carries no query, and neither does the gateway's `Stream`: the module's first input is the consumer's first `StreamResponse` on the dial-back, after `stream.init`.

### No upstream input after the query

Upstream frames after the query (on the dial-back) or after the first frame (on the gateway's `Stream`) are dropped. A new turn is a new task.

### Cancelling

`SendSignal(cancel=CancelSignal(task_id=<tid>))`. The gateway publishes on `signal_ch:<tid>`; the module process that runs the task cancels it. The dial-back (and any attached `Stream`) ends with `stream.cancelled` then `stream.end`, so a cancel is distinguishable from a normal finish (source: `grpc_servers/gateway_servicer.py` · `GatewayServicer.SendSignal`; `core/task_manager/redis/redis_signal.py` · `SharedRedisListener.dispatch_signal`).

- Repeated cancels are no-ops: only the first one reaches the task.
- A cancel is tied to the caller's `x-mission-id`: it is refused (`success=false`, nothing published) when another mission claimed the task. A cancel without `x-mission-id` is accepted unchecked and logged: forward the header.
- A cancel sent before `StartStream` leaves a `cancel:<tid>` tombstone (600 s). `StartStream` drops a tombstone left by another mission; one left by the same mission, or by a cancel without a mission, binds the task: it ends on `stream.cancelled` (`signal_service_cancel`) before it runs, or is cancelled as soon as it registers. That `task_id` stays cancelled for the 600 s: use a fresh `task_id` per attempt (source: `core/task_manager/module_runner.py` · `ModuleRunner.run`).
- There is no graceful stop: the SDK's internal `stop` signal is a hard cancel that only records a different reason.

### Cache invalidation

`SendSignal(invalidate=InvalidateSignal(scope=<CacheScope>))` reaches every module process through `signal_ch:_global_` (`SETUP` / `TOOLS` need the `x-setup-id` header). `CHANNELS` and `ALL` cut in-flight service calls of running tasks and live dial-backs; `SHARED` leaves running tasks on their old dict. Use `SETUP` or `TOOLS` to force a re-fetch after a configuration change. See [`SendSignal`](#sendsignal) for each scope.

### Errors are NOT `aio.AioRpcError`

A failing `Stream` call does not raise `aio.AioRpcError` from the call iterator: it yields a `stream.error` Struct, then `stream.end`, then closes. Treat the iteration as data; keep gRPC exception handling for transport faults (channel down, deadline exceeded, the module process gone).

### Timing

`StreamResponse` carries no timestamp field. Module frames carry `created_at` in `root` (`createdAt` on AG-UI frames), and `stream.start` carries `started_at`. The gateway logs the time to the first frame of each read (`Stream: cursor=… xread_wait=… total_to_first=…`), not end-to-end latency (source: `grpc_servers/gateway_servicer.py` · `GatewayServicer._consume_from_redis`).

______________________________________________________________________

## Wire-shape cheat-sheet

```text
StartStreamRequest  := { task_id, setup_id, mission_id }
StartStreamResponse := { accepted, task_id }

StreamRequest   := { from_seq, task_id, data: Struct }   // gRPC client → server (the gateway, on a dial-back)
StreamResponse  := { seq, task_id, data: Struct }        // gRPC server → client (the consumer, on a dial-back)

SendSignalRequest  := { oneof signal { cancel: { task_id } | invalidate: { scope: CacheScope } } }
SendSignalResponse := { success, task_id }

AssociateTaskRequest  := { parent_task_id }               // answered UNIMPLEMENTED by the SDK gateway
AssociateTaskResponse := { task_id, parent_task_id }
```

`data.root.protocol` names the payload. `stream.*` is reserved for the SDK's lifecycle sentinels: the gateway builds `stream.start`, `stream.init`, `stream.resume` and its own `stream.error` / `stream.end`; the module side writes `stream.cancelled`, `stream.heartbeat`, `stream.end` and the runner's `stream.error`. Module-defined protocols (your domain output) use any other string.

______________________________________________________________________

## What changed from earlier protocol versions

For repos migrating from the previous shape (from the `agentic-mesh-protocol` history; the old names no longer exist in this repo or in the installed package):

- `ProduceStream` RPC and all `ProduceStream*` messages → **deleted**. Producer modules write directly to Redis; no gRPC connection from module to gateway.
- `ConsumeStream` → renamed `Stream`.
- `GatewayResponse` envelope, `StreamStatus`, `StreamError`, `ServerHeartbeat`, `Checkpoint` → **deleted**. Use `stream.*` sentinels instead.
- `StartStreamRequest.input` field → **deleted**. The query is the consumer's first reply on the dial-back.
- Client-initiated start (`StartStream` without `x-client-address`, query on the first `Stream` frame) → **removed**: it answered `accepted=false`. The dial-back is the only start; the gateway's `Stream` replays or attaches.
- `feat/validation-proto`: stream frames renamed after their direction — `StreamClient` → `StreamRequest`, `StreamServer` → `StreamResponse` (same field numbers, wire-compatible). `ClientSignalRequest{task_id, action: SignalAction}` → `SendSignalRequest{oneof cancel | invalidate}`; `SignalAction.INVALIDATE_*` → `CacheScope`. Python imports move from `gateway_pb2` to `gateway_dto_pb2` / `gateway_messages_pb2` / `gateway_enums_pb2`.
- Sentinel rename: `module_start_info` → `stream.start`; `end_of_stream` → `stream.end`.
