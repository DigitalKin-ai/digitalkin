# Gateway Protocol

External clients (web UI, modules, any gRPC caller) talk to a producer module through the **Gateway** — a single small gRPC service. This document is language-agnostic; examples use Python and TypeScript pseudo-code interchangeably.

## TL;DR

Three client-facing RPCs (plus `AssociateTask` for nested runs), one BiDi data channel, in-band lifecycle. A task starts only through the **dial-back**: the consumer hosts its own `GatewayService.Stream` and the gateway calls it.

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

1. **`StartStream`** — unary, with the `x-client-address` header. Claims the task (`idem:{task_id}`), seeds its stream and dials the consumer back; the module process admits it to a task slot afterwards. Returns `{ accepted, task_id }`.
1. **`Stream`** — BiDi, used two ways. The gateway calls the **consumer's** `Stream` (the dial-back): the consumer's first reply is the **query**, then the gateway pushes the outputs. A client may also open the **gateway's** `Stream` to replay or attach to a task's output from `from_seq`; it never starts a task.
1. **`SendSignal`** — unary. Out-of-band controls: cancel a task, or invalidate caches.

Lifecycle and errors travel **inside the data channel** as Struct sentinels (`stream.start`, `stream.end`, `stream.error`). gRPC status codes are not used to signal stream-level events on `Stream`.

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

Messages live in `agentic_mesh_protocol/gateway/v1/`: requests and responses of the unary RPCs in `gateway_dto.proto`, the stream frames and signals in `gateway_messages.proto`, `CacheScope` in `gateway_enums.proto`. Every field carries `buf.validate` rules; the SDK checks every unary request against them and answers `INVALID_ARGUMENT` before the servicer runs. `Stream` frames are not rejected that way — a bad frame surfaces in-band as `stream.error`.

### `StartStream`

| Field        | Type     | Notes                                                   |
| ------------ | -------- | ------------------------------------------------------- |
| `task_id`    | `string` | Required. Client-chosen unique ID (UUIDv4 recommended). |
| `setup_id`   | `string` | Required. Must start with `setups:`.                    |
| `mission_id` | `string` | Required. Must start with `missions:`.                  |

The `x-client-address: host:port` metadata header is required: it is the consumer `Stream` endpoint the gateway dials (see [Dial-back](#dial-back-how-a-task-starts)). Without it, or with an address that cannot be dialed (wildcard host, no port, port out of range), the answer is `accepted=false` and nothing is claimed.

Returns `{ accepted: bool, task_id: string }`. `accepted=false` means the address is missing or invalid, the gateway is at capacity, the IDs are invalid, or the `task_id` is already claimed. If the dial-back fails before the module starts (unreachable consumer, no reply), the gateway writes `stream.error` + `stream.end` and releases the claim, so the same `task_id` can be started again. Malformed IDs are refused with `INVALID_ARGUMENT`.

### `Stream` on the gateway — replay and attach

A client opens the gateway's `Stream` to read a task's output from Redis: a task another flow started (still running, or finished within the post-EOS retention), from `from_seq` on. It does not start a task.

`StreamRequest` (client → gateway):

```text
{ uint64 from_seq, string task_id, google.protobuf.Struct data }
```

- **First message** (mandatory): `task_id` and the resume cursor `from_seq` (`0` replays the whole stream). Its `data` is not used: the gateway logs its size and top-level keys (never its content) and drops it.
- **Subsequent messages**: accepted but not used — no module consumes mid-run input. They are logged the same way and dropped. `task_id` and `from_seq` are ignored after the first.

A `task_id` that has neither a live session nor a retained Redis stream is answered `stream.error(NOT_FOUND)` + `stream.end`.

`StreamResponse` (gateway → client):

```text
{ uint64 seq, string task_id, google.protobuf.Struct data }
```

- `seq`: monotonic from 1, assigned by the gateway when persisting to Redis. **Stateful clients** save the highest seq received and pass it back as `from_seq` on reconnect; **stateless clients** ignore it.
- `data`: a Struct with a top-level `root` object whose `protocol` field disambiguates payload type.

### `SendSignal`

`SendSignalRequest` holds exactly one signal (a required `oneof signal`):

| Signal                            | Fields                                            | Effect                 |
| --------------------------------- | ------------------------------------------------- | ---------------------- |
| `cancel` — `CancelSignal`         | `task_id` (required)                              | Per-task cancellation. |
| `invalidate` — `InvalidateSignal` | `scope: CacheScope` (required, not `UNSPECIFIED`) | Cache invalidation.    |

Returns `{ success: bool, task_id: string }` (`task_id` is empty for an invalidation). The response carries no reason: a cancel returns `success=false` when the task has no claim yet (the tombstone is still written, see Cancelling), when the caller's mission does not own the task, or when Redis is unavailable; the gateway log names which.

```text
enum CacheScope {
  CACHE_SCOPE_UNSPECIFIED = 0;
  ALL      = 1;  // wipe all caches
  CHANNELS = 2;  // gRPC channel pool, stubs, CB, bulkhead
  MODELS   = 3;  // Pydantic model class cache
  SETUP    = 4;  // setup JSON cache of one setup
  TOOLS    = 5;  // resolved tools of one setup
  SHARED   = 6;  // BaseModule._shared (litellm, toolkits, ...)
}
```

`cancel` publishes on the per-task Redis pub/sub channel and leaves a `cancel:{task_id}` tombstone (TTL `redis_stream_initial_ttl`) so a cancel that lands before the task registers is still honoured. The gateway always publishes, whichever replica runs the task; the response is `success=false` only when no `idem:{task_id}` claim exists (unknown task, or finished more than `redis_stream_ttl` ago — the claim TTL is shortened to it at `stream.end`) or no signal is set. `invalidate` is a server-wide operation routed to the SDK's cache handler — it does not affect any in-flight tasks. `SETUP` and `TOOLS` are scoped to one setup, read from the caller's `x-setup-id` metadata header; without it they are skipped with a warning.

______________________________________________________________________

## The `stream.*` sentinel namespace

Every gateway-emitted control entry uses a Struct shaped:

```text
data = { "root": { "protocol": "stream.<verb>", ... } }
```

Domain output from the module uses **non-prefixed** protocols (`text_chunk`, `tool_call`, `agui_<event>` such as `agui_tool_call_start`, …) — they cannot collide with control sentinels. AG-UI frames and the pipeline state are catalogued in [`agui_events.md`](https://digitalkin.com/dev/agui_events/index.md).

| `protocol`         | Model                   | Fields                                      | Meaning                                                                                                                                                                                                                                                                       |
| ------------------ | ----------------------- | ------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `stream.start`     | `StreamStartOutput`     | `task_id, mission_id, setup_id, started_at` | First entry on every stream. Seeded by the gateway.                                                                                                                                                                                                                           |
| `stream.end`       | `EndOfStreamOutput`     | —                                           | **Last** entry on every stream. Always present, no exceptions.                                                                                                                                                                                                                |
| `stream.error`     | `StreamErrorOutput`     | `code, message, fatal`                      | Failure event. The SDK always emits it with `fatal=true`, immediately followed by `stream.end`. A frame without `fatal` is read as non-fatal (a diagnostic): only `fatal=true` ends a call.                                                                                   |
| `stream.cancelled` | `StreamCancelledOutput` | `reason`                                    | The task was cancelled (`SendSignal(CANCEL)`, server shutdown, …). Emitted by the module, immediately followed by `stream.end`.                                                                                                                                               |
| `stream.heartbeat` | `StreamHeartbeatOutput` | —                                           | The task is alive but has been silent for `DIGITALKIN_MODULE_HEARTBEAT_INTERVAL_S` (30s). Keeps the idle guards from closing the stream; **ignore it**. A task with an open AG-UI run beats as a `STATE_DELTA` on `/run/heartbeatAt` instead. Never forwarded to M2M callers. |
| `stream.init`      | `StreamInitHandshake`   | —                                           | First `StreamRequest` of a dial-back: the consumer answers with its query.                                                                                                                                                                                                    |
| `stream.resume`    | `StreamResumeHandshake` | —                                           | First `StreamRequest` of a re-dial: the consumer answers with its cursor in `seq`.                                                                                                                                                                                            |

Models live in `models/module/utility.py`; `StreamFrame.classify(dict | Struct)` is the one parser every SDK reader uses. Gateway-built sentinels carry only the listed fields; the module-emitted ones (`stream.cancelled`, `stream.heartbeat`) also carry `created_at` and a sibling `annotations`.

A module failure frame has no `root`: `{code, message, short_description, retryable}` (`ModuleCodeModel`, `models/module/module.py`). `code` is the module's own string; the frame reaches callers as a failed tool call.

**Invariant:** every stream ends with exactly one `stream.end`. Fatal errors are *two* writes — `stream.error(fatal=true)` then `stream.end` — because the diagnostic event and the structural terminator have separate jobs.

`stream.error` `code` values come from `StreamErrorCode` (`models/grpc_servers/stream_error_codes.py`, append-only): `DIAL_BACK_UNREACHABLE`, `STREAM_IDLE_TIMEOUT`, `REDIS_UNAVAILABLE`, `MODULE_RUNTIME_ERROR`, `INPUT_VALIDATION_ERROR`, `INVALID_ARGUMENT`, `NOT_FOUND`, `SETUP_ACCESS_CHECK_FAILED`, … A code the reader does not know is kept as a string, never dropped.

Two codes end a run before its module is built. `NOT_FOUND` with `setup not found: <setup_id>`: the setup service answered that the setup is missing or archived (a retry fails the same way). `SETUP_ACCESS_CHECK_FAILED` with `access check of setup <setup_id> failed`: the user-profile service failed or refused `CheckResourceAccess` (`UNAUTHENTICATED` for a task it does not know), so the access is unknown. It is not a denial (`SETUP_ACCESS_DENIED`). The gRPC status and details stay in the module's log (`[VALIDATE RUNNER-ACCESS-CHECK-FAILED]`): they can name internal addresses.

______________________________________________________________________

## RUN_ERROR codes

An AG-UI `RUN_ERROR` (and `SUBAGENT_ERROR`) carries `code` from `RunErrorCode` (`models/events/run_error_code.py`). Consumers switch on `code` only; `message` is technical text. `RUN_ERROR.metadata.retryable` is a hint (in `metadata` because `RunErrorEvent` is a closed object in AG-UI 1.0): `true` when a new attempt started later can succeed, `false` when the same request fails again, omitted when the SDK cannot tell. It is set after the SDK's own retries (proxy, litellm client, stream resend) are spent, so it never means "retry now". Values are append-only.

A run the user stops (`SendSignal(CANCEL)` or `STOP`) did not fail: it ends on `RUN_FINISHED` with `outcome: {type: "cancelled"}`, after the SDK closes what the run left open (text and reasoning messages, tool calls with an `{"error": "run cancelled"}` result, subagents with `SUBAGENT_ERROR` `RUN_CANCELLED`). A cancel the user did not ask for (server shutdown, timeout, a failed service, an unknown cause) ends on `RUN_ERROR` `RUN_INTERRUPTED`. Both are followed by `stream.cancelled` carrying the cause, then `stream.end`.

`RUN_FINISHED.usage` and `RUN_ERROR.usage` carry the run's token counts, one AG-UI `TokenUsage` per provider and model, from the LLM calls its task made while the run was open (a call made after it closed, such as a session summary, belongs to no run); absent when none reported usage.

| `code`                          | Emitted when                                                                                                                                                                       | `retryable` | Source                                                                  |
| ------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------- | ----------------------------------------------------------------------- |
| `MODEL_CONTENT_FILTERED`        | The provider stopped on `finish_reason: content_filter` (Claude refusal, Gemini safety/recitation, Bedrock guardrail, Azure moderation), or rejected the request on content policy | `false`     | `SafeLiteLLM`                                                           |
| `MODEL_CONTEXT_LENGTH_EXCEEDED` | The prompt is still too long after compaction                                                                                                                                      | `false`     | `SafeLiteLLM`, agno `model_provider_error` worded as an overflow        |
| `MODEL_BUDGET_EXCEEDED`         | 402, or a proxy budget is spent                                                                                                                                                    | `false`     | `SafeLiteLLM`                                                           |
| `MODEL_REQUEST_INVALID`         | 400 / 422                                                                                                                                                                          | `false`     | `SafeLiteLLM`, agno `model_provider_error` worded as an invalid request |
| `MODEL_AUTHENTICATION_FAILED`   | 401                                                                                                                                                                                | `false`     | `SafeLiteLLM`, agno `model_authentication_error`                        |
| `MODEL_PERMISSION_DENIED`       | 403                                                                                                                                                                                | `false`     | `SafeLiteLLM`, agno `model_provider_error` worded as a permission error |
| `MODEL_NOT_FOUND`               | 404, unknown model                                                                                                                                                                 | `false`     | `SafeLiteLLM`, agno `model_provider_error` worded as not found          |
| `MODEL_RATE_LIMITED`            | 429                                                                                                                                                                                | `true`      | `SafeLiteLLM`, agno `model_provider_error` worded as a rate limit       |
| `MODEL_OVERLOADED`              | The provider reports an overload (529). litellm turns a 529 into a 500, so the error text containing "overloaded" decides                                                          | `true`      | `SafeLiteLLM`, agno `model_provider_error` worded as an overload        |
| `MODEL_TIMEOUT`                 | Request timeout                                                                                                                                                                    | `true`      | `SafeLiteLLM`, agno `model_provider_error` worded as a timeout          |
| `MODEL_STREAM_INTERRUPTED`      | The stream dropped after it started                                                                                                                                                | `true`      | `SafeLiteLLM`                                                           |
| `MODEL_UNAVAILABLE`             | 5xx, connection failure                                                                                                                                                            | `true`      | `SafeLiteLLM`, agno `model_provider_error` worded as an outage          |
| `INPUT_INVALID`                 | The run input failed validation                                                                                                                                                    | `false`     | `ModuleRunner`                                                          |
| `INPUT_REJECTED`                | An agno input guardrail refused the input                                                                                                                                          | `false`     | agno `input_check_error`                                                |
| `OUTPUT_REJECTED`               | An agno output guardrail refused the output                                                                                                                                        | `false`     | agno `output_check_error`                                               |
| `TOOL_RESULTS_PARTIAL`          | A HITL resume lacked some pending tool results                                                                                                                                     | `true`      | `AgnoHitlRunner`                                                        |
| `AUTO_CONTINUE_LIMIT`           | The HITL in-process auto-continue cap was reached                                                                                                                                  | `true`      | `AgnoHitlRunner`                                                        |
| `RUN_CANCELLED`                 | A subagent cut short by a user stop (`SUBAGENT_ERROR`); never on `RUN_ERROR`: agno's `run_cancelled_error` ends the run as `RUN_FINISHED` cancelled                                | `false`     | `AgUiRunState.cancel`, agno `run_cancelled_error`                       |
| `PERMISSION_DENIED`             | A platform service refused the module                                                                                                                                              | `false`     | `BaseModule`                                                            |
| `MODULE_FAILED`                 | The module raised while running                                                                                                                                                    | —           | `BaseModule`                                                            |
| `MODULE_INIT_FAILED`            | The module raised while initializing (sent as `ModuleCodeModel.code`; on the dial-back path the run ends on `stream.error` instead)                                                | —           | `BaseModule`                                                            |
| `UNKNOWN`                       | Any other failure (logged as `[VALIDATE RUN-ERROR-CODE-UNMAPPED]` with its type and text), and an agno `model_provider_error` whose wording names no cause                         | —           | `AgnoAdapter`                                                           |
| `RUN_INTERRUPTED`               | The task was cancelled by the platform, not the user: shutdown, timeout, a failed service, an unknown cause (`message` = `run interrupted (<cause>)`)                              | `true`      | `BaseModule`                                                            |

______________________________________________________________________

## Resume semantics — `from_seq`

This is the cursor of a `Stream` a client opens on the gateway (replay or attach). On the dial-back the gateway resumes on its own, from the `seq` the consumer answers to `stream.resume` (see [Buffer and recovery](#buffer-and-recovery)). Two profiles, no extra fields needed:

**Stateless** (web UIs, simple callers)

- Always send `from_seq = 0`.
- Server replays the full stream from `seq=1`.
- Ignore `seq` on `StreamResponse`.
- After a disconnect: reconnect with `from_seq=0`. Expect duplicate delivery; that's the cost of being stateless.

**Stateful** (durable consumers)

- Track `highest_seq` = max seq received.
- On reconnect: send `from_seq = highest_seq`. Server delivers `seq > from_seq` only.
- Optional gap detection: if `next.seq != prev.seq + 1`, an upstream truncation happened (Redis stream trim).

The resume window is bounded by Redis stream retention. If `from_seq` predates the oldest retained entry, the server delivers from the oldest available — the client sees a seq jump. A `from_seq` past the stream's real last seq (the newest entries are read when `from_seq > 0`) is refused with `stream.error` `INVALID_ARGUMENT` `seq out of range`; every cursor up to it, however long the stream, is served once. The same bound applies to the cursor of a `stream.resume` (a refused one is logged and the stream left intact). A stream whose newest entries carry no seq cannot be measured: any cursor is served.

______________________________________________________________________

## Dial-back: how a task starts

The dial-back is the only way to start a task. The consumer (the backend, a web BFF, another module making a tool call) runs its own `GatewayService` server (same proto, no extra service definition) and tells the gateway where to dial. The gateway's own `Stream` only replays or attaches to output that a dial-back started.

### How to start

Add the gRPC metadata header `x-client-address: host:port` to the `StartStream` call. The gateway acks the unary, then opens a BiDi to the address you advertised.

```python
metadata = (("x-client-address", "10.0.0.5:50080"),)
ack = await stub.StartStream(req, metadata=metadata)
```

### Init handshake

Exactly one extra round on the BiDi at startup; everything after is a normal `Stream` flow inverted in direction.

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

The query payload from the consumer becomes the SDK module's first input. The module starts only once that query has arrived.

The gateway waits `DIGITALKIN_GATEWAY_DIAL_BACK_HANDSHAKE_TIMEOUT_S` (30 s) for that first reply. Without one it writes `stream.error` `DIAL_BACK_NO_QUERY` (`consumer sent no reply within 30s`) + `stream.end`, closes the BiDi and releases the claim. A first reply that is a `stream.*` sentinel (an SDK consumer answers `stream.error` + `stream.end` for a task it does not know) is a refusal, never the query: the module is not started, the stream gets `stream.error` `DIAL_BACK_NO_QUERY` (`consumer refused the dial (<protocol>)`) + `stream.end`, and the claim is released. A reply with no `data` is neither: the gateway keeps waiting.

### Field semantics in the dial-back direction

The gateway is the gRPC client here, so it sends `StreamRequest` and reads `StreamResponse` — the same messages, no extra service definition. The semantics on the **gateway → consumer** push direction:

- `StreamRequest.task_id` — repeated on every message; the consumer can multiplex many concurrent pushes by task.
- `StreamRequest.from_seq` — repurposed as the **per-message seq** (the originating `seq` from `_consume_from_redis`). On a `Stream` a client opens on the gateway, `from_seq` is the resume point; here it's the per-frame counter.
- `StreamRequest.data` — the actual output payload, identical to what `Stream`'s `StreamResponse.data` would carry.

On the **consumer → gateway** upstream direction:

- `StreamResponse.data` — first message is the query, handed to the module by value. Subsequent upstream messages are not used yet: the gateway logs their size and keys (never their content) and drops them.

The `message` of a dial-back `stream.error` names the failure, never the peer's own text, which can name internal hosts or certificate paths: `dial-back BiDi failed: [<gRPC status>]`, `dial-back channel build failed: <error type>`, `redis unavailable during stream read: <error type>`. The gateway log keeps the details.

### Buffer and recovery

Outputs are persisted to the Redis stream `task:<task_id>:stream` with a sliding TTL of `DIGITALKIN_GATEWAY_STREAM_REDIS_STREAM_INITIAL_TTL` (600 s, re-armed on every output), cut to `DIGITALKIN_GATEWAY_STREAM_REDIS_STREAM_TTL` (360 s) after `stream.end`. If the dial-back BiDi drops mid-stream:

- The producer keeps writing to Redis (no back-pressure on the producer from a flaky consumer).
- The gateway re-dials the same address with `stream.resume` (jittered backoff of `DIGITALKIN_GATEWAY_DIAL_BACK_RECONNECT_BACKOFF_BASE_S`–`_MAX_S`, 3–5 s, within `_WINDOW_S`, 300 s, counted from the first disconnect of an outage: a consumer that answers a re-dial re-arms it for its next cut); the consumer answers with the highest `seq` it received and the push resumes after it. The module is never re-run.
- A `stream.resume` left unanswered for the handshake timeout is a cut: the gateway cancels the call and re-dials a resume (backoff and window as above; a silent re-dial does not re-arm the window). The Horizon backend is silent when its init fails or outlasts the timeout, and stores every event it gets without checking its tail: its next connection answers its cursor and the push resumes after it, with no duplicate. After `DIGITALKIN_GATEWAY_DIAL_BACK_SILENT_RESUME_REDIALS` (1) silent re-dials in a row, the next silent resume gets the stream from its start: the backend also stays silent when it stored no event (a null tail), and then nothing is duplicated. An answered resume restarts the count. A null-tail resume so waits up to two handshake timeouts plus two backoffs (70 s with the defaults) after the cut before the replay starts; `0` replays at the first silence (a backend whose init failed then stores the replayed events twice). A cursor sent after the replay started is logged and ignored.
- `FAILED_PRECONDITION`, `NOT_FOUND` and `INVALID_ARGUMENT` from the consumer end the dial-back for good: they are never re-dialed (the run ended, or the consumer does not know the task).
- When the dial-back gives up before `stream.end` (the window elapsed, the stream expired or is unreadable, a terminal status, a refused resume cursor, an idle or Redis failure pushed in band), nothing reads the task any more: the gateway cancels it locally (no signal), with reason `grpc_service_error`. Its stream ends with `stream.cancelled` then `stream.end` (an AG-UI run ends on `RUN_ERROR` `RUN_INTERRUPTED`). The claim is kept: the task is not started again. A task a client is reading through `Stream` at that moment is not cancelled: it runs on for that reader.
- An idle dial-back, fresh or resumed, ends the consumer's call and the stream on `DIAL_BACK_IDLE_TIMEOUT` `stream.error` + `stream.end` and is not re-dialed: the task is cancelled at once and its own `stream.cancelled` + `stream.end` are dropped, so nothing follows that end.
- A consumer can also open the gateway's `Stream` with `from_seq=<last_seq>` to read the rest. A second `StartStream` for the same `task_id` is refused (`accepted=false`): the claim already holds it.
- Data remains available for the configured retention window.

A module that calls another module (`call_module`, every tool call) is such a consumer: the target dials back into the caller's gateway. When that dial-back is cut before `stream.end`, the caller keeps the call open for `DIGITALKIN_M2M_CALL_RESUME_GRACE_S` (10 s) and answers the target's `stream.resume` with the last `seq` it received. Without a re-dial in that window the call fails and the caller sends `SendSignal(cancel)` to the target, so the target task does not run on orphaned. A call silent past `DIGITALKIN_M2M_CALL_TIMEOUT_S` is cancelled the same way. The call is leased for `DIGITALKIN_M2M_CALL_TTL_S` (300 s) of "no reader", renewed by every output the caller reads (heartbeats included): a live call is never reaped whatever its duration, an abandoned one is reaped and cancelled. The headers handed to `call_module` are lower-cased; one gRPC cannot carry (illegal key or value characters) is dropped and logged by name, never by value (a header is often a credential).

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

The consumer does not implement `StartStream` or `SendSignal` (those are gateway-only); only `Stream` is needed. Most gRPC servers let you implement just one method of a service.

### Replay and attach

A consumer that lost its output (it restarted, or the re-dial window elapsed) reads it back by opening the gateway's `Stream` with the task's `task_id` and the highest `seq` it holds as `from_seq` (`0` for everything). The answer is the retained frames labelled above `from_seq`, then `stream.end`; while the task runs, the read follows its output live. This does not start a task, and the `data` of the first `StreamRequest` is dropped.

There is no start without a dial-back. A consumer that cannot accept a connection from the gateway (behind NAT or a firewall) cannot start a task.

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

Each task is its own gRPC stream. Don't multiplex multiple tasks onto one `Stream` call — `task_id` is bound on the first message.

### The query is the consumer's first reply on the dial-back

`StartStream` carries no query, and neither does the gateway's `Stream`: the module's first input is the consumer's first `StreamResponse` on the dial-back, after `stream.init`.

### No upstream input after the query

Upstream frames after the query (on the dial-back) or after the first frame (on the gateway's `Stream`) are logged (size and keys, never content) and dropped. A new turn is a new task.

### Cancelling

`SendSignal(cancel=CancelSignal(task_id=<tid>))`. The gateway publishes on `signal_ch:<tid>`; the SDK module receives the signal and shuts down. The dial-back (and any attached `Stream`) ends with `stream.cancelled` then `stream.end`, so a cancel is distinguishable from a normal finish. Repeated cancels are no-ops. A cancel is tied to the caller's `x-mission-id`: it is refused when another mission owns the task. A cancel without `x-mission-id` is accepted unchecked (logged) — forward the header. A cancel sent before `StartStream` leaves a `cancel:<tid>` tombstone (600 s) that binds a task started by the same mission (or any task, when the cancel carried no mission), so that `task_id` stays cancelled for those 600 s — use a fresh `task_id` per attempt. There is no graceful stop: the SDK's internal `stop` signal is a hard cancel that only records a different reason.

### Cache invalidation

`SendSignal(invalidate=InvalidateSignal(scope=<CacheScope>))` is server-wide (`SETUP` / `TOOLS` need the `x-setup-id` header). Running tasks are not affected — a dict-swap pattern preserves their references. Useful for forcing a re-fetch of setups/tools after a configuration change.

### Errors are NOT `aio.AioRpcError`

A misbehaving `Stream` call **does not** raise `aio.AioRpcError` from the call iterator on common failures — it yields a `stream.error` Struct, then `stream.end`, then closes cleanly. Treat your RPC iteration as data-only; reserve gRPC-level exception handling for transport faults (channel down, deadline exceeded).

### Timing

Timestamps are not in `StreamResponse` (intentionally minimal). Stamp on receive if you need them. The gateway logs end-to-end latency server-side.

______________________________________________________________________

## Wire-shape cheat-sheet

```text
StartStreamRequest  := { task_id, setup_id, mission_id }
StartStreamResponse := { accepted, task_id }

StreamRequest   := { from_seq, task_id, data: Struct }   // gRPC client → server (the gateway, on a dial-back)
StreamResponse  := { seq, task_id, data: Struct }        // gRPC server → client (the consumer, on a dial-back)

SendSignalRequest  := { oneof signal { cancel: { task_id } | invalidate: { scope: CacheScope } } }
SendSignalResponse := { success, task_id }
```

`data.root.protocol` discriminates payload type. `stream.*` is reserved for gateway-emitted control sentinels. Module-defined protocols (your domain output) use any other string.

______________________________________________________________________

## What changed from earlier protocol versions

For repos migrating from the previous shape:

- `ProduceStream` RPC and all `ProduceStream*` messages → **deleted**. Producer modules write directly to Redis; no gRPC connection from module to gateway.
- `ConsumeStream` → renamed `Stream`.
- `GatewayResponse` envelope, `StreamStatus`, `StreamError`, `ServerHeartbeat`, `Checkpoint` → **deleted**. Use `stream.*` sentinels instead.
- `StartStreamRequest.input` field → **deleted**. The query is the consumer's first reply on the dial-back.
- Client-initiated start (`StartStream` without `x-client-address`, query on the first `Stream` frame) → **removed**: it answered `accepted=false`. The dial-back is the only start; the gateway's `Stream` replays or attaches.
- `feat/validation-proto`: stream frames renamed after their direction — `StreamClient` → `StreamRequest`, `StreamServer` → `StreamResponse` (same field numbers, wire-compatible). `ClientSignalRequest{task_id, action: SignalAction}` → `SendSignalRequest{oneof cancel | invalidate}`; `SignalAction.INVALIDATE_*` → `CacheScope`. Python imports move from `gateway_pb2` to `gateway_dto_pb2` / `gateway_messages_pb2` / `gateway_enums_pb2`.
- Sentinel rename: `module_start_info` → `stream.start`; `end_of_stream` → `stream.end`.
