# AG-UI events and pipeline state

Every frame a module streams to the front, what triggers it, and how the front uses it. The front never writes any of this: it only sends user messages (a resume after a human-in-the-loop pause is a message too). The SDK owns the whole AG-UI state (source: `mixins/agui_mixin.py` · `AgUiMixin`).

## Envelope

Each frame is the `data` Struct of one `StreamRequest` (the dial-back push) or `StreamResponse` (the gateway `Stream`); see [Gateway protocol](https://digitalkin.com/dev/gateway_protocol/index.md):

```json
{"root": {"protocol": "agui_tool_call_start", "createdAt": "…",
  "event": {"type": "TOOL_CALL_START", "toolCallId": "…", "toolCallName": "…",
            "subagentRunId": "…",
            "metadata": {"digitalkin": {…}, "toolDisplayName": "…", "functionDisplayName": "…",
                         "model": "…", "requestedModel": "…"}}},
 "annotations": {}}
```

- The SDK produces AG-UI **1.0** (`ag-ui-protocol==1.0.0`): every `RUN_STARTED` carries `protocolVersion: "1.0"`. A front on `@ag-ui/client` 1.x validates every event against the 1.0 schema.
- AG-UI events use `protocol = agui_<snake_case type>`. Transport sentinels use `stream.*` and carry no `event`.
- `subagentRunId` names the delegated agent that produced the event; group on it. Run-level events never carry it.
- Fields are camelCase. Optional event fields are absent, never `null`; `null` only appears inside application data (`STATE_*` values and patch `value`, `CUSTOM.value`, activity `content`) (source: `models/module/ag_ui.py` · `AgUiOutput.model_dump`).
- No event but `RUN_STARTED` (which mints a missing thread or run id) leaves with an empty or invented id: one whose id is missing is dropped (see [Events the SDK drops](#events-the-sdk-drops)), since a 1.x client fails the run on a continuation or close of a message it never saw opened.
- SDK data rides in `metadata.digitalkin`, except the tool-call labels `metadata.toolDisplayName` / `metadata.functionDisplayName` on `TOOL_CALL_START` and the [model labels](#models) `metadata.model` / `metadata.requestedModel`; the `ag-ui` key is reserved. A 1.x client merges event `metadata` onto the message it builds and sends it back in `RunAgentInput`, so nothing secret is ever written there.

## Pipeline state

`STATE_SNAPSHOT` follows every `RUN_STARTED` and replaces the front's state. Each later change is one `STATE_DELTA` (RFC 6902 JSON Patch, `add`/`replace` only; ids in paths are escaped `~`→`~0`, `/`→`~1`) (source: `mixins/agui_mixin.py` · `AgUiRunState.snapshot`, `AgUiRunState.update`).

```json
{
  "run": {"status": "running", "error": null, "heartbeatAt": null},
  "tools": {"<toolCallId>": {"name": "rag__search", "toolDisplayName": "Document search",
                             "functionDisplayName": "Search documents", "status": "running",
                             "subagentRunId": null, "startedAt": 1759650000000, "error": null}},
  "subagents": {"<subagentRunId>": {"name": "writer", "status": "running", "startedAt": 1759650000000, "error": null}}
}
```

| Path                    | Values                                                                                                                                                                    | Changes when                                                                           |
| ----------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------- |
| `run.status`            | `running` → `completed`                                                                                                                                                   | `failed`                                                                               |
| `run.error`             | message                                                                                                                                                                   | the run fails                                                                          |
| `run.heartbeatAt`       | epoch ms                                                                                                                                                                  | every `DIGITALKIN_MODULE_HEARTBEAT_INTERVAL_S` (30 s) of silence while the run is open |
| `tools.<id>.status`     | `running` → `completed`                                                                                                                                                   | `failed`                                                                               |
| `tools.<id>.error`      | the error text; when the tool's error is a JSON object with an `error` key, that key's value (the JSON itself goes to `TOOL_CALL_RESULT`); `run cancelled` on a user stop | the tool failed                                                                        |
| `subagents.<id>.status` | `running` → `completed`                                                                                                                                                   | `failed`                                                                               |

`SUBAGENT_FINISHED` and `SUBAGENT_ERROR` change the state only for a subagent announced by `SUBAGENT_STARTED`. Elapsed time is `now − startedAt`; `heartbeatAt` proves the task is alive while nothing else moves.

## Run lifecycle

| Protocol              | Type           | Emitted when                                                                      | Front usage                                                                                                                                                                                                                                                                                                                                                                               |
| --------------------- | -------------- | --------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `agui_run_started`    | RUN_STARTED    | A run begins, including the resume after a pause                                  | Open the run, show "working"                                                                                                                                                                                                                                                                                                                                                              |
| `agui_state_snapshot` | STATE_SNAPSHOT | Right after RUN_STARTED                                                           | Replace local state                                                                                                                                                                                                                                                                                                                                                                       |
| `agui_state_delta`    | STATE_DELTA    | Any status change above, and the heartbeat                                        | Apply the patch, re-render the pipeline                                                                                                                                                                                                                                                                                                                                                   |
| `agui_run_finished`   | RUN_FINISHED   | The run completed, stopped on frontend tool calls, **or** was stopped by the user | `outcome.pendingToolCallIds` not empty: run those frontend tools and wait for the user; answer them in the next input (see [Human in the loop](#human-in-the-loop)). `outcome.type == "cancelled"`: neutral "stopped", keep the partial answer. Otherwise: close the run. Legacy clients read `result.status == "awaiting_tool_result"`. `usage`: the run's tokens per provider and model |
| `agui_run_error`      | RUN_ERROR      | The run failed                                                                    | Close the run as an error. `metadata.retryable == true`: offer a retry                                                                                                                                                                                                                                                                                                                    |

`RUN_ERROR.code` values are the `RunErrorCode` members listed with their `retryable` hint in [Gateway protocol](https://digitalkin.com/dev/gateway_protocol/#run_error-codes). Three of those the SDK raises itself:

- `MODULE_FAILED`: the module raised; `message` is always `module execution failed`, the detail stays in the server log (source: `modules/_base_module.py` · `BaseModule._run_lifecycle`).
- `INPUT_INVALID`: the run input failed validation (a retired `binary` part is upgraded first when the kin uses `AgUiStreamInput`). Sent only by a module whose `output_format` is an `AgUiOutput` subclass, with `message` `invalid run input`, before `stream.error` `INPUT_VALIDATION_ERROR` and with no `RUN_STARTED` before it (source: `core/task_manager/module_runner.py` · `ModuleRunner.run`).
- `RUN_INTERRUPTED`: the platform cancelled the task (shutdown, timeout, a failed service, a dial-back give-up).

One terminal event per run: a `RUN_FINISHED`, `RUN_ERROR` or cancel arriving after the run closed is dropped.

When the top-level agno run completes, `AgnoStreamAdapter` closes what is still open before `RUN_FINISHED`: text and reasoning messages end, an unfinished tool call fails (`TOOL_CALL_RESULT {"error": "tool call did not complete before its run ended"}`), open subagents end. A module that drives `AgUiMixin` itself gets no such closing (source: `community/agno/agno_adapter.py` · `AgnoStreamAdapter`). A user stop closes them before its cancelled `RUN_FINISHED`: messages end, running tool calls get `{"error": "run cancelled"}`, running subagents end on `SUBAGENT_ERROR` `RUN_CANCELLED` (source: `mixins/agui_mixin.py` · `AgUiRunState.cancel`). After `RUN_ERROR` nothing is closed: per AG-UI 1.0 the front treats every open message, tool call and subagent as abandoned.

## Text and reasoning

| Protocol                                                                                           | Type              | Front usage                                                                                                                                                                                                                                                                                |
| -------------------------------------------------------------------------------------------------- | ----------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `agui_text_message_start` / `_content` / `_end`                                                    | TEXT_MESSAGE\_\*  | Append each `delta` to the bubble `messageId` (`name` labels a subagent's bubble)                                                                                                                                                                                                          |
| `agui_reasoning_start`, `agui_reasoning_message_start` / `_content` / `_end`, `agui_reasoning_end` | REASONING\_\*     | Collapsible "thinking" block                                                                                                                                                                                                                                                               |
| `agui_messages_snapshot`                                                                           | MESSAGES_SNAPSHOT | Not sent by the SDK itself. A module may send one with `HitlEvents.emit_messages_snapshot`, for example from `PauseInfo.new_messages`; built by `HitlEvents.agno_messages_to_agui`, it holds user, assistant and tool messages only, no activity message, so the front keeps its `sources` |

## Models

Every `TEXT_MESSAGE_START`, `REASONING_START` / `REASONING_MESSAGE_START` and `TOOL_CALL_START` names the LLM that produced it, in its `metadata` beside `digitalkin`; the client merges it onto the message or tool call it builds:

| Field            | Content                                                                                                                                                 | Example             |
| ---------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------- |
| `model`          | The model that answered: the proxy model group that served the LLM call, else the agent's configured model                                              | `claude-sonnet-4.5` |
| `requestedModel` | The model that was asked for. Sent **only** when the served group differs from it (a LiteLLM fallback), so its presence alone means a fallback happened | `claude-opus-4-5`   |

- `SafeLiteLLM` reads the served group from the LiteLLM proxy's response headers, once per LLM call: `x-litellm-model-group`, else the group of the deployment named by `x-litellm-model-id` (from the proxy's `/model/info`). The body's `model` is not used: on a stream the proxy restamps every chunk with the requested model, fallback or not (source: `community/litellm/registry.py` · `LiteLLMRegistry.served_route`; `community/agno/safe_litellm.py` · `SafeLiteLLM._served_model`).
- `AgnoStreamAdapter` keeps one model per agno run: the configured model from its `run_started`, replaced by the served model each LLM call reports. A sequence carries the model current when it opens, so a fallback on one round labels only what follows it; a team member's sequences carry its own run's model (source: `community/agno/agno_adapter.py` · `AgnoStreamAdapter._track_model`).
- A model that is not a `SafeLiteLLM` behind the proxy reports nothing: its sequences carry the configured model and never `requestedModel`.
- No model known: no `model` key.

## Tool calls

| Protocol                | Type             | Emitted when                                                                       | Front usage                                                                               |
| ----------------------- | ---------------- | ---------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------- |
| `agui_tool_call_start`  | TOOL_CALL_START  | A tool is invoked                                                                  | Add a tool card titled with `metadata.toolDisplayName` and `metadata.functionDisplayName` |
| `agui_tool_call_args`   | TOOL_CALL_ARGS   | Right after start, when the call has arguments; the whole args JSON in one `delta` | Show arguments                                                                            |
| `agui_tool_call_end`    | TOOL_CALL_END    | The tool finished, failed, or paused for input                                     | Stop the spinner                                                                          |
| `agui_tool_call_result` | TOOL_CALL_RESULT | The tool returned a non-empty result, **or failed** with `content = {"error": …}`  | Show the result; failure is also `tools.<id>.status = failed`                             |

AG-UI's `TOOL_CALL_RESULT` has no error flag, so read the state for the outcome rather than parsing `content`. A failed module tool's result is its own error JSON, sent as is (source: `mixins/agui_mixin.py` · `AgUiMixin._handle_tool_call_error`).

`toolCallName` stays the technical function name the LLM called (`services_manager`, `rag__search`, `ask_form`): the front dispatches frontend tools on it and the AG-UI client writes it into the message history. Show the labels instead; they ride in the event's `metadata`, beside `digitalkin`, and an absent label is not sent:

| Field                 | Content                                                                                                                                                                                                                                                                                                                                                                                                 | Example                                           |
| --------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------- |
| `toolDisplayName`     | The label of the toolkit owning the function: a module tool's registry setup name, a manager's or SDK toolkit's label; else the humanized function name                                                                                                                                                                                                                                                 | `Document search`, `Services Manager`, `Ask form` |
| `functionDisplayName` | The called function: the trigger's `display_name` (always set for a module tool, even with a single trigger), a manager action's label, the function's title, else its humanized name in a multi-function toolkit. Absent for a single-function toolkit without a title, a frontend tool, a team member's tool, or when the adapter has no toolkit map (`AgnoStreamAdapter()` built without `toolkits`) | `Search documents`, `Create`                      |

Both are also in the state entry `tools.<id>`, where an absent label is `null` (source: `community/agno/agno_adapter.py` · `AgnoStreamAdapter._tool_info`; `community/agno/toolkits/base.py` · `DkToolkit.display_labels`).

## Subagents

| Protocol                 | Type              | Front usage                                                                                                                |
| ------------------------ | ----------------- | -------------------------------------------------------------------------------------------------------------------------- |
| `agui_subagent_started`  | SUBAGENT_STARTED  | Open a group for `subagentRunId`                                                                                           |
| `agui_subagent_finished` | SUBAGENT_FINISHED | Mark it done; `outcome.type == "suspended"` means paused for a human and may continue under the same id on the resumed run |
| `agui_subagent_error`    | SUBAGENT_ERROR    | Mark it failed. Not terminal: the parent run continues                                                                     |

`AgnoStreamAdapter` closes every open subagent with `SUBAGENT_FINISHED` before `RUN_FINISHED`: with no outcome when the run completes, with `outcome.type == "suspended"` on a HITL pause (source: `community/agno/agno_adapter.py` · `AgnoStreamAdapter._close_subagents`).

## Human in the loop

1. `TOOL_CALL_START` / `ARGS` / `END` for the frontend tool, with no result.
1. `STATE_DELTA`: `tools.<id>.status = awaiting_input`, `run.status = completed`.
1. `RUN_FINISHED` with `outcome = {type: "success", pendingToolCallIds: [...]}` and the legacy `result = {status: "awaiting_tool_result", pending_tool_call_ids}`. In AG-UI 1.0 a run stopped on frontend tool calls is completed, not interrupted. The list is exactly the run's tool calls left without a `TOOL_CALL_RESULT`, in order: a `load_manager` call of the same run is resolved by the SDK and has its result.
1. The next input answers every pending call with a tool message keyed by `toolCallId`; no `resume[]`. A user message may follow them (the user answered in the chat instead of the widget): the model reads it right after the tool results. Several are read as one message, in order. The resumed run sends `RUN_STARTED` + a fresh `STATE_SNAPSHOT`, then continues. If it fails or is cut, the next turn still reads the answers.

## Sources

The sources the agent used travel as an AG-UI **activity**, not a custom event: in an AG-UI 1.x client they are messages with `role: "activity"` in the client's message list, survive message snapshots, and are stripped from `RunAgentInput`, so they never reach the LLM.

```json
{"type": "ACTIVITY_SNAPSHOT", "messageId": "sources-<uuid>[-<subagentRunId>]", "activityType": "sources",
 "replace": true, "subagentRunId": "…",
 "content": {"sources": [{"url": "https://docs.digitalkin.ai/pricing", "title": "Pricing – DigitalKin",
                          "description": "Pro plan is 49 €/month"}]}}
```

| Field                  | Rule                                                                                                                                                                                                                                    |
| ---------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `messageId`            | One activity message per owner and run: the agent, and each subagent (`-<subagentRunId>` suffix). A subagent's list never replaces its parent's                                                                                         |
| `content.sources`      | The **complete** list so far; each snapshot replaces the previous one (`replace` is always explicit `true`)                                                                                                                             |
| `url`                  | http/https only; deduplicated without the fragment (`https://a.io` and `https://a.io/#x` are one source). Always present                                                                                                                |
| `title`, `description` | Optional plain text (render as text, never HTML), cut to `DIGITALKIN_AGUI_MAX_SOURCE_TITLE_CHARS` (300) / `DIGITALKIN_AGUI_MAX_SOURCE_DESCRIPTION_CHARS` (1000) characters. A later citation of a known URL only fills fields it lacked |
| cap                    | `DIGITALKIN_AGUI_MAX_SOURCES` (50) per run, all owners counted; extra sources are dropped and logged by URL                                                                                                                             |
| `subagentRunId`        | Present when a subagent cited them                                                                                                                                                                                                      |

Ordering: an activity message is created where it arrives, so a run's sources precede its answer. **Attach them to the next assistant message of the same run with the same `subagentRunId`**, not the previous one.

Emitting is unchanged for code: model-native citations (agno `citations.urls`), `DkToolkit._cite(url, title=, description=)`, an agno `CustomEvent(name="source_citation", value={...})`, or `send_message(context, SourceCitationEvent(...))` from an `AgUiMixin` trigger. A remote tool module's sources are merged into the calling agent's list by `ModuleToolkit`. A source is dropped and logged, never failing the run, when it is invalid (not http/https), when no AG-UI run is open, or when it arrives after the run ended (source: `mixins/agui_mixin.py` · `AgUiRunState.cite`, `AgUiMixin._handle_custom`; `models/settings/agui.py` · `AgUiSettings`).

## Custom

AG-UI's extension point for application data is `CUSTOM` (`name` + `value`). DigitalKin ships every `CUSTOM` event under the `agui_custom` protocol; the front routes on `name` and ignores names it does not know.

```json
{"root": {"protocol": "agui_custom", "createdAt": "2026-09-29T10:14:03.512Z",
  "event": {"type": "CUSTOM", "name": "<event name>", "value": {…},
            "subagentRunId": "…", "metadata": {"digitalkin": {…}}}},
 "annotations": {}}
```

- A dict `value` is passed as-is; a pydantic `value` is sent as its JSON dump by field name, null fields included (`{"title": null}`). AG-UI fields are camelCase.
- `subagentRunId` is present whenever the event was produced inside a subagent run; group on it like text and tool events. `metadata.digitalkin` is present whenever the event carries metadata.
- Events relayed from tool modules keep their `metadata` and lose their own `subagentRunId`.
- Sources are not a custom event (see [Sources](#sources)); `source_citation` is accepted only as an input name and converted.

Source: `mixins/agui_mixin.py` · `AgUiMixin._handle_custom`, `AgUiMixin._authored`; `community/agno/module_toolkit.py` · `ModuleToolkit`.

### Mission title

`name: "mission_title"`, `value: {"title": "<title>" | null}`. Emitted at most once per mission, never updated afterwards (a manual rename is the back's business). The null inside `value` is kept (source: `mixins/agui_mixin.py` · `AgUiRunState.title`, `AgUiMixin.mission_title`; `models/settings/agui.py` · `AgUiSettings`).

- A trigger proposes the title by overriding `AgUiMixin.mission_title(context) -> str | None`. Without an override, no title task runs.
- The hook runs as a background task on each `RUN_STARTED` until the mission has a title. The `RUN_FINISHED` of a completed run waits for it; a HITL pause does not; `RUN_ERROR`, a user stop and the next `RUN_STARTED` cancel it. A title, or the final null, found after the run closed is neither emitted nor recorded.
- A None or empty result means "not enough context yet": nothing is emitted (the back shows the user prompt), the attempt is counted, and the next run tries again. The SDK emits the returned string as is: clean it (strip, length) in the hook.
- A hook that raises, returns a value that is not a string, or takes longer than `DIGITALKIN_AGUI_MISSION_TITLE_TIMEOUT` (15 s) is logged and counts as an empty result. The timeout bounds the hook only: the storage read and writes around it are not bounded, so `RUN_FINISHED` can wait longer.
- The run that reaches `DIGITALKIN_AGUI_MISSION_TITLE_ATTEMPTS` (3) empty results emits `{"title": null}`: no title will come, the back keeps its own default. The hook is not called again.
- Two tasks of one mission running at once can both title it: the storage has no atomic update.
- State lives in the SDK-owned `mission` storage collection (record `mission`, `MissionRecord`: `title`, `title_attempts`), mission-scoped and registered on every module by `ServicesConfig` (source: `models/services/storage.py` · `MissionRecord`; `services/services_config.py` · `ServicesConfig`).

## Events the SDK drops

`AgUiMixin` drops an event rather than emit an AG-UI event a 1.x client would reject. Each drop is logged with the event's identity and size, never its content (source: `mixins/agui_mixin.py` · `AgUiMixin`, `AgUiRunState`):

| Event                                                                                                  | Log                                                                                                                                     |
| ------------------------------------------------------------------------------------------------------ | --------------------------------------------------------------------------------------------------------------------------------------- |
| Any event whose required id (message, tool call, subagent run) is missing                              | `dropped <event> without id (subagent <id>, N bytes)`                                                                                   |
| `TOOL_CALL_START` without a tool name                                                                  | `dropped tool_call_started of tool call <id> without a tool name (N bytes)`                                                             |
| End, result or error of a tool call this run never opened                                              | `[VALIDATE AGUI-TOOL-NEVER-OPENED]`                                                                                                     |
| `subagentRunId` on `RUN_STARTED`, `RUN_FINISHED` or `RUN_ERROR` (the field is dropped, the event sent) | `[VALIDATE AGUI-RUN-UNATTRIBUTED]`                                                                                                      |
| A second terminal event of a closed run                                                                | `[VALIDATE AGUI-RUN-ONE-TERMINAL]` for `RUN_FINISHED`; `AG-UI run already closed` for an error or a cancel                              |
| `RUN_FINISHED` without a thread or run id; a cancel without them                                       | `[VALIDATE AGUI-RUN-FINISHED-ID]`; `[VALIDATE AGUI-CANCEL-NO-INVENTED-ID]`                                                              |
| A source over the per-run cap, with no run open, or after the run ended                                | `dropped source over the per-run cap: <url> …`; `Dropped source citation <url>: no AG-UI run open`; `[VALIDATE AGUI-SOURCES-AFTER-END]` |

## Attachments

AG-UI 1.0 retired the `binary` content part, and a message carrying one fails input validation. A kin whose input trigger is `digitalkin.community.agno.AgUiStreamInput` accepts it anyway: each `binary` part with a `url` or `data` becomes an `image`/`audio`/`video`/`document` part (by MIME prefix, as `@ag-ui/client` 1.x converts it) with `metadata.fileId` and `metadata.filename`; a part carrying only an `id` is dropped and logged (source: `community/agno/models.py` · `AgUiStreamInput`). The 1.0 shape to send:

```json
{ "type": "document",
  "source": { "type": "url", "value": "<url>", "mimeType": "application/pdf" },
  "metadata": { "fileId": "<file id>", "filename": "rapport.pdf" } }
```

The SDK fetches no file bytes. For an image part it passes a URL on to the model, resolves a platform file id to its URL through the filesystem service, and decodes inline base64 data up to `DIGITALKIN_AGUI_MAX_INLINE_B64_CHARS` (13,981,016 characters, about 10 MiB); a larger inline image is not passed to the model and is logged. Any other part reaches the agent as a marker line in the prompt (`[Attached file id=<file id> (mime=…, filename=…)]`, or `url=` without an id): the kin resolves the file itself (filesystem, RAG) (source: `community/agno/agui_content.py` · `AgUiContent.extract`, `AgUiContent.resolve_image`).

A front that also talks to SDK versions before 1.0.5 renders sources from both the legacy `CUSTOM source_citation` event and the `sources` activity ([changelog 1.0.5](https://digitalkin.com/dev/changelog/1.0.5/index.md)).

## Transport sentinels

| Protocol           | Meaning                                                                                                                   | Front usage                                                                                                                             |
| ------------------ | ------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------- |
| `stream.start`     | Stream opened (`task_id`, `mission_id`, `setup_id`, `started_at`)                                                         | —                                                                                                                                       |
| `stream.heartbeat` | Task alive but silent, with no AG-UI run open (setup, preload and slot wait included)                                     | Ignore                                                                                                                                  |
| `stream.error`     | `code`, `message`, `fatal` (always `true` from the SDK)                                                                   | Without a prior `RUN_ERROR`: treat as a run error                                                                                       |
| `stream.cancelled` | Task cancelled (`reason`: `signal_service_cancel`, `signal_service_stop`, `shutdown`, `timeout`, `grpc_service_error`, …) | Arrives after the cancelled `RUN_FINISHED` or the `RUN_ERROR RUN_INTERRUPTED`; alone for a cancel that landed before the module started |
| `stream.end`       | Always the last frame                                                                                                     | Close the stream                                                                                                                        |
| `stream.init`      | Dial-back handshake, before the query                                                                                     | Reply with the query                                                                                                                    |
| `stream.resume`    | Re-dial handshake                                                                                                         | Reply with the last `seq` received                                                                                                      |

See [Gateway protocol](https://digitalkin.com/dev/gateway_protocol/#the-stream-sentinel-namespace) for the sentinel rules and the `stream.error` codes.

## What the front sees per situation

| Situation                                                          | Frames                                                                                                                                                                                                                                       |
| ------------------------------------------------------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| A tool fails                                                       | `TOOL_CALL_END`, `TOOL_CALL_RESULT {"error"}`, delta `tools.<id>.status = failed`; the run continues                                                                                                                                         |
| A tool or the model runs long                                      | delta `run.heartbeatAt` every 30 s of silence                                                                                                                                                                                                |
| The agent reports an error                                         | delta `run.status = failed`, `RUN_ERROR`, `stream.end`                                                                                                                                                                                       |
| The module raises                                                  | the failure frame `{code: MODULE_FAILED, short_description, message, retryable}` (no `root`); if a run is open, delta `run.status = failed` + `run.error`, `RUN_ERROR code=MODULE_FAILED`; history and cost flushes; `stream.end`            |
| The user cancels                                                   | open messages, tool calls and subagents closed, delta `run.status = cancelled`, `RUN_FINISHED outcome.type = cancelled`, `stream.cancelled`, `stream.end`                                                                                    |
| The platform cancels (shutdown, timeout, dial-back give-up)        | delta `run.status = failed`, `RUN_ERROR code=RUN_INTERRUPTED metadata.retryable=true`, `stream.cancelled`, `stream.end`                                                                                                                      |
| A cancel lands before the module starts                            | `stream.cancelled` (`signal_service_cancel`), `stream.end`; no AG-UI frame                                                                                                                                                                   |
| Setup, access, preload or task-slot failure before the module runs | `stream.error` (`NOT_FOUND`, `SETUP_*`, `MODULE_RUNTIME_ERROR`, …), `stream.end`; no AG-UI frame                                                                                                                                             |
| Setup, preload or the task-slot wait runs long                     | `stream.heartbeat` every 30 s of silence                                                                                                                                                                                                     |
| No output for 300 s on the dial-back                               | `stream.error DIAL_BACK_IDLE_TIMEOUT`, `stream.end`; the task is cancelled, nothing follows                                                                                                                                                  |
| The module process dies                                            | the dial-back call fails with a gRPC transport error, no `stream.end`; a gateway `Stream` reader on another replica gets `stream.error STREAM_IDLE_TIMEOUT` after `DIGITALKIN_GATEWAY_STREAM_READ_IDLE_TIMEOUT_S` (300 s), then `stream.end` |
| Waiting on the human                                               | open subagents `SUBAGENT_FINISHED outcome=suspended`, `RUN_FINISHED outcome = {type: success, pendingToolCallIds}`                                                                                                                           |
| The run input is invalid                                           | `RUN_ERROR code=INPUT_INVALID` (no `RUN_STARTED`), `stream.error INPUT_VALIDATION_ERROR`, `stream.end`                                                                                                                                       |
