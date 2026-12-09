# Production validation checklist

Every behaviour-changing fix that still needs production confirmation carries a
`# TODO(validate): <ID> <what>` comment next to a `[VALIDATE <ID>]` log line.
Search the prod logs for `[VALIDATE <ID>]` to confirm each behaviour, then delete
the marker pair.

Paths are relative to `src/digitalkin/`; line numbers point at the log call.

| ID                             | Location                                                   | Behaviour validated
|--------------------------------|------------------------------------------------------------|---------------------
| AGUI-PENDING-TOOLS             | `community/agno/hitl.py:315`                               | A run stopped on frontend tool calls ends on `RUN_FINISHED` `success` + `pendingToolCallIds`; the front shows the widget, and its answer (tool messages only, no `resume[]`) resumes the run |
| AGUI-SUBAGENT-SUSPENDED        | `community/agno/agno_adapter.py:1065`                      | On a HITL pause, open subagents close with `outcome: suspended` before `RUN_FINISHED` |
| AGUI-TOOL-ERROR-ONE-WRAP       | `mixins/agui_mixin.py:1060`                                | A failed module tool's `TOOL_CALL_RESULT` is its own `{"error", "metadata"}` JSON, not JSON inside a JSON string; `tools/<id>/error` holds the plain error text |
| AGUI-USAGE-LATE                | `mixins/agui_mixin.py:261`                                 | A run's own LLM calls are in its `RUN_FINISHED` / `RUN_ERROR` `usage`: no `[VALIDATE AGUI-USAGE-LATE]` line, which only logs a call started before its run closed |
| CALIBRATION-SKIP-FALLBACK      | `community/agno/compaction.py:650`                         | A fallback model's token count never becomes a calibration sample; the next head-model response still calibrates |
| COMPACTION-MID-RUN-FOLD        | `community/agno/compaction.py:576`                         | A tool loop whose provider count passes the threshold folds the replayed history mid-run, at most once per history |
| COST-CACHE-WRITE               | `community/litellm/cost.py:356`                            | A prompt-cache write is billed once, at the cache-write price, and no longer also inside `chatbot_input` |
| COST-SERVED-MODEL              | `community/litellm/cost.py:203`                            | A fallback call is billed at the served model's price; an unpriced served model falls back to the requested price |
| DOTTED-INDEX                   | `utils/json_structure.py:110`                              | A `services_manager` path or map key with a dotted list index (`items.0.title`, Gemini) is stored and edited as `items[0].title`; patch/append/remove no longer refuse it as not found |
| ESCAPED-TEXT-REFUSED           | `utils/setup_content_validator.py:155`                     | A `services_manager` write whose text a model escaped twice (`\n`, `\u00e9` written out) is refused, and the model resends the plain text |
| FILE-HISTORY-SAVED             | `services/storage/grpc_storage.py:247`, `:338`             | A storage record whose payload holds an enum (`FileType`) or a `datetime`, such as the file history, is created and updated through `GrpcStorage` without `ValueError('Unexpected type')`, and reads back typed |
| GENERATE-AT                    | `community/agno/toolkits/registry/services/action.py:1137` | A `generate` section redone with the `at` of its `failed` entry lands at that index of the list, not after the later slices; redone neighbours keep their order |
| HITL-RESUME-USER-MESSAGE       | `community/agno/hitl.py:668`, `:675`                       | A user who answers in the chat instead of a widget is read by the model after the tool results (no `user message dropped` warning), and the message stays in the mission history |
| KEPT-REQUEST                   | `community/agno/db.py:486`                                 | A mission whose run was cut (timeout, cancel, crash), ended in error or was left paused still shows the user's request to the next run: `outline_chat_history` is not empty |
| LOAD-ONE-READ                  | `community/agno/toolkits/registry/services/action.py:415` | A `services_manager` load does one keyed `GetSetup` per page (no whole-configuration read) and asks the registry for a module's type once per 10 min per process |
| MODULE-INIT-FAILED-REDACT      | `modules/_base_module.py:783`                              | A `MODULE_INIT_FAILED` message is redacted; a `ToolError` raised in `initialize()` keeps its message and `retryable` hint and is logged without a traceback |
| NO-TIMEOUT-RESEND              | `community/agno/safe_litellm.py:880`                       | A model request cut by the proxy timeout (504 at 120 s) fails at once instead of being resent twice unchanged; transient failures resend once |
| PAGE-ESTIMATE                  | `community/agno/toolkits/registry/services/action.py:478`  | A text `load` page's "about N more pages" matches the pages read after it, even when the page ends early on a paragraph (was "about 2254 more pages") |
| REFUSAL-CLEAN-REASON           | `community/agno/toolkits/registry/base.py:405`             | A registry manager action refused by a validator answers `refused: <reason>` (field path kept), without pydantic's `Value error, ` framing |
| REGISTRY-PLAIN-CONFIG          | `services/registry/grpc_registry.py:148`                   | A setup's nested config reaches `SetupInfo.config` as plain dicts and lists, logged once per setup |
| RELAYED-NOT-RESULT             | `community/agno/module_toolkit.py:533`                     | A tool that streams its output or an error next to a custom event or activity snapshot (`custom_app_updated`, `sources`) reaches the agent with that output or error, not the relayed event |
| REQUEST-RELEASED-ON-SAVE       | `community/agno/db.py:386`                              | A completed run's save drops its kept `<run>:request` copy in the same write (no separate release read/write): the mission history holds the request once |
| RUN-ERROR-CODE-AGNO-PROVIDER   | `community/agno/agno_adapter.py:598`                       | A native agno model's failure reaches `RUN_ERROR` with the code its wording names (overflow, overload, rate limit, timeout, 400/403/404, outage); one naming no cause is `UNKNOWN`, without a retryable hint |
| RUN-ERROR-CODE-MODEL           | `community/agno/safe_litellm.py:379`                       | A litellm provider failure reaches `RUN_ERROR` as its `MODEL_*` code, with the model and provider text in `message` |
| RUN-ERROR-CODE-UNMAPPED        | `community/agno/agno_adapter.py:603`                       | No agno error type reaches `RUN_ERROR` / `SUBAGENT_ERROR` as `UNKNOWN`; any logged one gets its own `RunErrorCode` |
| SERVICE-WRITE-LOCK             | `community/agno/toolkits/registry/base.py:126`             | Two parallel `services_manager` writes on one service (patch/append/remove/update/generate) both land instead of the last one overwriting the other |
| SET-VERSION-LOCK               | `community/agno/toolkits/registry/services/action.py:1227` (logs as `SERVICE-WRITE-LOCK`, `base.py:122`) | A `set_version` issued during a write of the same service waits for it instead of landing between its read and its save |
| SET-VERSION-RECEIPT            | `community/agno/toolkits/registry/services/action.py:1233` | `services_manager` `set_version` answers a receipt (version, `content_chars`) instead of the activated version's whole configuration |
| SETUP-CLEAN-ON-CLASS           | `models/module/setup_types.py:91`                          | A module's runtime setup is a subclass of its setup class: its methods (tool-storage `check_write`), zero-arg `super()`, validators and two-level setup hierarchies work; filtered fields are absent; a validator or serializer left with no field is dropped with an INFO `Setup decorator ... dropped` line |
| SETUP-INT-ROUNDTRIP            | `services/setup/setup_strategy.py:58`                      | A setup's content read through the setup service has its whole numbers as int, not float (`1`, not `1.0`) |
| STAGED-RECEIPT                 | `community/agno/toolkits/registry/base.py:159`             | A `services_manager` write with `set_as_current=false` answers the version it cut (from the version history), and `set_version` on that id activates it |
| STORAGE-INT-ROUNDTRIP          | `services/storage/grpc_storage.py:148`                     | Whole numbers stored in a record payload read back as `int` (Struct holds doubles), not `1.0`; numbers above 2**53 stay float |
| STREAM-DROP-RETRY              | `community/agno/safe_litellm.py:817`                       | A stream the LiteLLM proxy drops before its first chunk (`MidStreamFallbackError`, `is_pre_first_chunk`) is resent once; after output it still fails |
| STREAM-ERROR-FRAME             | `community/agno/safe_litellm.py:809`                       | With the proxy's SSE keepalive on, a timeout (408, 504) or rejection (4xx but 429) error frame arriving under a 200 fails once instead of being resent; a 429 or 5xx frame is still resent once |
| STREAM-FRAME-BACKOFF           | `community/agno/safe_litellm.py:824`                       | A 429/5xx error frame before the first chunk is resent once, after `delay_between_retries` |
| STREAM-FRAME-SCHEMA            | `models/module/utility.py:255`                             | No `Malformed … frame kept unvalidated` warning: every `stream.*` sentinel and module failure frame from every peer validates against its model (an unknown `StreamErrorCode` would show here) |
| STREAM-REFUSAL-CLOSED          | `community/agno/safe_litellm.py:853`                       | A provider refusal in a stream is raised after the stream ends: no `Unclosed client session` after a `content_filter` |
| TASK-STATUS-MODULE-FAILED      | `core/task_manager/task_executor.py:92`                    | A task whose module failed (MODULE_FAILED) ends `failed`, not `completed`, in the task logs and the `Task done` line |
| TEXT-PAGE-FIT                  | `community/agno/toolkits/registry/services/action.py:466`  | A text `load` page longer as JSON than its budget (quotes, control characters, short tail the splitter returns whole) is cut to the budget on a word boundary |
| TOOL-ERROR-ONCE                | `community/agno/module_toolkit.py:453`                     | A failed tool's answer carries its error once, next to the metadata (`module_id`, `success`, `duration_ms`) |
| TOOL-ERROR-REDACT              | `modules/tool_error.py:52`                                 | Failure texts the agent receives (`MODULE_FAILED`, `MODULE_INIT_FAILED`, `ToolHttpClient` errors) carry no credential value, URL userinfo or URL query string; ordinary prose is unchanged |
| TOOL-FAILURE-ONE-LOG           | `community/agno/module_toolkit.py:77`                      | A failed tool call logs agno's one-line warning and no agno ERROR record or traceback |
| TOOL-FAILURE-TEXT              | `community/agno/module_toolkit.py:475`                     | A tool that raises reaches the calling agent as `[MODULE_FAILED] <message>` (plus the retry hint of a `ToolError`), not `No successful response received from module` |
| TOOL-HTTP-DNS-PIN              | `modules/tool_http.py:76`                                  | Guarded fetches connect to the vetted IP and TLS still verifies the hostname (SNI and certificate) |
| TOOL-HTTP-EMBEDDED-IPV4        | `modules/tool_http.py:429`                                 | NAT64, IPv4-compatible, IPv4-mapped and 6to4 hosts embedding a private IPv4 are refused; NAT64 to a public IPv4 still works |
| TOOL-HTTP-NO-COOKIES           | `modules/tool_http.py:303`                                 | A tool behind a service that sets cookies never sends one task's cookie on another task's call: the line only logs a `Set-Cookie` that was not stored |
| TOOL-HTTP-RAW-SIZE             | `modules/tool_http.py:387`                                 | Production servers answer an identity body to `Accept-Encoding: identity`: no `[VALIDATE TOOL-HTTP-RAW-SIZE]` line, which only logs an encoded-body refusal |
| TOOL-HTTP-REDIRECT-STRIP       | `modules/tool_http.py:332`                                 | Cross-origin redirect hops carry no `Authorization`/`Cookie`/`Proxy-Authorization`; 307/308 keep method and body |
| TOOL-HTTP-REQUEST-ERROR-MAP    | `modules/tool_http.py:538`                                 | Every httpx error reaches the agent as a `ToolError`; permanent ones (invalid URL, redirect loop, decoding, protocol) are not resent |
| TOOL-HTTP-RETRY-AFTER-DATE     | `modules/tool_http.py:479`                                 | A `Retry-After` given as an HTTP-date is waited for, bounded by `max_retry_wait_s` |
| TOOL-SCHEMA-PORTABLE           | `community/agno/safe_litellm.py:1038`, `:996`              | Tool definitions reach every provider: agno's `requires_confirmation`/`external_execution`/`approval_type` and the `discriminator` are dropped (logged at debug), `oneOf` is sent as `anyOf`; Mistral and Kimi kins answer without a fallback |
| TRIGGER-DEFAULT-ON             | `models/module/tool_reference.py:236`                      | A kin whose tool selection predates a trigger rename gets the renamed triggers on (logged with their names); a partial selection with current names is unchanged |
| WRITER-STREAM                  | `community/agno/toolkits/registry/services/action.py:1064` | `generate` sections stream (reasoning untouched): with the proxy's SSE keepalive on, no section 504 at 120 s even when `Slow model stream` shows a long first-chunk silence; no reasoning text in a section |

## Removing markers

Once an ID is validated, delete its `# TODO(validate)` comment and `[VALIDATE <ID>]`
log at every listed location and drop its row here. List what remains with:

```bash
rg -n "TODO\(validate\)|\[VALIDATE" src
```
