# Writing modules

Start from the [quick start](https://digitalkin.com/dev/#quick-start). The runtime path of a task is in [architecture.md](https://digitalkin.com/dev/architecture/index.md); every limit and refusal of the SDK is listed in [limits.md](https://digitalkin.com/dev/limits/index.md).

Public imports come from `digitalkin`: `ToolModule`, `ArchetypeModule`, `TriggerHandler`, `ModuleContext`, `ModuleStatus`, `ServicesConfig`, `GrpcCommunication` and the `M2M*` errors. `ToolError` and `ToolHttpClient` come from `digitalkin.modules`; `DataModel`, `DataTrigger`, `SetupModel` and `StreamFrame` from `digitalkin.models.module`. `BaseModule` (`digitalkin.modules._base_module`) is private; subclass one of the two public bases.

## Anatomy of a module

A module subclasses `ToolModule[Input, Output, Setup, Secret]` or `ArchetypeModule[...]`.

| Base              | Registry type | Difference                                                                                                     |
| ----------------- | ------------- | -------------------------------------------------------------------------------------------------------------- |
| `ToolModule`      | `TOOL_MODULE` | Called by agents or other modules. Every trigger needs a `display_name` ([Function labels](#function-labels)). |
| `ArchetypeModule` | `ARCHETYPE`   | Resolves the `ToolReference` fields of its setup into `context.tool_cache` before `initialize()`.              |

A module without one of these types (registry type `UNSPECIFIED`) cannot register: in remote mode `ModuleServer` raises `RuntimeError` at start (source: `grpc_servers/module_server.py` · `ModuleServer._init_and_register`).

| Class attribute              | Required     | Purpose                                                                                                                                                               | Source                                                                |
| ---------------------------- | ------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------- |
| `name`                       | yes          | Display name.                                                                                                                                                         |                                                                       |
| `description`                | remote mode  | Registry documentation. Empty (and no `metadata["description"]`): registration raises `ValueError "... must define a non-empty 'description' for registry indexing"`. | `modules/_base_module.py` · `BaseModule.build_registry_documentation` |
| `input_format`               | yes          | `DataModel` whose `root` is a union of input triggers.                                                                                                                |                                                                       |
| `output_format`              | yes          | `DataModel` whose `root` is a union of output triggers.                                                                                                               |                                                                       |
| `setup_format`               | yes          | `SetupModel` subclass.                                                                                                                                                |                                                                       |
| `secret_format`              | yes          | `BaseModel` describing the secret payload (schema only).                                                                                                              |                                                                       |
| `metadata`                   | yes          | `ClassVar[dict]`; `module_id` and `version` (default `"0.0.0"`) are read at registration.                                                                             | `grpc_servers/module_server.py` · `ModuleServer._init_and_register`   |
| `triggers_discoverer`        | yes          | `ModuleDiscoverer(packages=["triggers"])`.                                                                                                                            |                                                                       |
| `services_config_strategies` | no           | Per-service strategy overrides (see [Services](#services-and-strategies)).                                                                                            |                                                                       |
| `services_config_params`     | yes (`cost`) | Constructor kwargs per service. `cost` needs `{"config": {...}}`, even empty: without it every module construction raises `TypeError`.                                | `services/cost/default_cost.py` · `DefaultCost.__init__`              |

| Method                                                     | Required | Called                                                                           |
| ---------------------------------------------------------- | -------- | -------------------------------------------------------------------------------- |
| `async initialize(self, context, setup_data)`              | abstract | Once per task, before the first trigger. Build clients and agents here.          |
| `async cleanup(self)`                                      | abstract | On stop. No `context` argument; use `self.context`.                              |
| `async run_config_setup(self, context, config_setup_data)` | optional | During config setup; returns the setup to persist. Default returns it unchanged. |

`get_module_id()` returns `DIGITALKIN_MODULE_ID` when set, else `metadata["module_id"]`. In remote mode the server refuses to start (`RuntimeError`) when neither is set.

An archetype resolves each tool of its setup within 10 s (`DIGITALKIN_MODULE_TOOL_RESOLVE_TIMEOUT`); a tool past it is left out and logged (source: `models/module/tool_reference.py` · `ToolReference.resolve`).

## Triggers

A trigger handler serves one input `protocol`.

```python
@MyModule.register
class SearchTrigger(TriggerHandler):
    protocol = "search"
    description = "Web search."      # shown in registry documentation
    input_format = SearchIn          # the DataTrigger class, not the DataModel
    output_format = SearchOut

    async def handle(self, input_data: SearchIn, setup_data: MySetup, context: ModuleContext) -> None:
        ...
```

- `@MyModule.register` adds the class to the discoverer. `ModuleServicer.__init__` (built by `ModuleServer`) calls `MyModule.discover()` at startup.
- `discover()` imports every `*_trigger.py` file in `triggers_discoverer.packages` (default `file_pattern`).
- Dispatch reads `input.root.protocol`, then picks the handler whose `input_format` matches `isinstance(root, ...)`.
- `handle()` receives the trigger itself (`input.root`): read `input_data.text`, not `input_data.root.text`.
- Handlers are instantiated once per task with `Handler(context)`. A custom `__init__` takes `context` and calls `super().__init__(context)`.
- Built-in triggers `healthcheck_ping`, `healthcheck_services` and `healthcheck_status` are added to every module. They run the full task path, `initialize()` included.
- The registry of handlers is shared per process: serve one module class per process.

| Situation                                               | Result                                                                                                                           | Source                                                       |
| ------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------ |
| Trigger `protocol` not a `Literal`                      | `PydanticUserError` at `discover()`                                                                                              | `models/module/base_types.py` · `DataTrigger`                |
| Input that fails the input model, gateway path          | fatal `stream.error` `INPUT_VALIDATION_ERROR` before the module is loaded (plus `RUN_ERROR` `INPUT_INVALID` for an AG-UI module) | `core/task_manager/module_runner.py` · `ModuleRunner.run`    |
| Declared protocol whose trigger file was never imported | `MODULE_FAILED` "No handler for protocol 'x'"                                                                                    | `utils/package_discover.py` · `ModuleDiscoverer.get_trigger` |
| Unimportable trigger package                            | logged; its protocols have no handler                                                                                            | `utils/package_discover.py` · `ModuleDiscoverer`             |

A tool trigger that fails raises `ToolError("what failed and what to do", retryable=True|False)`. The calling agent gets `[MODULE_FAILED] <message>` and the retry hint, and the tool call is `failed`. A returned output is always a success, even one with an `error` field. Any other exception reaches the agent as `<Type>: <text>`. The SDK masks URL query strings and credential values in both, but write the `ToolError` message without them.

Call external APIs through `ToolHttpClient("Service", base_url=..., headers=...)`, created in `initialize` and closed (`aclose`) in `cleanup`. Every failure is a `ToolError`. Put credentials in `headers`, never in `params`. Set `ssrf_guard=True` when the URL comes from the user or the model.

| `ToolHttpClient` argument | Default    | Behaviour                                                                                                                                   | Source                                    |
| ------------------------- | ---------- | ------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------- |
| `retries`                 | 2          | 429 resent for any method; 502, 503, 504 and transport errors or timeouts only for idempotent methods; 500 never. `Retry-After` read first. | `modules/tool_http.py` · `ToolHttpClient` |
| `timeout_s`               | 30         | Per request.                                                                                                                                | `modules/tool_http.py` · `ToolHttpClient` |
| `max_bytes`               | 10 000 000 | A larger body stops the download.                                                                                                           | `modules/tool_http.py` · `ToolHttpClient` |
| `max_retry_wait_s`        | 30         | Longest wait between two attempts.                                                                                                          | `modules/tool_http.py` · `ToolHttpClient` |
| `max_redirects`           | 5          |                                                                                                                                             | `modules/tool_http.py` · `ToolHttpClient` |

`TriggerHandler` mixes in helpers: `add_cost`, `get_cost`, `log_info`/`log_debug`/..., file history (`load_file_history`, `append_files_history`) and the AG-UI `send_message`. It does not include `FilesystemMixin`: mix it in to use its `get_files`.

## Inputs and outputs

```python
class SearchIn(DataTrigger):
    protocol: Literal["search"] = "search"
    query: str

class MyInput(DataModel[SearchIn | ChatIn]):
    root: SearchIn | ChatIn = Field(discriminator="protocol")
```

`DataTrigger` carries `protocol` (a `Literal`) and `created_at`. `DataModel` carries `root` and `annotations: dict[str, str]`.

### Function labels

Each trigger of a tool module declares the label users see when an agent calls it, in English:

```python
class SearchIn(DataTrigger):
    display_name = "Search documents"
    protocol: Literal["search"] = "search"
    query: str
```

- Mandatory on `ToolModule`: defining a tool module whose `input_format` has a trigger without `display_name` raises `TypeError: <Module>: trigger(s) without display_name: <protocols>`. Only triggers with a `Literal` protocol are checked; SDK utility protocols (`healthcheck_*`) are exempt; `ArchetypeModule` is not checked (source: `modules/tool_module.py` · `ToolModule.__init_subclass__`).
- `display_name` is a plain class variable, without type annotation. It is published on the trigger's schema definition, never in `properties`, so the LLM never sees it.
- The tool's own label is its registry setup name. The front receives both as `metadata.toolDisplayName` / `metadata.functionDisplayName` on `TOOL_CALL_START` (see [agui_events.md](https://digitalkin.com/dev/agui_events/index.md)).
- Upgrading a tool repo to this SDK version: add `display_name` to every trigger of its input union, or the module fails at import.

Emit outputs with the context callback, as many times as needed:

```python
await context.callbacks.send_message(MyOutput(root=SearchOut(results=hits)))
```

Each call becomes one entry on the task's Redis stream. The SDK appends `stream.end` when the run returns.

For AG-UI frontends, call `await self.send_message(context, event)` on the handler instead. It takes a `digitalkin.models.events` event (`RunStartedEvent`, `RunContentEvent`, `ToolCallStartedEvent`, ...). It converts the event to `AgUiOutput` frames and manages run state. The wire contract is in [agui_events.md](https://digitalkin.com/dev/agui_events/index.md).

## Setup and secrets

`SetupModel` fields are filtered by `json_schema_extra`:

| Marker                    | In config-setup schema | In setup schema |
| ------------------------- | ---------------------- | --------------- |
| none                      | yes                    | yes             |
| `{"config": True}`        | yes                    | no              |
| `{"ui:widget": "hidden"}` | no                     | yes             |

```python
class MySetup(SetupModel):
    model_name: str = Field(default="gpt-4o", json_schema_extra={"config": True})
    temperature: float = 0.7
    system_prompt: str = Field(default="", json_schema_extra={"ui:widget": "hidden"})
```

`await MySetup.get_clean_model(config_fields=..., hidden_fields=..., force=False)` builds the filtered class. Both flags are keyword-only and required. A filtered field stays declared and optional, out of the JSON schema and out of `model_dump`. Without `force` the class is cached (64 entries, oldest evicted); `force=True` re-resolves dynamic fields and neither reads nor fills the cache (source: `models/module/setup_types.py` · `SetupModel.get_clean_model`).

Config setup runs `run_config_setup(context, config_setup_data)` once, before the setup is saved. Use it for one-off work such as indexing files; the module then initializes with the returned setup. A failure there is sent as code `INTERNAL` (source: `modules/_base_module.py` · `BaseModule.start_config_setup`).

The setup service checks setup content before it stores it (control characters, NaN, `output_format_spec` length, documentation length, the schema's bounds): the list is in [limits.md](https://digitalkin.com/dev/limits/index.md).

Secrets are not injected. Read them on demand with `await context.secret.get_secret()`.

| Mode   | Answer                                                                                                                                                                                                                                                                                                             | Refusal                                                                                                                                                                                                         | Source                                                     |
| ------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------- |
| Remote | `UserProfileService.GetSetupSecret` for the current setup and mission: the service's object as it comes (one string per bound key, `{}` when the setup declares no key, an unbound optional key absent; the SDK does not check the shape). `None` when the service answers `NOT_FOUND` (unknown setup or mission). | A required key the user has not bound (`FAILED_PRECONDITION`) raises `SecretServiceError` carrying the service's details; `PERMISSION_DENIED` raises `PermissionDeniedError`.                                   | `services/secret/grpc_secret.py` · `GrpcSecret.get_secret` |
| Local  | What `DefaultSecret.add_secret` stored for this setup id; `None` before any `add_secret`. The store lives in the strategy instance and starts empty.                                                                                                                                                               | `add_secret` accepts only a flat dict of strings: a number, a bool, `None`, a list, a nested object or a non-string key raises `ValueError` (store `"5432"`, not `5432`). `SecretServiceError` is never raised. | `services/secret/default_secret.py` · `DefaultSecret`      |

`await context.user_profile.get_user_profile()` returns `None` when the mission has no user profile.

## ModuleContext

| Attribute             | Content                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| --------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `communication`       | Module-to-module calls (`call_module`) and schema reads (`get_module_schemas`, `get_module_config_schema`).                                                                                                                                                                                                                                                                                                                                                                                                                        |
| `cost`                | Cost reporting (`add`). Prices are the `CostConfig` entries of `services_config_params["cost"]["config"]`, keyed by config name; an unknown name raises `CostServiceError`. On Horizon `get_cost_config` and `set_cost_config` raise `ServerError` (the backend answers `UNIMPLEMENTED`). `set_limits` is fed from the input's `cost_limits`; `check_limit` only computes and the SDK never calls it: a module that wants a limit enforced calls it before spending. Past a limit `add` still records the cost and logs a warning. |
| `filesystem`          | File storage.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| `graph`               | `KnowledgeGraph` over the graph strategy (`GrpcGraph` remote, `DefaultGraph` local); the strategy itself is `context.graph.port`. See [Knowledge graph](#knowledge-graph).                                                                                                                                                                                                                                                                                                                                                         |
| `identity`            | Identity strategy; `DefaultIdentity` in both modes.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| `knowledge`           | The user's connected documents (`search`) and MCP connections (`get_connection_tools`, `call_connection_tool`). Always set; on a deployment whose Service Provider has no ContextService its calls raise `KnowledgeServiceError`.                                                                                                                                                                                                                                                                                                  |
| `registry`            | Module and setup discovery (`discover_by_id`).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| `secret`              | `get_secret()` for the current setup (see [Setup and secrets](#setup-and-secrets)).                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| `storage`             | Typed record storage; collections declared in `services_config_params["storage"]["config"]`. See [Storage scopes and listing](#storage-scopes-and-listing).                                                                                                                                                                                                                                                                                                                                                                        |
| `user_profile`        | User profile access; `get_user_profile()` is `None` for a mission without profile.                                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| `setup`               | Setup service, shared from the servicer; may be `None`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| `task_manager`        | Signal transport for the task; may be `None`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| `session`             | `job_id`, `mission_id`, `setup_id`, `setup_version_id` (all four mandatory, `ValueError` otherwise) and `timezone` (`DIGITALKIN_MODULE_TIMEZONE`, default `Europe/Paris`); `current_ids()` for log `extra`.                                                                                                                                                                                                                                                                                                                        |
| `callbacks`           | `send_message` (outputs) and `logger`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| `metadata`, `helpers` | Free namespaces.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| `state`               | Per-task scratch namespace.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| `shared`              | Dict shared by all module instances of the server. `SendSignal` invalidate `SHARED` or `ALL`, and server stop, swap it for a fresh dict; running tasks keep the old one.                                                                                                                                                                                                                                                                                                                                                           |
| `tool_cache`          | Resolved tools (archetypes). See also `context.resolve_tool(setup_id)` and `context.create_openai_style_tools(setup_id)` (tool cache only, no registry fallback).                                                                                                                                                                                                                                                                                                                                                                  |
| `request_metadata`    | Incoming gRPC headers.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| `agui_run`            | AG-UI run state, set by the AG-UI mixin.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |

Sources: `models/module/module_context.py` · `ModuleContext`, `Session`; `grpc_servers/module_server.py` · `ModuleServer._invalidate_shared`; `services/cost/cost_strategy.py` · `CostStrategy`.

## Services and strategies

`ServicesConfig` picks one implementation per service from the services mode.

| Service         | Local                  | Remote              |
| --------------- | ---------------------- | ------------------- |
| `storage`       | `DefaultStorage`       | `GrpcStorage`       |
| `cost`          | `DefaultCost`          | `GrpcCost`          |
| `registry`      | `DefaultRegistry`      | `GrpcRegistry`      |
| `filesystem`    | `DefaultFilesystem`    | `GrpcFilesystem`    |
| `graph`         | `DefaultGraph`         | `GrpcGraph`         |
| `identity`      | `DefaultIdentity`      | `DefaultIdentity`   |
| `knowledge`     | `DefaultKnowledge`     | `GrpcKnowledge`     |
| `communication` | `DefaultCommunication` | `GrpcCommunication` |
| `user_profile`  | `DefaultUserProfile`   | `GrpcUserProfile`   |
| `secret`        | `DefaultSecret`        | `GrpcSecret`        |

`setup` (chosen by `ModuleServicer`: `GrpcSetup` remote, `DefaultSetup` local) and `task_manager` live outside `ServicesConfig`.

The local strategies are deprecated

`DefaultStorage`, `DefaultCost`, `DefaultFilesystem`, `DefaultRegistry`, `DefaultCommunication`, `DefaultUserProfile`, `DefaultSecret` and `DefaultSetup` raise a `DeprecationWarning` (PEP 702) when built or subclassed, and are no longer kept equal to the services: their known gaps are listed in [Limits](https://digitalkin.com/dev/limits/#local-vs-remote). Use the `Grpc*` strategy, or `SERVICE_MODE=remote`, the default, which builds none of them. `DefaultGraph`, the local graph engine kept aligned on the graph service, and `DefaultIdentity`, used in both modes, are not deprecated. `ServicesConfig()` built without a mode still defaults to local (source: `services/services_config.py` · `ServicesConfig`; `grpc_servers/module_servicer.py` · `ModuleServicer.__init__`).

What `services_config_params` must or may hold:

| Service      | Entry                                   | Rule                                                                                                                                                                                   | Source                                                                                                                                                             |
| ------------ | --------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `cost`       | `{"config": {name: CostConfig}}`        | Required, even `{}`: `DefaultCost` and `GrpcCost` take a required `config`, so module construction raises `TypeError` without it.                                                      | `services/cost/default_cost.py` · `DefaultCost.__init__`; `services/cost/grpc_cost.py` · `GrpcCost.__init__`                                                       |
| `storage`    | `{"config": {collection: Model}}`       | Optional. The SDK always registers the `mission` collection (`MissionRecord`); a module's own `mission` entry wins. A store in an unregistered collection raises `ValueError`.         | `services/services_config.py` · `ServicesConfig.__init__`; `services/storage/storage_strategy.py` · `StorageStrategy._validate_data`                               |
| `filesystem` | `{"config": {"metadata_model": Model}}` | Remote only (`GrpcFilesystem`); `FileUploadMetadata` applies otherwise. `DefaultFilesystem` takes no `config`: declaring it in local mode makes module construction raise `TypeError`. | `services/filesystem/filesystem_strategy.py` · `FilesystemStrategy._validate_metadata`; `services/filesystem/default_filesystem.py` · `DefaultFilesystem.__init__` |
| any remote   | `client_config`                         | Taken from `CLIENT_CHANNEL_*` unless given. `secret` reuses the `user_profile` params when it has none.                                                                                | `services/services_config.py` · `ServicesConfig.init_strategy`                                                                                                     |

```python
from digitalkin.services.services_models import ServicesStrategy

class MyModule(ToolModule[...]):
    services_config_strategies: ClassVar[dict[str, ServicesStrategy | None]] = {
        "storage": ServicesStrategy(local=MyStorage, remote=GrpcStorage),
    }
    services_config_params: ClassVar[dict[str, Any]] = {
        "storage": {"config": {"notes": NoteRecord}},   # collection name -> model
        "cost": {"config": {}},
    }
```

Strategy lifetime: one instance per module instance, except `registry` and `communication` (one per `ServicesConfig`). Local strategies start empty: `DefaultSecret`, `DefaultUserProfile` and `DefaultCost` keep their data in memory, `DefaultFilesystem` writes to a new temporary directory per instance and never removes it; `DefaultStorage` keeps JSON files in the working directory (source: `services/services_config.py` · `ServicesConfig`; `services/filesystem/default_filesystem.py` · `DefaultFilesystem`; `services/storage/default_storage.py` · `DefaultStorage`).

`DefaultRegistry` starts empty, as the registry does before a module is provisioned: seed it with `add_module(ModuleInfo(...))` and `add_setup(SetupInfo(...))`. Its `register` only updates a module it holds (`None` otherwise), keeps that row's type, name and tags, and raises `RegistryServiceError` for what the registry refuses: an `UNSPECIFIED` type, a missing schema of the seven, an empty address or version, a port outside 1-65535. `GrpcRegistry.register` raises `ValueError` for an `UNSPECIFIED` type before any call (source: `services/registry/default_registry.py` · `DefaultRegistry.register`; `services/registry/grpc_registry.py` · `GrpcRegistry.register`).

Every remote strategy calls the services provider through `exec_grpc_query`:

| What                 | Default                                                          | Setting                                                                   | Past it                                                                  | Source                                                                            |
| -------------------- | ---------------------------------------------------------------- | ------------------------------------------------------------------------- | ------------------------------------------------------------------------ | --------------------------------------------------------------------------------- |
| Deadline per attempt | 30 s                                                             | `CLIENT_TIMEOUT`                                                          | `DEADLINE_EXCEEDED`, retried                                             | `models/settings/client/client.py` · `ClientSettings`                             |
| Retries              | 2 (3 attempts) on `UNAVAILABLE`, `INTERNAL`, `DEADLINE_EXCEEDED` | `CLIENT_MAX_RETRIES`                                                      | `TransientServerError`                                                   | `grpc_servers/utils/grpc_client_wrapper.py` · `GrpcClientWrapper.exec_grpc_query` |
| Backoff              | 50 ms × 2^i                                                      | `CLIENT_BACKOFF_BASE_MS`                                                  |                                                                          | `models/settings/client/client.py` · `ClientSettings`                             |
| Breaker per service  | opens after 5 failures, half-open after 30 s                     | `CLIENT_CIRCUIT_BREAKER_FAIL_MAX`, `CLIENT_CIRCUIT_BREAKER_RESET_TIMEOUT` | `TransientServerError`, no call sent                                     | `models/settings/client/circuit_breaker.py` · `CircuitBreakerSettings`            |
| Final status         |                                                                  |                                                                           | `PERMISSION_DENIED` → `PermissionDeniedError`; any other → `ServerError` | `grpc_servers/utils/grpc_client_wrapper.py` · `GrpcClientWrapper.exec_grpc_query` |

`GrpcSecret` and `GrpcUserProfile` share one breaker (`UserProfileService`).

### Storage scopes and listing

Every `context.storage` call takes a `context` (`Context` from `digitalkin.models.services.services`):

| Context                        | Use                                                                                                                                                                                                                                                                                       | Source                                                                                                               |
| ------------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------- |
| `MISSIONS` (default)           | Read and write the task's mission records.                                                                                                                                                                                                                                                | `services/storage/storage_strategy.py` · `StorageStrategy`                                                           |
| `SETUP`                        | Read and write the setup's records. A chat mission cannot create a `SETUP` record nor remove a `SETUP` collection (`PermissionDeniedError`); the other service rules are in the `StorageStrategy` docstring. Locally one file per setup version, shared by every mission of that version. | `services/storage/storage_strategy.py` · `StorageStrategy`; `services/storage/default_storage.py` · `DefaultStorage` |
| `USERS`                        | Listing only. Remotely the kind is sent as is and the service lists the records the caller may read across owners; locally a write raises `PermissionDeniedError` and a listing is always empty.                                                                                          | `services/storage/default_storage.py` · `DefaultStorage._store`                                                      |
| `ORGANIZATIONS`, `UNSPECIFIED` | Raise `ValueError` before any call: the service has no such scope.                                                                                                                                                                                                                        | `services/storage/storage_strategy.py` · `StorageStrategy._resolve_context`                                          |

`store()` creates the record or replaces the one already under that key, as the service does. The storage service caps the records per collection and per mission and owner (a service setting the SDK does not check): a `store`, replace included, and an `upsert` that creates count against it, and past it the call raises `StorageServiceError` (gRPC `RESOURCE_EXHAUSTED`). Rewrite an existing record with `update` or `upsert`, and keep one record per mission rather than one per task (source: `services/storage/storage_strategy.py` · `StorageStrategy.store`).

`list()` returns one page: `limit` defaults to 20 and is capped at 100 with a warning. Records the client cannot read (a schema the module no longer accepts) are left out of the page and logged. So a short page does not mean the collection is exhausted: read a whole collection with `list_page`, which returns the records and the offset of the next page, `None` after the last one:

```python
offset: int | None = 0
while offset is not None:
    records, offset = await context.storage.list_page("notes", limit=100, offset=offset)
```

`creation_date` and `update_date` are UTC-aware in both modes. A whole number in record data comes back as `int` below 2\*\*53 in magnitude, as `float` otherwise. Remotely `remove` returns `False` on any failure but `PERMISSION_DENIED` (a timeout, an open circuit), it does not raise. Locally, a record this instance cannot load stays in the file across saves, and a file that holds no list of records is moved aside to `<file>.<timestamp>.bak` before the storage starts empty (source: `services/storage/grpc_storage.py` · `GrpcStorage._remove`; `services/storage/default_storage.py` · `DefaultStorage`).

Files page the same way: `context.filesystem.get_files` (and `FilesystemMixin.get_files`) answers one page of at most 100 files, the mixin logging a warning when the service counts more. Read every match, one page in memory at a time, with `iter_files`:

```python
async for record in context.filesystem.iter_files(FileFilter(content_type_prefix="image/")):
    ...
```

## Knowledge graph

`context.graph` is a `KnowledgeGraph`: graphs addressed by scope, patches, queries, ontologies and rules. The client, its scopes and its refusals are in [knowledge_graph.md](https://digitalkin.com/dev/knowledge_graph/index.md). Agents reach it through `GraphTools` ([Agno integration](#agno-integration)).

## Dynamic and conditional schemas

`json_schema_extra` is evaluated at import time. Use `Dynamic` when the allowed values are only known at runtime.

```python
from typing import Annotated
from digitalkin.utils import Dynamic

async def fetch_models() -> list[str]:
    return await my_api.list_models()

class AgentSetup(SetupModel):
    model_name: Annotated[str, Dynamic(enum=fetch_models)] = Field(
        default="gpt-4o", json_schema_extra={"config": True, "ui:widget": "select"},
    )
```

- A fetcher is a zero-argument sync or async callable (`Fetcher`). `Dynamic` is an alias of `DynamicField`.
- `get_clean_model(..., force=True)` runs the fetchers into `json_schema_extra`. The SDK does this when serving the setup schemas, without a time bound: a fetcher that hangs blocks the schema request. Bound slow fetchers yourself.
- Fetchers in nested models are resolved too: direct, optional, `list`, `dict`, `set`, `tuple` and unions.
- `DynamicSchemaResolver` exposes static methods: `get_dynamic_metadata`, `has_dynamic`, `get_fetchers`, `resolve`, `resolve_safe`.
- `resolve(fetchers)` runs the fetchers in parallel and raises the first fetcher exception unchanged; the other fetchers are not cancelled. It has no timeout: wrap it in `asyncio.timeout(...)`.
- `resolve_safe(fetchers, *, budget=None)` never raises. It returns a `ResolveResult` with `values`, `errors`, `success`, `partial` and `get(key, default)`. With `budget` (seconds) the fetchers still running are cancelled and recorded as `TimeoutError` in `errors`.

Sources: `utils/dynamic_schema.py` · `DynamicSchemaResolver`; `models/module/setup_types.py` · `SetupModel.get_clean_model`. Details: [api/dynamic_schema.md](https://digitalkin.com/dev/api/dynamic_schema/index.md).

`Conditional(trigger="mode", show_when="advanced")` in `Annotated` metadata, with `ConditionalSchemaMixin` as a base, emits JSON Schema `if`/`then` clauses so react-jsonschema-form shows the field only when the trigger matches. `required_when_shown` defaults to `True` (source: `utils/conditional_schema.py` · `ConditionalField`).

## Module-to-module calls

`context.communication.call_module(...)` opens a gateway stream to another module and yields its outputs. It runs inside a task (it needs the parent task id) and asks the backend's `AssociateTask` for the child task id.

```python
from digitalkin import M2MAtCapacityError, M2MCallTimeout, M2MTargetUnavailable
from digitalkin.models.module import StreamErrorOutput, StreamFrame

target = await context.registry.discover_by_id("modules:search")
try:
    async for out in context.communication.call_module(
        module_address=target.address,
        module_port=target.port,
        input_data={"root": {"protocol": "search", "query": q}},
        setup_id=tool_setup_id,
        mission_id=context.session.mission_id,
    ):
        if isinstance(err := StreamFrame.classify(out), StreamErrorOutput):
            code, message = err.code, err.message
            break
        ...  # out is a google.protobuf Struct
except (M2MAtCapacityError, M2MTargetUnavailable, M2MCallTimeout):
    ...
```

| Error                                 | Meaning                                                                                                                                                                                                                                           |
| ------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `M2MAtCapacityError`                  | No outbound call slot freed in time.                                                                                                                                                                                                              |
| `M2MTargetUnavailable`                | The target's circuit breaker is open, or half-open with its probe in flight.                                                                                                                                                                      |
| `M2MCallTimeout`                      | No output from the target within the call timeout; the target task is cancelled.                                                                                                                                                                  |
| `RuntimeError`                        | No call registry (a bare `GrpcCommunication` outside `ModuleServer`), no backend config, no running parent task, an empty or foreign `AssociateTask` answer, a `StartStream` not accepted, a cut dial-back not resumed in time, or a call reaped. |
| `TransientServerError`, `ServerError` | The `AssociateTask` call failed; no call started.                                                                                                                                                                                                 |

| Limit                                 | Default                   | Setting                                                                               | Source                                              |
| ------------------------------------- | ------------------------- | ------------------------------------------------------------------------------------- | --------------------------------------------------- |
| Concurrent outbound calls per process | 200, wait 30 s for a slot | `DIGITALKIN_M2M_CALL_MAX_CONCURRENT`, `DIGITALKIN_M2M_CALL_ACQUIRE_TIMEOUT_S`         | `models/settings/gateway.py` · `GatewayM2MSettings` |
| Breaker per target                    | 5 failures, 30 s open     | `DIGITALKIN_M2M_CALL_BREAKER_FAIL_MAX`, `DIGITALKIN_M2M_CALL_BREAKER_RESET_TIMEOUT_S` | `models/settings/gateway.py` · `GatewayM2MSettings` |
| `AssociateTask` deadline              | 5 s                       | `DIGITALKIN_M2M_CALL_ASSOCIATE_TIMEOUT_S`                                             | `models/settings/gateway.py` · `GatewayM2MSettings` |
| Wait per output (and `StartStream`)   | 120 s                     | `DIGITALKIN_M2M_CALL_TIMEOUT_S`                                                       | `models/settings/gateway.py` · `GatewayM2MSettings` |
| Lease without a read                  | 300 s                     | `DIGITALKIN_M2M_CALL_TTL_S`                                                           | `models/settings/gateway.py` · `GatewayM2MSettings` |
| Resume window of a cut dial-back      | 10 s                      | `DIGITALKIN_M2M_CALL_RESUME_GRACE_S`                                                  | `models/settings/gateway.py` · `GatewayM2MSettings` |
| Output queue                          | 1024 items                | `DIGITALKIN_M2M_CALL_QUEUE_MAXSIZE`                                                   | `models/settings/gateway.py` · `GatewayM2MSettings` |

`stream.start` and heartbeats are filtered. `stream.end` is yielded, then iteration stops; a fatal `stream.error` is yielded and ends it too (source: `services/communication/grpc_communication.py` · `GrpcCommunication.call_module`). In local mode `DefaultCommunication.call_module` yields nothing.

`get_module_schemas` and `get_module_config_schema` read another module's schemas directly: each RPC is bounded by `CLIENT_TIMEOUT` (30 s), sent once, outside the breaker, and a failure raises `grpc.aio.AioRpcError` (source: `services/communication/grpc_communication.py` · `GrpcCommunication.get_module_schemas`).

## Agno integration

Install `digitalkin[agno]` (it also brings `litellm[proxy]` and `semantic-text-splitter`): Agno is not a core dependency, and `digitalkin.community.agno` (with `module_toolkit` and `toolkits`) requires it at import.

| Component                                                                                                                             | Role                                                                                                                     |
| ------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------ |
| `AgnoStreamAdapter`                                                                                                                   | Converts Agno stream events to `digitalkin.models.events`. One adapter per stream.                                       |
| `AgnoHitlRunner`                                                                                                                      | Runs an agent, persists a paused run in `PausedRunStore` and resumes it on the tool result.                              |
| `AguiTools.make_tools_factory(base_tools)`                                                                                            | Agno `tools=` factory adding the run's AG-UI frontend tools as external functions.                                       |
| `AgUiStreamInput`                                                                                                                     | `agui_stream` input trigger for AG-UI 1.0 `RunAgentInput`; upgrades legacy `binary` parts to media parts.                |
| `ModuleToolkit(context, tool_module_info, timeout_seconds=3600, allowed_tools=None)`                                                  | Exposes a resolved tool module as Agno tools. A failure or a timeout raises `ToolCallError` carrying the error envelope. |
| `DkToolkit`                                                                                                                           | Base toolkit with a fixed result envelope and optional AG-UI notifications.                                              |
| `DefaultToolkits.build(context, session_id=None, *, tools=None, chat_history=True, knowledge=False, graph=False, graph_options=None)` | See below; `tools` is a list the defaults are appended to.                                                               |
| `StorageDb(context.storage)` (`digitalkin.community.agno.db`)                                                                         | Agno db over the module's storage: needs `AGNO_STORAGE_CONFIG` in the storage config.                                    |

`DefaultToolkits.build` returns, in order: `ChatHistoryTools` (unless `chat_history=False`), `UserProfileTools` (when `context.user_profile` is set), `KnowledgeTools` (when `knowledge=True`: one tool, `search_knowledge_base`), the registry managers `ToolsManager`, `ServicesManager` and `KinsManager` (when `context.setup` is set), `GraphTools` (when `graph=True`; options in `graph_options`) and `LoadManager`, always last. `GraphTools` exposes ten knowledge-graph tools over `context.graph`: `describe`, `search`, `edit`, `validate`, `inspect`, `import_graph`, `export_graph`, `schema`, `define_rules` and `drop_graph` (source: `community/agno/toolkits/defaults.py` · `DefaultToolkits.build`; `community/agno/toolkits/graph/kit.py` · `GraphTools`).

Typical AG-UI trigger:

```python
from agno.agent import Agent
from digitalkin.community.agno import HITL_STORAGE_CONFIG, AgnoHitlRunner, AguiTools, AgUiStreamInput
from digitalkin.community.agno.db import AGNO_STORAGE_CONFIG, StorageDb
from digitalkin.community.agno.toolkits import DefaultToolkits
from digitalkin.models.module.ag_ui import AgUiOutput

# on the module class:
#     services_config_params = {"storage": {"config": {**AGNO_STORAGE_CONFIG, **HITL_STORAGE_CONFIG}},
#                               "cost": {"config": {}}}

class ChatTrigger(TriggerHandler):
    protocol = "agui_stream"
    input_format = AgUiStreamInput
    output_format = AgUiOutput

    async def handle(self, input_data: AgUiStreamInput, setup_data: MySetup, context: ModuleContext) -> None:
        tools = DefaultToolkits.build(context, session_id=input_data.thread_id)
        agent = Agent(model=..., db=StorageDb(context.storage), tools=AguiTools.make_tools_factory(tools),
                      cache_callables=False)
        DefaultToolkits.bind_host(tools, agent)
        runner = AgnoHitlRunner(agent=agent, storage=context.storage)
        await runner.handle_agui_input(input_data, send=lambda e: self.send_message(context, e), context=context)
```

`handle_agui_input` picks one of:

| Input                                                             | Result                                                                    | Source                                                         |
| ----------------------------------------------------------------- | ------------------------------------------------------------------------- | -------------------------------------------------------------- |
| Tool results for every pending call of a paused run               | The run resumes.                                                          | `community/agno/hitl.py` · `AgnoHitlRunner.try_resume`         |
| Results for some pending calls only                               | `RUN_STARTED` then `RUN_ERROR` `TOOL_RESULTS_PARTIAL`; the pause is kept. | `community/agno/hitl.py` · `AgnoHitlRunner.try_resume`         |
| A new user message without tool result                            | The stale pause is dropped; a fresh run starts.                           | `community/agno/hitl.py` · `AgnoHitlRunner.try_resume`         |
| No user message                                                   | Nothing runs.                                                             | `community/agno/hitl.py` · `AgnoHitlRunner.handle_agui_input`  |
| 100 consecutive in-process tool loads (`load_manager`) in one run | `RUN_ERROR` `AUTO_CONTINUE_LIMIT`.                                        | `community/agno/hitl.py` · `AgnoHitlRunner.MAX_AUTO_CONTINUES` |

To name the mission, override `mission_title(self, context) -> str | None` on the trigger: return None while the conversation says too little, the SDK retries on the next run and emits a null title once the attempts run out (3 runs, `DIGITALKIN_AGUI_MISSION_TITLE_ATTEMPTS`; 15 s each, `DIGITALKIN_AGUI_MISSION_TITLE_TIMEOUT`; [agui_events.md#mission-title](https://digitalkin.com/dev/agui_events/#mission-title)). No storage declaration is needed. `PausedRunStore` needs a storage collection: add `HITL_STORAGE_CONFIG` to `services_config_params["storage"]["config"]`.

### Memory

The SDK sets no Agno history option on an agent. Agno's own defaults: no history in the context (`add_history_to_context=False`); with it on and no window set, the last 3 runs; `store_history_messages=False`; no tool-call filter (Agno `Agent.__init__`).

With history on and without compaction:

| Setting                       | Value                              | Why                                                                                                                 |
| ----------------------------- | ---------------------------------- | ------------------------------------------------------------------------------------------------------------------- |
| `db`                          | A persistent Agno db (`StorageDb`) | History, HITL resume and `ChatHistoryTools` read the session from it.                                               |
| `num_history_runs`            | Small, e.g. 3                      | Every message in the window is resent each turn.                                                                    |
| `store_history_messages`      | `False`                            | `True` re-embeds history in each stored run: storage grows quadratically with the conversation instead of linearly. |
| `max_tool_calls_from_history` | e.g. 3                             | Old tool results are large and rarely useful.                                                                       |

With compaction (a `HistoryCompactor` passed to `SafeLiteLLM(compactor=...)`), pass `**HistoryCompactor.history_kwargs()` instead: `num_history_messages=None`, `num_history_runs=10_000`, `max_tool_calls_from_history=None`, session summaries off. The token threshold is then the only limit; a run window or a tool-call filter would starve the compactor (source: `community/agno/compaction.py` · `HistoryCompactor.history_kwargs`).

| Compaction                      | Default                                                                     | Setting                                  | Source                                                        |
| ------------------------------- | --------------------------------------------------------------------------- | ---------------------------------------- | ------------------------------------------------------------- |
| On / off                        | on; off makes `HistoryCompactor.for_model` return `None`                    | `DIGITALKIN_COMPACTION_ENABLED`          | `community/agno/compaction.py` · `CompactionSettings`         |
| Threshold                       | (context window − max output) × ratio; 200 000 tokens for an unknown window |                                          | `community/agno/compaction.py` · `HistoryCompactor.threshold` |
| Ratio                           | 0.9, or the setup's `ContextSize` (`LARGE` 0.9, `MEDIUM` 0.7, `SMALL` 0.5)  | `DIGITALKIN_COMPACTION_WINDOW_RATIO`     | `community/agno/compaction.py` · `ContextSize`                |
| Runs kept verbatim after a fold | 5                                                                           | `DIGITALKIN_COMPACTION_UNCOMPACTED_RUNS` | `community/agno/compaction.py` · `CompactionSettings`         |
| Summary model                   | `claude-haiku-5.5`; empty uses the agent's model                            | `DIGITALKIN_COMPACTION_SUMMARY_MODEL`    | `community/agno/compaction.py` · `CompactionSettings`         |

The history is measured once per run. A run whose provider token count reaches the threshold folds the history mid-run, once per history; a request the provider rejects as too long folds it and is resent. The current run is never folded (source: `community/agno/compaction.py` · `HistoryCompactor`; `community/agno/safe_litellm.py` · `SafeLiteLLM._refit_after_overflow`).

What the SDK trims already:

| Where                                   | What                                                                                                                                                                                                                                                               | Source                                                         |
| --------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | -------------------------------------------------------------- |
| `StorageDb` save                        | Tool results older than the five most recent are cut to 50 000 characters (`tool_result_chars`).                                                                                                                                                                   | `community/agno/db.py` · `StorageDb`                           |
| `StorageDb` save                        | A session over 4 MiB of JSON (`max_session_bytes`) loses its oldest runs, each logged by id and size; the newest run is never dropped. A newest run alone over the cap is still sent: the storage service refuses it, the failure is logged and that save is lost. | `community/agno/db.py` · `StorageDb`                           |
| `PausedRunStore`                        | Drops history messages and run `events` from the saved run; `continue_run` reloads history from the db.                                                                                                                                                            | `community/agno/hitl.py` · `PausedRunStore`                    |
| `ModuleToolkit`                         | Keeps only the last result frame and the last error frame of a tool call.                                                                                                                                                                                          | `community/agno/module_toolkit.py` · `ModuleToolkit`           |
| `ChatHistoryTools.outline_chat_history` | At most 50 rows by default; `first` / `last` capped at 200. With `last` the whole thread is still loaded and `total` is null.                                                                                                                                      | `community/agno/toolkits/chat_history.py` · `ChatHistoryTools` |
| `ChatHistoryTools.read_chat_messages`   | At most 50 ids (extra ids dropped and logged by id); `max_content_chars` 4000 by default, capped at 20 000. Capped results carry a `note`.                                                                                                                         | `community/agno/toolkits/chat_history.py` · `ChatHistoryTools` |

## Running locally vs remote

|                                     | Local                              | Remote (default)                                                                           |
| ----------------------------------- | ---------------------------------- | ------------------------------------------------------------------------------------------ |
| Select                              | `SERVICE_MODE=local` or `-d LOCAL` | `SERVICE_MODE=remote`                                                                      |
| Services                            | In-process `Default*` strategies   | gRPC services provider at `CLIENT_CHANNEL_HOST:PORT`                                       |
| Registry                            | No registration                    | Registers `module_id`, schemas and advertise address at startup; a failure stops the start |
| Minimum env (Redis always required) | `DIGITALKIN_REDIS_URL`             | [`.env.minimum`](https://github.com/DigitalKin-ai/digitalkin/blob/main/.env.minimum)       |

`ModuleServer(module_class, client_config=None, interceptors=None)` reads host and port from `SERVER_CHANNEL_*`. In remote mode the registry records `SERVER_CHANNEL_ADVERTISE_HOST` and `SERVER_CHANNEL_ADVERTISE_PORT`, which fall back to `SERVER_CHANNEL_HOST` and `SERVER_CHANNEL_PORT`; set a routable address (source: `models/settings/server/channel.py` · `ServerChannelSettings.advertise_address`). Deployment and tuning: [operations.md](https://digitalkin.com/dev/operations/index.md). All variables: [environment_variables.md](https://digitalkin.com/dev/environment_variables/index.md).

## Common mistakes

| Mistake                                                                           | Fix                                                                                                      |
| --------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------- |
| `input_data.root.text` in `handle()`                                              | `handle()` gets the trigger: `input_data.text`.                                                          |
| `self.send_message(context, MyOutput(...))` or `self.send_message(MyOutput(...))` | That is the AG-UI event dispatcher. Use `context.callbacks.send_message(...)`.                           |
| `async def cleanup(self, context)`                                                | `cleanup(self)` takes no context.                                                                        |
| Missing `initialize`                                                              | It is abstract; the class cannot be instantiated.                                                        |
| `input_format = MyInput` (the `DataModel`) on a handler                           | Set the `DataTrigger` class; dispatch uses `isinstance` on `root`.                                       |
| `protocol: str = "search"` on a trigger                                           | Declare it `Literal["search"]`; `discover()` raises `PydanticUserError` otherwise.                       |
| Trigger file not named `*_trigger.py`                                             | Discovery skips it; the protocol has no handler.                                                         |
| `TypeError: <Module>: trigger(s) without display_name: …`                         | Add `display_name = "…"` (no annotation) to each listed trigger of the tool's input union.               |
| No `cost` `config` in `services_config_params`                                    | Module construction raises `TypeError` (missing `config`): add `"cost": {"config": {}}`.                 |
| No `description` on the module                                                    | Remote registration raises `ValueError`.                                                                 |
| Failure returned as an output (`error=`, `success=False`, empty results)          | The agent reads it as a success: raise `ToolError`.                                                      |
| `except Exception` around a whole trigger                                         | It also catches `PermissionDeniedError` and hides `PERMISSION_DENIED`: catch the provider's errors only. |
| `{"hidden": True}` on a setup field                                               | The filter reads `{"ui:widget": "hidden"}`.                                                              |
| `-d local`                                                                        | The flag's choices are `LOCAL` / `REMOTE`; use `SERVICE_MODE=local` or `-d LOCAL`.                       |
