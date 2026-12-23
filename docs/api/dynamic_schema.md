# Dynamic Schema

Mark fields as dynamic using `Annotated` metadata for runtime value refresh via sync or async fetcher functions.

## Problem

`json_schema_extra` values are evaluated at class definition time:

```python
# REGISTRY might be empty at import time!
class AgentSetup(SetupModel):
    model_name: str = Field(
        default="gpt-4",
        json_schema_extra={"enum": list(REGISTRY.model_names)},
    )
```

## Solution

Use `Annotated` with `Dynamic` metadata:

```python
from typing import Annotated
from digitalkin.utils import Dynamic

class AgentSetup(SetupModel):
    model_name: Annotated[str, Dynamic(enum=lambda: list(REGISTRY.model_names))] = Field(
        default="gpt-4"
    )
```

`get_clean_model(..., force=True)` resolves the fetchers. The SDK calls it when it serves the setup schemas
(source: `modules/_base_module.py` · `BaseModule.get_setup_format`, `BaseModule.get_config_setup_format`).

## Combining Static and Dynamic

Static `json_schema_extra` values and dynamic fetchers are cleanly separated:

```python
class AgentSetup(SetupModel):
    model_name: Annotated[str, Dynamic(enum=fetch_models)] = Field(
        default="gpt-4",
        json_schema_extra={
            "config": True,
            "ui:widget": "select",
        },
    )
```

When `force=True` is used, the resolved `enum` values are merged into `json_schema_extra`.

## API

### Classes

- `Dynamic(**fetchers)` - Alias for `DynamicField`, metadata class for `Annotated` fields with dynamic fetchers
- `DynamicField(**fetchers)` - Full class name (use `Dynamic` for cleaner code)
- `ResolveResult` - Structured result from `resolve_safe()`: `values` and `errors` dicts, `success` and `partial`
  properties, `get(key, default)`

### Static methods of `DynamicSchemaResolver`

- `DynamicSchemaResolver.get_dynamic_metadata(field_info)` - Extract `Dynamic` metadata from a FieldInfo
- `DynamicSchemaResolver.has_dynamic(field_info)` - Check if field has `Dynamic` metadata
- `DynamicSchemaResolver.get_fetchers(field_info)` - Extract fetcher callables from field
- `DynamicSchemaResolver.resolve(fetchers)` - Resolve fetchers to values in parallel (async); raises the first
  fetcher exception unchanged, without cancelling the others; no timeout
- `DynamicSchemaResolver.resolve_safe(fetchers, *, budget=None)` - Resolve fetchers with structured error handling
  (async, returns `ResolveResult`, never raises)

### Types

- `Fetcher` - Type alias for fetcher callables: `Callable[[], T | Awaitable[T]]`

## Usage

The `force` parameter on `SetupModel.get_clean_model()` triggers fetcher resolution:

```python
model = await MySetup.get_clean_model(
    config_fields=True,
    hidden_fields=False,
    force=True,  # Resolve dynamic fetchers
)

# Generated schema will contain resolved enum values
schema = model.model_json_schema()
```

## Fetchers

Fetchers are callables (sync or async) that take no arguments and return a value:

```python
# Sync fetcher
def get_models() -> list[str]:
    return ["gpt-4", "gpt-3.5", "claude"]

# Async fetcher
async def fetch_models() -> list[str]:
    response = await api.get_models()
    return [m.name for m in response]

# Usage
class Setup(SetupModel):
    model: Annotated[str, Dynamic(enum=get_models)] = Field(default="gpt-4")
    model_async: Annotated[str, Dynamic(enum=fetch_models)] = Field(default="gpt-4")
```

## Parallel Resolution

Multiple fetchers are resolved concurrently using `asyncio.gather()`:

```python
from digitalkin.utils import DynamicSchemaResolver

fetchers = {
    "models": fetch_models,      # async, takes 100ms
    "languages": fetch_languages,  # async, takes 50ms
    "defaults": get_defaults,    # sync
}

# All fetchers run in parallel - completes in ~100ms, not 150ms
resolved = await DynamicSchemaResolver.resolve(fetchers)
# resolved = {"models": [...], "languages": [...], "defaults": {...}}
```

## Time bounds

`resolve()` takes no timeout: bound it with `asyncio.timeout`. `resolve_safe()` takes `budget` (seconds): the
fetchers still running when it expires are cancelled and recorded as `TimeoutError` in `errors`, and the call returns
the partial result (source: `utils/dynamic_schema.py` · `DynamicSchemaResolver`).

```python
import asyncio

from digitalkin.utils import DynamicSchemaResolver

# resolve(): the caller's timeout cancels the whole call
try:
    async with asyncio.timeout(5.0):
        result = await DynamicSchemaResolver.resolve(fetchers)
except TimeoutError:
    print("Resolution timed out")

# resolve_safe(): timed-out fetchers land in errors
result = await DynamicSchemaResolver.resolve_safe(fetchers, budget=5.0)
for key, error in result.errors.items():
    if isinstance(error, TimeoutError):
        print(f"{key} timed out")
```

`get_clean_model(force=True)` calls `resolve_safe()` without a budget: a fetcher that never returns blocks the schema
request. Bound slow fetchers inside the fetcher itself.

## Error Handling

### Using `resolve()` (fail-fast)

The first exception a fetcher raises propagates unchanged; the other fetchers are not cancelled and keep running:

```python
from digitalkin.utils import DynamicSchemaResolver

try:
    resolved = await DynamicSchemaResolver.resolve(fetchers)
except Exception as e:  # whatever the failing fetcher raised
    print(f"A fetcher failed: {e}")
```

### Using `resolve_safe()` (partial success)

Errors are captured in a structured result:

```python
from digitalkin.utils import DynamicSchemaResolver, ResolveResult

result: ResolveResult = await DynamicSchemaResolver.resolve_safe(fetchers)

if result.success:
    # All fetchers succeeded
    print("Resolved:", result.values)

elif result.partial:
    # Some succeeded, some failed
    print("Partial success:", result.values)
    print("Errors:", result.errors)

else:
    # All failed
    print("All fetchers failed:", result.errors)

# Access individual values with defaults
models = result.get("models", ["gpt-4"])
```

`SetupModel.get_clean_model(force=True)` uses `resolve_safe()`: a failed fetcher is logged and its field keeps its
declared `json_schema_extra` (source: `models/module/setup_types.py` · `SetupModel`).

## Nested Model Support

Dynamic fields in nested `BaseModel` classes are also resolved when `force=True`:

```python
class NestedConfig(BaseModel):
    option: Annotated[str, Dynamic(enum=fetch_options)] = Field(default="a")

class AgentSetup(SetupModel):
    # Direct nested model
    config: NestedConfig = Field(default_factory=NestedConfig)

    # Optional nested model
    optional_config: NestedConfig | None = Field(default=None)

    # List of nested models
    items: list[NestedConfig] = Field(default_factory=list)

    # Dict with nested model values
    configs: dict[str, NestedConfig] = Field(default_factory=dict)

# All nested Dynamic fields are resolved
model = await AgentSetup.get_clean_model(
    config_fields=True,
    hidden_fields=True,
    force=True,
)
```

Supported annotations, at any depth:
- Direct `BaseModel` subclass
- `Optional[BaseModel]` / `BaseModel | None`
- `list[BaseModel]`
- `dict[str, BaseModel]`
- `set[BaseModel]`
- `tuple[BaseModel, ...]`
- `Union[..., BaseModel, ...]`, also inside a container (`list[A | B]`)
- Optional containers (`list[BaseModel] | None`) and nested containers (`dict[str, list[BaseModel]]`)
- Self-referencing models: refreshed once, the reference back to the model itself is left as declared

A model met several times in one `get_clean_model(force=True)` call is refreshed once.
