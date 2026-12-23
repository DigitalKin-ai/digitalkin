# End-to-end scenarios

Data-only scenarios (YAML) that exercise the SDK through real modules on a running stack: real Redis, database,
object storage, message bus and backend. They cover what the pytest suite replaces with doubles. pytest does not
collect this folder and the published package does not contain it.

They are played by `dk test`, DigitalKin's internal environment tool. From the root of this repository:

```bash
# Static validation, no stack needed
dk test --check --suite "$PWD/tests/magicbox/e2e"

# Play one family (use the scenario ids, or --tag)
dk test --suite "$PWD/tests/magicbox/e2e" gateway.start-stream-claim gateway.cancel-before-start
```

The profile needs an `archetype-ada`, a `tool-rag-methods`, a `tool-storage` and a `tool-document-manager` entry. A
scenario whose module is missing is skipped.

| Folder | What it proves |
|---|---|
| `gateway/` | Task claim, cancel before start, foreign mission refused, cache invalidation |
| `runs/` | AG-UI contract, conversation memory, user stop, broken setup, human in the loop |
| `services/` | `services_manager`: drafts, versions, creation, guards, paged reads, generation |
| `m2m/` | Tool call, tool loaded at runtime, tool down, stop while a tool is frozen |
| `storage/`, `files/` | Collection rights, isolation between missions, files down to the object store |
| `costs/` | Costs stored, published and summed once, also through an outage |
| `setup/`, `registry/` | A changed configuration applies at the next message; registration and restart |
| `resilience/` | Graceful restart during an answer |

Conventions:

- `_vars.yaml` and `_shared/` hold the kin configuration and the reusable steps; start from `_shared/call_tool.yaml`.
- Declare every module in `requires.modules`, including those of the fragments: a missing one then skips the scenario
  instead of failing it. A case that needs one more module than its neighbours goes in its own scenario.
- The model is real: assert the tool call, its result and the stored state, never the wording of an answer.
- Scenarios tagged `slow` are left out by default. Those with `requires.disruptive` stop or restart containers and need
  `--disruptive`.
- Never write a surprising SDK behavior as an expectation: report it.
