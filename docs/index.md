--8<-- "README.md:intro"

## Documentation

### Overview

Plain language, for readers new to the SDK or who do not write code.

| Page | Read it to learn |
| --- | --- |
| [What the SDK does](overview/index.md) | What the SDK is for, its words (module, task, setup, mission, kin), what happens when someone asks a kin something, and when it fails or is cancelled. |
| [The knowledge graph](overview/knowledge_graph.md) | What the knowledge graph holds, scopes and who sees what, rules, versions. |
| [Why it is built this way](overview/choices.md) | Each design choice and the option it beat. |

### Technical reference

| Page | Content |
| --- | --- |
| [Architecture](architecture.md) | Topology, data and signal flow, lifecycle, Redis keys, resilience, technical choices, measurements. |
| [Writing modules](module_authoring.md) | Module anatomy, triggers, setup and secrets, services, module-to-module calls, Agno integration. |
| [Knowledge graph](knowledge_graph.md) | The `KnowledgeGraph` client: scopes, patches, queries, ontologies, rules, refusals. |
| [Gateway protocol](gateway_protocol.md) | The gateway RPCs, the `stream.*` sentinels and the error codes a consumer handles. |
| [AG-UI events](agui_events.md) | The AG-UI frames a front receives. |
| [Limits](limits.md) | Every limit, default, maximum and refusal by component, with its source. |
| [Operations](operations.md) | Deploy, tune, shut down. |
| [Environment variables](environment_variables.md) | Every setting, its default and its effect. |
| [Testing](testing.md) | Test layout, markers, how to run the suites. |
| [Changelog](changelog/index.md) | Changes per release. |
| [API](api/api.md) | Docstrings of the `digitalkin` package. |
