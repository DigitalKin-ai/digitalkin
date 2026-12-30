# The knowledge graph, simply

Every module can keep facts in a knowledge graph, held by the platform's graph service. This page explains what it is, who sees what, how data is checked before it is accepted, and how history is kept. The technical page, with code, is [Knowledge graph](https://digitalkin.com/dev/knowledge_graph/index.md).

## A graph of facts

A knowledge graph stores facts as small three-part sentences: a thing, a relation, and a value or another thing.

- Ada, was born in, 1815.
- Ada, works on, Project X.
- Project X, belongs to, Acme.

Each fact is called a triple. The format is RDF, the web standard for this kind of data. Because the end of one fact can be the start of another, the facts link up into a network: a graph. Following the links answers questions a flat list cannot, such as "who works on a project of Acme?".

Questions are written in SPARQL, the standard query language for RDF data: it is to graphs what SQL is to tables.

A graph is a named set of facts. Each graph has its own version number, its own access list and its own rules.

## Why a kin needs one

A task forgets everything when it ends: the module is created for the task and dropped after it. What a kin must remember across tasks and missions has to live somewhere else. The platform also stores records and files; the graph is the place for facts that refer to each other and must be found precisely, checked before they are accepted, shared with chosen people, and corrected with their history kept.

A module reaches the graph through its context. An agent can also be given a ready-made set of ten graph tools (describe, search, edit, validate, inspect, import, export, schema, rules, delete), so the AI model reads and writes graphs itself. Deleting a graph cannot be undone: the agent deletes one only when the user asks, and only if the graph has not changed since the agent last read it.

## Who sees what

Every graph lives in one scope.

| Scope        | What it holds                                                             | Who reads it                                                                                                                                      | Who changes it                                                                                                          |
| ------------ | ------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------- |
| Personal     | One user's graphs, within their organization                              | Only the owner by default. The owner can make the graph visible inside the organization and let the whole organization, or chosen roles, read it. | The owner                                                                                                               |
| Organization | Graphs shared by an organization                                          | Every member                                                                                                                                      | The person responsible for the graph and the organization's admins; other members when the access list allows it        |
| Setup        | Graphs attached to one version of a setup, such as a kin's reference data | Everyone in the setup's organization. Another organization reads the current version when the setup is public or shared with it.                  | The setup's owner and the organization's admins, on the current version only: graphs of older versions can only be read |

There is no mission scope. A mission's facts go to the user's personal scope; the agent's graph tools can keep each mission's graphs apart.

A graph that someone may not read is reported to them as not found, so its existence is not revealed. Every change to an access list is kept: the history shows who granted what, and revoked entries stay listed.

### One graph per scope and access list

The graph is the unit of rights. Put facts that the same people write and read, under the same rights, in one graph. Give a part its own graph only when its writers or readers differ.

To relate facts held in different graphs, read them together. One query can cover several graphs, even across scopes, up to 100 at once, and match facts on shared values, the way a lookup matches two tables on a common column. Nothing is copied.

```
flowchart LR
    Q["One query"]
    subgraph P["Personal scope"]
        P1["Client notes"]
    end
    subgraph O["Organization scope"]
        O1["Playbook"]
    end
    subgraph S["Setup scope"]
        S1["Reference data"]
    end
    Q --> P1
    Q --> O1
    Q --> S1
```

## Rules checked before data is accepted

A graph can carry rules, and the platform checks them on every write before anything is stored. A write either passes and is stored whole, or is refused whole, with a report that names the broken rule.

The checks are called gates. A gate is a SPARQL query that looks for a problem, for example two people sharing one email address. When a blocking gate (the default kind) finds one, the write is refused; a warning gate only reports it.

- **Strict graphs.** A graph can be tied to an ontology: a vocabulary that lists the kinds of things (classes) and the relations (properties) the graph may use. Built-in gates then run first on every write. They refuse an undeclared term, a relation that points to the wrong kind of thing, more values than allowed, or a loop where none is allowed. An open graph accepts any vocabulary and runs only the gates it was given.
- **Rules as data.** Rules are written as SPARQL files, or as an ontology and SHACL shapes. SHACL is the web standard for describing what well-formed data looks like, such as "a person has exactly one email". The SDK turns the shapes into gates.
- **Time budgets.** A gate must answer within its budget: at most 250 milliseconds for a check around the changed facts, 1 second for a check that follows paths, 10 seconds for a check over the whole graph. A gate may ask for less, never more. A blocking gate that overruns refuses the write rather than let it through.
- **Whole-graph checks.** A check that has to read the whole graph runs when the graph is audited, not on every write, unless it is marked to run on every write.
- **Try before writing.** A change can be checked without being written, and a whole graph can be audited at any time.
- **Queries are guarded too.** A query that would multiply its results without limit, such as two patterns that share nothing, is refused before it runs. A query stops after 5 seconds by default (30 at most) and returns its rows page by page.

## Versions and history

- Every accepted write gives the graph a new version number.
- A write can state the version it expects. If someone changed the graph in the meantime, the write is refused with a version conflict instead of silently overwriting their change. On a strict graph every write but the one that creates it must state it.
- Every older version can be read, compared and restored. The current state can also be saved as a named snapshot.
- A write that touches several graphs (up to 16) is applied to all of them or to none.
- A write retried with the same request key is applied once; the retry gets the stored answer.

## The local engine

For development and tests, the SDK includes a graph engine that runs inside the module itself, built on pyoxigraph, an embedded RDF database. A module running in local mode uses it automatically; the module's code does not change.

It applies the graph service's rights, versions, rules, limits and refusals. Its decisions are tested against a set of cases written to be shared with the graph service (which does not replay them yet), and the SDK's graph tests can also run against a live graph service.

It keeps graphs in memory: they are gone when the module stops. A few service features are not simulated: import and export through the platform's file storage, zstd compression, checks of organization membership, billing and some quotas.

## Go further

- [Knowledge graph](https://digitalkin.com/dev/knowledge_graph/index.md): the client, writes, queries, rules, errors and the local engine, with code.
- [Limits and refusals](https://digitalkin.com/dev/limits/index.md): every graph limit and default, and where it is decided.
- [Writing modules](https://digitalkin.com/dev/module_authoring/index.md): how a module is built and what its context gives it.
- [Testing](https://digitalkin.com/dev/testing/index.md): how the test suites run.
- [Why it is built this way](https://digitalkin.com/dev/overview/choices/index.md): why a local engine, and why rules become queries.
