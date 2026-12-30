# Knowledge graph

`context.graph` is a `KnowledgeGraph`: the typed client of the graph service (`agentic_mesh_protocol.graph.v1`, 26 RPCs). It wraps the `graph` strategy of the module, `GrpcGraph` (remote) or `DefaultGraph` (local, pyoxigraph), chosen by the services configuration like every other service (see [module_authoring.md](https://digitalkin.com/dev/module_authoring/index.md)). No protobuf message appears in its signatures. The raw strategy is `context.graph.port`. `ModuleContext.cleanup()` closes that strategy unless it is listed in the context's `borrowed` names (source: `models/module/module_context.py` · `ModuleContext.cleanup`).

```python
from digitalkin.services.graph.client import IRI, ImportMode, KnowledgeGraph, Literal, Patch, RdfFormat, SchemaMode

kg = context.graph                     # a KnowledgeGraph
kg = KnowledgeGraph(strategy)          # the same, over any GraphStrategy (tests, scripts)
EX = "http://example.org/"
```

## Addressing a graph

A graph is named by a scope and an id. The service has three scopes and no mission scope.

| Handle                        | Scope                  | Graph of                                                                                                                                                   |
| ----------------------------- | ---------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `kg.personal("notes")`        | `Scope.USERS`          | the calling user, in the calling organization                                                                                                              |
| `kg.organization("playbook")` | `Scope.ORGANIZATIONS`  | the calling organization                                                                                                                                   |
| `kg.setup("config")`          | `Scope.SETUP_VERSIONS` | the setup version the task runs; `setup_id=` for another setup (its current version), `version_id=` for one version (not both: `GraphInvalidRequestError`) |
| `kg.handle(ref)`              | any                    | a ready-made `GraphRef`                                                                                                                                    |

A handle holds no state: create it before the graph exists. Every operation on one graph hangs off it.

Visibility is set at creation (source: `services/graph/embedded/writes.py` · `WriteMixin._new_record`; `services/graph/embedded/acl.py` · `AclMixin._visibility`):

- a personal graph is `PRIVATE` by default; `visibility=Visibility.INTERNAL` lets the organization read it (an organization `VIEW` entry is added); `PUBLIC` is refused by the proto rules (`GraphInvalidRequestError`), at creation as in `acl.set`;
- `visibility=` on any other scope is refused (`GraphInvalidRequestError`);
- an organization graph is always `INTERNAL`;
- a setup graph follows its setup: `PUBLIC` when the setup is public, else `INTERNAL`; it takes no ACL entry.

`kg.personal(id)` always names the caller's own graph. Another user's `INTERNAL` personal graph is reached through the graph map: `kg.graphs(scopes=(Scope.USERS,))` lists it, and a `GraphSelection` of its `graph_uid` reads it. The rights each scope gives are in [Scopes and rights](#scopes-and-rights).

## Terms and patches

`IRI`, `BlankNode` and `Literal` are frozen values. A Python value becomes a typed literal: `int` is `xsd:integer` (64-bit signed), `float` `xsd:double`, `Decimal` `xsd:decimal`, `bool` `xsd:boolean`, `date` `xsd:date`, a timezone-aware `datetime` `xsd:dateTime`, and a `str` a plain string (`Literal("chat", lang="fr")` for a language tag, `Literal("1815", datatype=...)` for another datatype). A naive `datetime` is refused (`GraphInvalidRequestError`). A bare `str` is always a literal: wrap IRIs in `IRI(...)` (source: `services/graph/client/terms.py` · `Literal`).

`Patch` is an immutable builder; each method returns a new patch.

```python
patch = (
    Patch()
    .add(IRI(EX + "ada"), IRI(EX + "name"), "Ada")
    .add(IRI(EX + "ada"), IRI(EX + "born"), 1815)
    .remove_matching(subject=IRI(EX + "ada"), predicate=IRI(EX + "nickname"))
    .replace(IRI(EX + "ada"), IRI(EX + "role"), "mathematician")
)
result = await notes.patch(patch, create=SchemaMode.OPEN)   # creates the graph on first write
print(result.version, result.created, result.triples_added)
```

- `remove_matching` needs a `subject` or a `predicate` (to empty a graph, `load` with `ImportMode.REPLACE` or `drop`).
- `replace(s, p, *values)` makes `values` the only values of `(s, p)`; no value clears the pair.
- Build large patches with `add_many(iterable)`: chaining `add` copies the operations each time.
- `Patch.sparql("INSERT DATA {...}")` sends a SPARQL Update instead; it does not mix with typed operations. A `WHERE` operation (`DELETE WHERE`, `DELETE / INSERT ... WHERE`) must come first in its update, else `QUERY_REJECTED` ("A WHERE operation must come first in its update"): its `WHERE` reads the graph before the update, which would not show what the earlier operations did.
- A blank node label names a fresh node scoped to that patch: a later patch cannot reach it by its label. To edit a stored blank node, find it by its triples in a SPARQL update, or give the node an IRI.

## Writes

Every write is atomic, gated and mints one version. `expected_version` is the compare-and-set token:

| `expected_version` | OPEN graph                                | STRICT graph                                                                              |
| ------------------ | ----------------------------------------- | ----------------------------------------------------------------------------------------- |
| `None`             | accepted                                  | accepted only by the write that creates the graph; afterwards `EXPECTED_VERSION_REQUIRED` |
| `0`                | the graph must be absent                  | same                                                                                      |
| `n`                | `VERSION_CONFLICT` unless the head is `n` | same                                                                                      |

`VersionConflictError` carries `expected_version` and `actual_version` (source: `services/graph/embedded/writes.py` · `WriteMixin._cas`).

```python
await notes.patch(patch, expected_version=result.version)
await notes.patch(patch, dry_run=True)                       # gates, CAS and quotas only, nothing written
check = await notes.validate(patch)                          # verdict; a failing gate is check.ok == False
audit = await notes.validate()                               # whole-graph audit
await notes.load(turtle_bytes, format=RdfFormat.TURTLE, mode=ImportMode.MERGE)
await kg.batch(                                              # 2 to 16 distinct graphs, all or nothing
    notes.bind(patch_a, expected_version=3), shared.bind(patch_b, expected_version=7)
)
```

- `create=SchemaMode.STRICT` needs `ontology_sha256=` (a pinned ontology; else `GraphInvalidRequestError`); `create()` makes an empty graph.
- `load` takes bytes, an iterable of byte chunks (sync or async) or a `FileRef` to a Filesystem file. `REPLACE` swaps the whole content and gates the whole new graph. It reads Turtle, N-Triples, N-Quads and TriG (the named graphs of a quad document are read into the target graph); JSON-LD and RDF/XML are refused `RDF_PARSE` "`<FORMAT>` is not read yet" (source: `services/graph/embedded/transfer.py` · `TransferMixin._import_triples`).
- A dry run (`patch`, `load`, `versions.restore`, `batch`) never raises `GATE_VIOLATION`: it returns the `WriteResult` with its `gate_report`, `passed` false when a blocking gate failed. `rules.set(dry_run=True)` still raises it, from the audit of the new rules (source: `services/graph/embedded/writes.py` · `WriteMixin._plan`).
- A batch writes existing graphs only; each item follows the `expected_version` rules above (at least 1 when given). All items together hold at most 1000 operations. A refused item reads `Batch item <n>: <message>`.
- `drop(expected_version=)` makes the graph unreachable now; the purge is asynchronous.

Every write carries an idempotency key, a fresh UUIDv4 per call. To make a retry safe, pass your own `idempotency_key=` (16 to 128 characters): the same key with the same request returns the stored result with `idempotent_replay=True`; the same key with another request is `IDEMPOTENCY_KEY_REUSED`. `GrpcGraph` resends a retried call with the same key, so the server replays it instead of applying it twice (source: `services/graph/grpc_graph.py` · `GrpcGraph`).

## Queries

```python
async with kg.query(
    "SELECT ?s ?n WHERE { ?s <http://example.org/name> ?n } ORDER BY ?n",
    over=[notes, shared],
    bindings={"s": IRI(EX + "ada")},         # bound, never interpolated
    max_rows=1000,
    timeout=5.0,
) as rows:
    async for row in rows:                   # dict[str, Term]; unbound variables are left out
        print(row["n"].value)
print(rows.trailer.row_count, rows.truncated)

found = await kg.ask("ASK { ?s ?p ?o }", over=[notes])
turtle = await kg.construct("CONSTRUCT { ?s ?p ?o } WHERE { ?s ?p ?o }", over=[notes])   # at most max_bytes
```

The dataset:

- `over` takes up to 16 handles; `notes.at(3)` reads version 3. Or a `GraphSelection(scopes=(Scope.USERS,), prefix="proj-")` picked from the graph map at the heads (1 to 3 scopes, at most 100 `graph_uids`, at most 20 `responsible_user_ids`).
- The graphs of the dataset are both the default graph (their union) and named graphs: patterns that share a variable join graphs, `GRAPH ?g` tells which graph a row comes from. `include_ontology=True` adds the pinned ontology `urn:dk:onto:<sha256>` (source: `services/graph/embedded/query.py` · `QueryMixin._execute`).
- `FROM`, `FROM NAMED`, `SERVICE`, `LOAD` and update verbs are refused (`QUERY_REJECTED`), and so is a query the cost guard finds too costly (see [Cost guard](#cost-guard)).
- `kg:` (`kin://kg/`), `rdf:`, `rdfs:`, `owl:` and `xsd:` need no `PREFIX` in queries, gates and SPARQL updates; a `PREFIX` the author declares overrides them; any other undeclared prefix is `UNKNOWN_PREFIX` (source: `services/graph/embedded/rdf.py` · `EmbeddedSparql.PREDECLARED`).

Bindings name a variable that a `WHERE` reads; the value is bound by a `VALUES` block, so it need not be projected. A binding to a blank node, to a variable the query does not name or that no `WHERE` reads is `QUERY_PARAMETER_INVALID` (source: `services/graph/embedded/query.py` · `QueryMixin._query_open`).

Pages and caps:

- `max_rows` is the total the client delivers across pages (`None`: until the result ends). Each request asks `page_size` rows (server default 10 000, at most 100 000) and `max_bytes` bytes (server default 4 MiB, at most 64 MiB); above 100 000 rows, `max_rows` needs a `page_size`. `timeout` is the deadline of one request (server default 5 s, at most 30 s).
- A result cut by a cap continues on its own, page after page, when the query has an `ORDER BY`. Without `ORDER BY` no continuation token is issued and `rows.truncated` is set.
- `follow=False` reads one page and leaves the cursor in `rows.trailer.next_page_token`; pass it back as `page_token=`. `kg.queries.run` takes the same two arguments.
- `check_only=True` parses and checks the query without running it: the stream opens with its `header` (form, variables) and delivers no row.
- Entering the `async with` sends the request and reads the header, so a refusal raises there.

## Bounded reads

The client keeps what a query answers and nothing more.

- A row stream holds the page in flight (`page_size`, at most `max_rows` in all). With `DefaultGraph` the engine builds every frame of a page before the first is read, so a page of the default 10 000 rows is in memory at once (source: `services/graph/embedded/query.py` · `QueryMixin.query`).
- A CONSTRUCT or DESCRIBE document is the one result kept whole, and it is capped: `construct` takes `max_bytes` (4 MiB by default), `query` and `queries.run` cap the document at their `max_bytes` (4 MiB when `None`). Over the cap the stream raises `QUERY_RESULT_TOO_LARGE` while it reads; `construct` also raises it after the stream ends when the server truncated the result (source: `services/graph/client/streams.py` · `QueryStream`; `services/graph/client/knowledge_graph.py` · `KnowledgeGraph.construct`).
- An export is read chunk by chunk (`async for`): write the chunks out or fold them. It writes N-Triples, N-Quads or Turtle; another format is refused `QUERY_REJECTED` "`<FORMAT>` is not written yet" (source: `services/graph/embedded/transfer.py` · `TransferMixin._export`). With `GrpcGraph` the server can write a Filesystem file instead: `export(format=..., to_filesystem=True, file_name=...)`, `chunks.trailer.file_id` names it. `DefaultGraph` has no Filesystem and raises `GraphUnsupportedError`.
- For a large document, `load` from an iterable of chunks or from a `FileRef` (remote only), not from bytes.
- `ontologies.get(content=True)` returns a pinned ontology whole: an ontology is a schema, not data.

## Streams close themselves

`query`, `export` and `versions.diff` return async context managers. Leaving the block, a `break`, an exception or a cancellation closes the underlying call. A stream that ends without its trailer raises `GraphTransportError` (`INTERNAL`) instead of passing for a complete result.

```python
async with notes.export(format=RdfFormat.TURTLE) as chunks:
    async for data in chunks:               # one chunk at a time
        sink.write(data)
print(chunks.trailer.sha256)

async with notes.versions.diff(from_version=2, to_version=5) as changes:
    async for change in changes:            # Change(kind=ADDED|REMOVED, triple=Triple(...))
        ...
```

`from_version` defaults to 0, the empty graph before creation.

## Listings

Listings are async iterators that fetch pages as you consume them. They read offset by offset, not from a snapshot: a write between two pages can shift items (source: `services/graph/client/paging.py` · `Pager.iterate`).

```python
async for info in kg.graphs(prefix="proj-", stats=True):     # the graph map, never triples
    print(info.ref.graph_id, info.version, info.triple_count, info.caller_actions)
async for version in notes.versions.list(): ...
async for event in notes.acl.history(): ...
async for gate in kg.gates.list(gate_set_sha256=sha): ...
async for query in kg.queries.list(query_set_sha256): ...
page = await kg.graph_page(offset=0, limit=50)               # one page and page.total
```

| Listing                                 | `page_size` default | Maximum                                 | Source                                                                    |
| --------------------------------------- | ------------------- | --------------------------------------- | ------------------------------------------------------------------------- |
| `kg.graphs()` / `kg.graph_page(limit=)` | 50                  | 100; 50 with `stats=True`               | `services/graph/client/knowledge_graph.py` · `KnowledgeGraph.graphs`      |
| `versions.list()`                       | 50                  | 100; lowered to 10 with `receipts=True` | `services/graph/client/handle.py` · `Versions.list`                       |
| `acl.history()`                         | 50                  | 100                                     | `services/graph/client/handle.py` · `Acl.history`                         |
| `kg.gates.list()`, `kg.queries.list()`  | 50                  | 50                                      | `services/graph/client/registries.py` · `Gates.list`, `NamedQueries.list` |

A larger `page_size` is refused by the proto rules (`GraphInvalidRequestError`).

## Versions, ACL, rules, registries

| Area             | Calls                                                      |
| ---------------- | ---------------------------------------------------------- |
| `notes.versions` | `list`, `oldest_restorable`, `diff`, `restore`, `snapshot` |
| `notes.acl`      | `get`, `set`, `set_responsible`, `history`                 |
| `notes.rules`    | `set` (ontology, gate set), `clear_gate_set`               |
| `kg.ontologies`  | `pin`, `get`                                               |
| `kg.gates`       | `register`, `list`                                         |
| `kg.queries`     | `register`, `list`, `get`, `run`                           |

```python
from digitalkin.services.graph.client import (
    GateDefinition, GatePassRule, NamedQuery, QueryParameter, QueryParameterKind,
)

gate = GateDefinition(
    gate_id="UNIQUE-EMAIL",
    sparql="SELECT ?focus WHERE { GRAPH {{data}} { ?focus kg:email ?e . ?other kg:email ?e FILTER(?other != ?focus) } }",
    pass_when=GatePassRule.EMPTY,
)
sha = (await kg.gates.register([gate])).gate_set_sha256
await notes.rules.set(expected_version=4, gate_set_sha256=sha)

set_ = await kg.queries.register([
    NamedQuery(
        query_id="by_name",
        sparql="SELECT ?s WHERE { ?s <http://example.org/name> ?n }",
        parameters=(QueryParameter(name="n", kind=QueryParameterKind.PARAMETER_LITERAL),),
    )
])
async with kg.queries.run(set_.query_set_sha256, "by_name", over=[notes], parameters={"n": "Ada"}) as rows: ...
```

- `ontologies.pin` computes the canonical hash when `expected_sha256` is omitted, for Turtle and N-Triples only; another format without `expected_sha256` raises `GraphInvalidRequestError`. A pinned ontology must declare at least one class and one property (`ONTOLOGY_PROFILE_VIOLATION`); it is named `urn:dk:onto:<sha256>`.
- A named query declares each parameter: `PARAMETER_IRI`, `PARAMETER_LITERAL` (with `datatype`, default `xsd:string`) or `PARAMETER_TERM`. An undeclared parameter, a missing `required` one or a value of the wrong kind is `QUERY_PARAMETER_INVALID`. Without `timeout`, a named query runs on its `budget_ms`, else 5 s.
- `acl.set` and `acl.set_responsible` read the current ACL version when `expected_acl_version` is not given; a concurrent change can outrun that read.
- `rules.set` audits the graph and mints a `RULES` version. The audit leaves out `NON-EMPTY`, so the rules of an empty strict graph can change (source: `services/graph/embedded/writes.py` · `WriteMixin.set_graph_rules`).

### Gates

A gate is a SPARQL `SELECT` or `ASK` plus a pass rule. `{{data}}` (or `{{base}}`) is the evaluated graph; `{{ontology}}` is `urn:dk:onto:<sha256>` on a STRICT graph and the data graph on an OPEN one. The gate dataset holds the data and the ontology, merged and as named graphs (source: `services/graph/embedded/gates.py` · `EmbeddedGates`).

| Field                                          | Default                                             | Bounds                                                                            | Over the bound                                         |
| ---------------------------------------------- | --------------------------------------------------- | --------------------------------------------------------------------------------- | ------------------------------------------------------ |
| `pass_when` (`EMPTY`, `ASK_FALSE`, `ASK_TRUE`) | none: required, and must fit the query form         |                                                                                   | `GATE_DEFINITION_INVALID`                              |
| `scope_class`                                  | `LOCAL` when the query uses `$focus`, else `GLOBAL` | `LOCAL`, `PATH`, `GLOBAL`                                                         |                                                        |
| `budget_ms`                                    | LOCAL 250, PATH 1000, GLOBAL 10 000                 | 1 to 30 000; a larger value runs on its class default (in the audit, on GLOBAL's) | over it at run time: `GATE_ERROR` verdict, fail closed |
| `max_rows` (offending rows reported)           | 20                                                  | 1 to 50                                                                           | `GraphInvalidRequestError` / `GATE_DEFINITION_INVALID` |
| `severity`                                     | `BLOCKING` (refuses the write)                      | `BLOCKING`, `WARNING` (reported)                                                  |                                                        |
| `stages`                                       | see [When a gate runs](#when-a-gate-runs)           | at most 4, unique                                                                 | `GraphInvalidRequestError`                             |

A LOCAL or PATH gate must use `$focus`, and a LOCAL `SELECT` must project `?focus`, else `GATE_DEFINITION_INVALID` (source: `services/graph/embedded/rdf.py` · `EmbeddedSparql`). A LOCAL gate runs once per node the write touches (both ends of every changed triple), `?focus` bound. Above `min(500, max(16, triples // 200))` touched nodes, `triples` counted before the write, it runs once over the whole graph, on the GLOBAL budget, rewritten as the service rewrites it: an `ASK` becomes `SELECT DISTINCT ?focus`, the outer `LIMIT` is dropped, and only what the touched nodes match counts (an `ASK_FALSE` gate fails on each touched node it matches, an `ASK_TRUE` gate on each it does not) (source: `services/graph/checks.py` · `GraphChecks.one_pass`; `services/graph/embedded/gates.py` · `EmbeddedGates._query_once`). A gate one pass would change runs node by node instead, and fails closed past 500 nodes: an outer `OFFSET`, `$this` beside `$focus`, `$focus` in a sub-query that does not project it, or `$focus` bound by no triple pattern every solution crosses (named only in a `FILTER`, `BIND`, `OPTIONAL`, `UNION`, `MINUS` or `VALUES`) (source: `EmbeddedGates._query`). The audit (`validate()` with no patch, `rules.set`) runs every gate on the GLOBAL default budget, an explicit lower `budget_ms` kept, and unbound, except a LOCAL or PATH `ASK` gate: it is asked about every IRI subject of the graph, one by one, at most 10 000, past which it fails closed ("write the gate as a SELECT"). `NOW()` in a gate is replaced by the report's `evaluated_at`, so a verdict replays identically.

A `GATE_ERROR` verdict carries its cause in `hints`: `<gate_id>: <cause> (fail closed)`, `<gate_id>: over its budget of <n> ms (fail closed)`, or `Import the document with REPLACE, or in smaller MERGEs.` for a gate run once that ran over the GLOBAL budget.

### When a gate runs

A gate runs at the stages it lists (`STAGE_SCHEMA`, `STAGE_EDIT`, `STAGE_IMPORT`, `STAGE_AUDIT`; `@stages` in a rule file). Without any, it runs at every stage, except a custom GLOBAL gate: without `$focus` it reads the whole graph, so it runs in the audit only (`validate()` with no patch, `rules.set`). Listing `STAGE_EDIT` makes a GLOBAL gate run on every write, on the GLOBAL budget. Built-in gates run on every write, and a call gate (`call_gates=`) on its call (source: `services/graph/embedded/gates.py` · `EmbeddedGates.runs_at`).

An invariant over the whole graph that must refuse a write starts from `$focus`, the node the write touches, and reaches the rest of the graph through the indexes: its cost follows the write, not the graph, until the LOCAL batch threshold above.

| Invariant               | Gate (`pass_when=EMPTY`)                                                                                                                             |
| ----------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------- |
| Unique value            | `SELECT ?focus WHERE { GRAPH {{data}} { ?focus kg:email ?e . ?other kg:email ?e FILTER(?other != ?focus) } }`                                        |
| One instance of a class | `SELECT ?focus WHERE { GRAPH {{data}} { ?focus a ?c . ?other a ?c FILTER(?c = kg:Root && ?other != ?focus) } }`                                      |
| At most N instances     | `SELECT ?focus WHERE { GRAPH {{data}} { ?focus a kg:Seat } { SELECT (COUNT(?s) AS ?n) WHERE { GRAPH {{data}} { ?s a kg:Seat } } } FILTER(?n > 10) }` |

Two patterns that share no variable are a cartesian product, which the cost guard refuses: join them on a variable, as `?c` above. A whole-graph check that stops at its first match (at least one instance, like the built-in `NON-EMPTY`) lists `STAGE_EDIT`. Anything else stays in the audit: the write passes and the audit reports it.

## Errors

Exceptions, not result types. Every graph exception derives from `KnowledgeGraphError`:

- `GraphServiceError` and its subclasses: an in-band refusal (a `GraphError` with an OK gRPC status). It carries `reason`, `message`, `hints`, `did_you_mean`, `gate_report`, `operation_problems`, `expected_version`, `actual_version`, `batch_item_index`. A reason this SDK does not know (a newer server) raises the base class, named by its number.
- `GraphInvalidRequestError` (also a `ValueError`): a malformed request, refused by the client or by the proto rules before it is sent or executed; the server's `INVALID_ARGUMENT`.
- `GraphUnsupportedError` (also a `NotImplementedError`): a feature the strategy lacks; the server's `UNIMPLEMENTED`.
- `GraphTransportError` (`code`, `reason`, `retryable`): the call did not complete.

A stream error after the first frame sets `partial = True` on the exception. `GraphHandle.get` returns `None` for `GRAPH_NOT_FOUND` and raises for `GRAPH_PURGING`; a failing validation is a `ValidationResult` with `ok` false, not an exception. Source: `services/graph/errors.py`.

### Refusals

Retryable means the same call may succeed unchanged (`GraphTransportError.retryable`). `GrpcGraph` never retries an in-band refusal and never counts it as a circuit-breaker failure; it has already retried an `UNAVAILABLE` call before raising it (see [Remote transport](#remote-transport)).

| Code                                                  | Exception                   | Retryable                                | When                                                                                                                                                                                                                                                                                                                 |
| ----------------------------------------------------- | --------------------------- | ---------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `GRAPH_NOT_FOUND`                                     | `GraphNotFoundError`        | no                                       | the graph is absent or the caller holds no action on it                                                                                                                                                                                                                                                              |
| `GRAPH_PURGING`                                       | `GraphNotFoundError`        | no                                       | the graph was dropped, its purge is pending                                                                                                                                                                                                                                                                          |
| `NAMED_QUERY_NOT_FOUND`                               | `GraphNotFoundError`        | no                                       | unknown query set or query id                                                                                                                                                                                                                                                                                        |
| `GRAPH_ALREADY_EXISTS`                                | `GraphAlreadyExistsError`   | no                                       | creating a taken (context, organization, graph id); the context is the user, the organization or the setup version                                                                                                                                                                                                   |
| `VERSION_CONFLICT`                                    | `VersionConflictError`      | no: retry with `actual_version`          | `expected_version` is not the head; a version the graph has not reached (`restore`, `diff`, `at`)                                                                                                                                                                                                                    |
| `EXPECTED_VERSION_REQUIRED`                           | `VersionConflictError`      | no: pass `expected_version`              | a write to an existing STRICT graph without `expected_version`                                                                                                                                                                                                                                                       |
| `IDEMPOTENCY_KEY_REUSED`                              | `IdempotencyKeyReusedError` | no                                       | the same key with a different request                                                                                                                                                                                                                                                                                |
| `GATE_VIOLATION`                                      | `GateViolationError`        | no                                       | a blocking gate failed; `gate_report` holds the verdicts                                                                                                                                                                                                                                                             |
| `LITERAL_FORMAT`                                      | `GateViolationError`        | no                                       | an ill-typed literal, an integer outside 64 bits signed or its XSD range, a decimal with more than 18 digits after the point or of 10^20 or more                                                                                                                                                                     |
| `IRI_CONVENTION`                                      | `GateViolationError`        | no                                       | an IRI or a datatype IRI that does not parse                                                                                                                                                                                                                                                                         |
| `FUNCTIONAL_PROPERTY`, `SCHEMA_LOCKED`                | `GateViolationError`        | no                                       | reserved: neither the graph service nor `DefaultGraph` sends them (a functional property breaks the built-in `FUNCTIONAL` gate: `GATE_VIOLATION`); the agno graph toolkit raises `SCHEMA_LOCKED` itself when its `schema` tool targets a STRICT graph                                                                |
| `GATE_DEFINITION_INVALID`                             | `DefinitionInvalidError`    | no                                       | a gate refused at registration or as a call gate (form, pass rule, `max_rows`, `$focus`, cost guard); an unregistered gate set bound to a graph                                                                                                                                                                      |
| `ONTOLOGY_PROFILE_VIOLATION`                          | `DefinitionInvalidError`    | no                                       | a pinned ontology outside the strict profile (no class or no property)                                                                                                                                                                                                                                               |
| `QUERY_FUNCTION_UNSUPPORTED`                          | `DefinitionInvalidError`    | no                                       | a function outside the function matrix, or one the engine does not know (`The function <iri> is not supported`)                                                                                                                                                                                                      |
| `ONTOLOGY_NOT_PINNED`                                 | `OntologyError`             | no                                       | an ontology hash not pinned in the organization                                                                                                                                                                                                                                                                      |
| `ONTOLOGY_MISMATCH`                                   | `OntologyError`             | no                                       | `expected_sha256` differs from the hash of the content                                                                                                                                                                                                                                                               |
| `SCHEMA_MODE_MISMATCH`                                | `OntologyError`             | no                                       | an ontology bound to an OPEN graph, or a STRICT graph without one                                                                                                                                                                                                                                                    |
| `QUERY_REJECTED`                                      | `QueryRefusedError`         | no                                       | a forbidden keyword, SPARQL nested more than 64 deep, the regex rules (see [Cost guard](#cost-guard)), the cost guard (`STR` / `isIRI` / `isURI` / `isBLANK` nested more than 3 deep, rules (a) to (c)), a `WHERE` operation after another one in a SPARQL update, a page token forged or of another query           |
| `QUERY_SYNTAX`                                        | `QueryRefusedError`         | no                                       | the SPARQL text does not parse                                                                                                                                                                                                                                                                                       |
| `UNKNOWN_PREFIX`                                      | `QueryRefusedError`         | no                                       | a prefix neither predeclared nor declared (no gate ran)                                                                                                                                                                                                                                                              |
| `QUERY_TIMEOUT`                                       | `QueryRefusedError`         | no                                       | the deadline passed while running or while waiting for an engine slot                                                                                                                                                                                                                                                |
| `QUERY_RESULT_TOO_LARGE`                              | `QueryRefusedError`         | no                                       | a CONSTRUCT or DESCRIBE document over the client cap; a solution larger than one 1 MiB page (`SPARQL_TSV` and `SPARQL_JSON` cut a row across chunks)                                                                                                                                                                 |
| `QUERY_PARAMETER_INVALID`                             | `QueryRefusedError`         | no                                       | a bad binding or named-query parameter                                                                                                                                                                                                                                                                               |
| `DATASET_TOO_LARGE`                                   | `DatasetTooLargeError`      | no                                       | the dataset holds over 100 graphs or 10 M triples; narrow it with `graph_uids`                                                                                                                                                                                                                                       |
| `AT_VERSION_TOO_LARGE`                                | `DatasetTooLargeError`      | no                                       | a past version over 1 M triples or 128 Mi characters of N-Triples, or rebuilt in more than 10 s                                                                                                                                                                                                                      |
| `QUOTA_TRIPLES`, `QUOTA_GRAPHS`                       | `QuotaExceededError`        | no                                       | see [Quotas and history](#quotas-and-history)                                                                                                                                                                                                                                                                        |
| `QUOTA_BYTES`                                         | `QuotaExceededError`        | no                                       | sent by the graph service; an import over 256 MiB is `PATCH_TOO_LARGE`                                                                                                                                                                                                                                               |
| `PATCH_TOO_LARGE`                                     | `QuotaExceededError`        | no                                       | more than 1000 operations; a delta over 50 000 triples or 64 MiB of N-Triples; a SPARQL update whose `WHERE` matches over 50 000 solutions or that builds over 50 000 triples on a side; a MERGE import over 500 000 triples; an import over 256 MiB, as sent or inflated; an ontology document over 200 000 triples |
| `REQUEST_TOO_LARGE`                                   | `QuotaExceededError`        | no                                       | a request over `max_request_bytes`, refused before it is sent                                                                                                                                                                                                                                                        |
| `READ_ONLY_SCOPE`                                     | `GraphPermissionError`      | no                                       | a write to another user's personal graph, or to a `READ_ONLY` graph                                                                                                                                                                                                                                                  |
| `ROLE_DENIED`                                         | `GraphPermissionError`      | no                                       | an organization member edits an organization graph without an `EDIT` entry; also the toolkit's opt-in `RolePolicy`                                                                                                                                                                                                   |
| `NOT_RESPONSIBLE`                                     | `GraphPermissionError`      | no                                       | `SET_CURRENT_VERSION`, `ARCHIVE`, `GRANT` or `SET_RULES` on an organization graph by a member who is not its responsible user                                                                                                                                                                                        |
| `SETUP_VERSION_READ_ONLY`                             | `GraphPermissionError`      | no                                       | a setup graph written by someone other than the setup owner or an admin, or on a past version                                                                                                                                                                                                                        |
| `ACTION_DENIED`                                       | `GraphPermissionError`      | no                                       | history of a setup graph shared with another organization (its current state only); `set_responsible` on a personal graph                                                                                                                                                                                            |
| `ACL_SUBJECT_REJECTED`                                | `GraphPermissionError`      | no                                       | an ACL entry the scope does not allow (an action beyond `VIEW` on a personal graph or beyond `VIEW`/`EDIT` elsewhere, a person on a personal graph, another organization, any entry on a `PRIVATE` or setup graph)                                                                                                   |
| `RDF_PARSE`, `EMPTY_IMPORT`                           | `RdfDocumentError`          | no                                       | a document that does not parse or holds no triple                                                                                                                                                                                                                                                                    |
| `BATCH_DUPLICATE_GRAPH`                               | `BatchError`                | no                                       | the same graph twice in a batch under two refs (the same ref twice: `GraphInvalidRequestError`)                                                                                                                                                                                                                      |
| `VERSION_NOT_RESTORABLE`                              | `VersionNotRestorableError` | no                                       | the graph service cannot rebuild the version (no snapshot reaches it, or the shard keeps no snapshots); `DefaultGraph` keeps every version from 1 to the head (`versions_retained`, 1000, is a floor) and refuses only a negative version                                                                            |
| (proto rule)                                          | `GraphInvalidRequestError`  | no                                       | message `invalid <Request>: <field>: ...` (first 10 violations)                                                                                                                                                                                                                                                      |
| `UNIMPLEMENTED`                                       | `GraphUnsupportedError`     | no                                       | `DefaultGraph`: Filesystem sources and destinations, zstd                                                                                                                                                                                                                                                            |
| `UNAVAILABLE` `SHARD_UNAVAILABLE`                     | `GraphTransportError`       | yes                                      | the shard (or the local engine) has no free slot or queue place                                                                                                                                                                                                                                                      |
| `UNAVAILABLE` `GRAPH_SUSPECT`                         | `GraphTransportError`       | yes                                      | sent by the graph service                                                                                                                                                                                                                                                                                            |
| `UNAVAILABLE` `CIRCUIT_OPEN`                          | `GraphTransportError`       | yes                                      | `GrpcGraph`'s circuit breaker is open                                                                                                                                                                                                                                                                                |
| `UNAVAILABLE` (no reason)                             | `GraphTransportError`       | yes                                      | `DefaultGraph`: a query overlapped a write being staged, twice                                                                                                                                                                                                                                                       |
| `RESOURCE_EXHAUSTED`, `ABORTED`                       | `GraphTransportError`       | yes                                      | gRPC status                                                                                                                                                                                                                                                                                                          |
| `INTERNAL`                                            | `GraphTransportError`       | only a stream cut before its first frame | a stream ended without its trailer, or a malformed answer                                                                                                                                                                                                                                                            |
| `PERMISSION_DENIED`, `DEADLINE_EXCEEDED`, other codes | `GraphTransportError`       | no                                       | gRPC status                                                                                                                                                                                                                                                                                                          |

Sources: `services/graph/errors.py` (reason to class), `services/graph/grpc_graph.py` · `GrpcGraph._transport_error` (gRPC status to class and `retryable`).

### Remote transport

`GrpcGraph` settings (source: `services/graph/grpc_graph.py` · `GrpcGraph`; `models/settings/client/client.py` · `ClientSettings`; env vars in [environment_variables.md](https://digitalkin.com/dev/environment_variables/index.md)):

| Setting                                                     | Default                                                   | Configured by                                                             |
| ----------------------------------------------------------- | --------------------------------------------------------- | ------------------------------------------------------------------------- |
| Deadline of a unary call, all attempts and backoff included | 30 s                                                      | `GrpcGraph(timeout=)`, else `CLIENT_TIMEOUT`                              |
| Deadline of a stream, import or export                      | 300 s                                                     | `GrpcGraph(stream_timeout=)`                                              |
| Retries                                                     | 2, on `UNAVAILABLE` only, backoff 50 ms doubled per retry | `CLIENT_MAX_RETRIES`, `CLIENT_BACKOFF_BASE_MS`                            |
| Circuit breaker (per process, service `GraphService`)       | opens after 5 failures, half-open probe after 30 s        | `CLIENT_CIRCUIT_BREAKER_FAIL_MAX`, `CLIENT_CIRCUIT_BREAKER_RESET_TIMEOUT` |
| Request size                                                | 3.5 MiB, lower only                                       | `GrpcGraph(max_request_bytes=)`                                           |

`DEADLINE_EXCEEDED` is never retried. A stream is retried only before its first frame; an import is never replayed by the client. Only `UNAVAILABLE`, `UNKNOWN` and `INTERNAL` count as breaker failures; a retried call whose shared deadline runs out counts one failure, and so does a stream closed before its trailer.

## Limits

Values of the local engine (`EmbeddedLimits`, mirrored by `tests/shared/limits.json`). The graph service sends the limits that apply to the caller: `(await handle.get(limits=True)).limits`. Source paths below are relative to `src/digitalkin/services/graph/` unless they name the proto.

### Request and write limits

| Limit                             | Value                                                                                                                                                                                              | Over it                                                                        | Source                                                                                        |
| --------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------ | --------------------------------------------------------------------------------------------- |
| Request size                      | 3 670 016 B (3.5 MiB); lower with `GrpcGraph(max_request_bytes=)` or `DefaultGraph(limits=graph_messages_pb2.GraphLimits(max_request_bytes=))` (the proto message, not the client model)           | `REQUEST_TOO_LARGE`; out-of-range setting: `ValueError`                        | `graph_strategy.py` · `GraphStrategy.max_request_bytes`                                       |
| Operations per patch              | 1000                                                                                                                                                                                               | `GraphInvalidRequestError` (proto), `PATCH_TOO_LARGE`                          | `embedded/limits.py` · `EmbeddedLimits.max_operations_per_patch`                              |
| Delta of a patch or SPARQL update | 50 000 triples and 64 MiB of N-Triples text (a line and its newline per triple), after each operation; a pattern reads at most 50 000 stored triples, a patch 200 000 in all                       | `PATCH_TOO_LARGE`                                                              | `EmbeddedLimits.max_delta_triples`, `max_delta_bytes`; `embedded/delta.py` · `DeltaBuilder`   |
| SPARQL update                     | its `WHERE` matches at most 50 000 solutions; each side builds at most 50 000 triples, every filled-in template triple counted, duplicates included, and its N-Triples text counted as it is built | `PATCH_TOO_LARGE`                                                              | `embedded/writes.py` · `WriteMixin._update_step`                                              |
| Ontology document                 | 200 000 statements                                                                                                                                                                                 | `PATCH_TOO_LARGE`                                                              | `EmbeddedLimits.max_ontology_triples`; `embedded/bindings.py` · `BindingsMixin._pin_ontology` |
| Batch                             | 2 to 16 distinct graphs, 1000 operations in all, `expected_version` ≥ 1 when given                                                                                                                 | `GraphInvalidRequestError`; `BATCH_DUPLICATE_GRAPH`; `PATCH_TOO_LARGE`         | proto `ApplyBatchRequest`; `embedded/writes.py` · `WriteMixin._batch_plan`                    |
| SPARQL update text                | 262 144 characters                                                                                                                                                                                 | `GraphInvalidRequestError`                                                     | proto `PatchBody.sparql_update`                                                               |
| Idempotency key                   | 16 to 128 characters                                                                                                                                                                               | `GraphInvalidRequestError`                                                     | proto `idempotency_key`                                                                       |
| Literal                           | 65 536 characters (code points), language tag 35                                                                                                                                                   | `GraphInvalidRequestError` in a patch; `LITERAL_FORMAT` in import, update, pin | proto `Literal`; `embedded/rdf.py`                                                            |
| Integer / decimal literal         | 64-bit signed / 18 digits after the point, below 10^20                                                                                                                                             | client `GraphInvalidRequestError` (integer only); engine `LITERAL_FORMAT`      | `client/terms.py` · `WireInt.check`; `xsd.py`                                                 |
| IRI / blank node label            | 4096 / 256 characters, not empty                                                                                                                                                                   | `GraphInvalidRequestError`                                                     | proto `Term`                                                                                  |
| `graph_id`                        | 1 to 255 characters, no control character, no `/`                                                                                                                                                  | `GraphInvalidRequestError`                                                     | proto `GraphRef.graph_id`                                                                     |
| Version numbers                   | 0 to 2^53 − 1 (JS safe integers)                                                                                                                                                                   | `GraphInvalidRequestError`                                                     | `client/terms.py` · `WireInt.check`; `embedded/base.py` · `EmbeddedBase._check_versions`      |
| ACL entries, `gate_ids` per call  | 64 each                                                                                                                                                                                            | `GraphInvalidRequestError`                                                     | proto                                                                                         |
| Snapshot label                    | 1 to 128 characters                                                                                                                                                                                | `GraphInvalidRequestError`                                                     | proto `SnapshotRequest.label`                                                                 |

### Query limits

| Limit                                   | Default                                                             | Maximum                                                                                                                          | Over it                                                                                                                                                                                                                                                                                 | Source                                                                                                                                             |
| --------------------------------------- | ------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------- |
| `timeout` (one request)                 | 5 s                                                                 | 30 s                                                                                                                             | `QUERY_TIMEOUT`; above 30 s `GraphInvalidRequestError`                                                                                                                                                                                                                                  | `embedded/query.py` · `QueryMixin._query_stream`                                                                                                   |
| Named query timeout                     | request, else `budget_ms`, else 5 s                                 | 30 s                                                                                                                             | `QUERY_TIMEOUT`                                                                                                                                                                                                                                                                         | `EmbeddedLimits.named_query_budget_ms`; `embedded/query.py` · `QueryMixin._named`                                                                  |
| Rows per request (`page_size`)          | 10 000                                                              | 100 000                                                                                                                          | truncated (`MAX_ROWS`); above: `GraphInvalidRequestError`                                                                                                                                                                                                                               | `embedded/query.py` · `QueryMixin._row_frames`                                                                                                     |
| Bytes per request (`max_bytes`)         | 4 MiB                                                               | 64 MiB                                                                                                                           | truncated (`MAX_BYTES`) before the first row that does not fit, the first one included: a solution counts its encoded `Solution` plus 4 bytes, a TSV or JSON document its UTF-8 text (head always sent), a CONSTRUCT or DESCRIBE its N-Triples lines; above: `GraphInvalidRequestError` | `embedded/query.py` · `QueryMixin._collect_rows`                                                                                                   |
| Solution page                           | 1000 rows and one 1 MiB frame (1 MiB less 1 KiB)                    | a solution larger than a frame: `QUERY_RESULT_TOO_LARGE`                                                                         |                                                                                                                                                                                                                                                                                         | `EmbeddedLimits.page_rows`; `embedded/query.py` · `QueryMixin._solution_frames`                                                                    |
| CONSTRUCT / DESCRIBE kept by the client | `query` and `queries.run`: `max_bytes` or 4 MiB; `construct`: 4 MiB | 64 MiB                                                                                                                           | `QUERY_RESULT_TOO_LARGE`                                                                                                                                                                                                                                                                | `client/knowledge_graph.py`; `client/registries.py` · `NamedQueries.run`                                                                           |
| Query text                              |                                                                     | 16 384 characters                                                                                                                | `GraphInvalidRequestError`                                                                                                                                                                                                                                                              | proto `QueryRequest.sparql`                                                                                                                        |
| Nesting of a query, gate or update      |                                                                     | `(`, `{`, `[` 64 deep (outside strings, IRIs, comments); `STR`, `isIRI`, `isURI`, `isBLANK` 3 deep                               | `QUERY_REJECTED`, before parsing for the first                                                                                                                                                                                                                                          | `EmbeddedLimits.max_sparql_nesting`, `max_rewritten_nesting`; `embedded/rdf.py` · `EmbeddedSparql.nesting`; `checks.py` · `GraphChecks.cost_guard` |
| `REGEX` / `REPLACE` pattern             |                                                                     | a string literal of 256 UTF-16 code units, flags `i s m x q` (string literal), the structural rules of [Cost guard](#cost-guard) | `QUERY_REJECTED`                                                                                                                                                                                                                                                                        | `EmbeddedLimits.max_regex_chars`, `regex_flags`; `checks.py` · `GraphChecks`                                                                       |
| Bindings / parameters                   |                                                                     | 32, unique names                                                                                                                 | `GraphInvalidRequestError`                                                                                                                                                                                                                                                              | proto                                                                                                                                              |
| `over` handles                          |                                                                     | 16                                                                                                                               | `GraphInvalidRequestError`                                                                                                                                                                                                                                                              | proto `DatasetGraphs`                                                                                                                              |
| `GraphSelection`                        |                                                                     | 3 scopes, 100 `graph_uids`, 20 `responsible_user_ids`                                                                            | `GraphInvalidRequestError`                                                                                                                                                                                                                                                              | proto `GraphFilter`                                                                                                                                |
| Dataset                                 |                                                                     | 100 graphs, 10 M triples (a past version counts the larger of itself and the head)                                               | `DATASET_TOO_LARGE`                                                                                                                                                                                                                                                                     | `embedded/query.py` · `QueryMixin._check_dataset_caps`                                                                                             |
| Page token                              | issued only when truncated and the query has `ORDER BY`             | 2048 characters                                                                                                                  | forged or for another query: `QUERY_REJECTED`                                                                                                                                                                                                                                           | `embedded/query.py` · `QueryMixin._row_frames`                                                                                                     |

### Quotas and history

| Limit                          | Value                                                                                                                                   | Over it                                                                                                                | Source                                                                                                                                   |
| ------------------------------ | --------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------- |
| Triples per graph              | 10 000 000                                                                                                                              | `QUOTA_TRIPLES`                                                                                                        | `embedded/limits.py` · `EmbeddedLimits.max_triples_per_graph`                                                                            |
| Triples per organization       | 20 000 000                                                                                                                              | `QUOTA_TRIPLES`                                                                                                        | `EmbeddedLimits.max_triples_per_organization`                                                                                            |
| Graphs per scope (one context) | 100                                                                                                                                     | `QUOTA_GRAPHS`                                                                                                         | `EmbeddedLimits.max_graphs_per_scope`                                                                                                    |
| Import, as sent and inflated   | 256 MiB                                                                                                                                 | `PATCH_TOO_LARGE` (`An import holds at most 268435456 bytes`); a `declared_bytes` other than what arrives: `RDF_PARSE` | `EmbeddedLimits.max_import_bytes`; `embedded/transfer.py`                                                                                |
| MERGE import                   | 500 000 statements                                                                                                                      | `PATCH_TOO_LARGE`, hint: import with REPLACE                                                                           | `EmbeddedLimits.max_import_merge_triples`; `embedded/transfer.py` · `TransferMixin._import_triples`                                      |
| Upload chunk                   | 1 MiB                                                                                                                                   |                                                                                                                        | `EmbeddedLimits.chunk_bytes`; `graph_strategy.py` · `GraphStrategy.split_chunks`                                                         |
| Versions                       | every version from 1 to the head is kept; `versions_retained` (1000) is a floor, never a cap                                            | not reached: `VERSION_CONFLICT`                                                                                        | `EmbeddedLimits.versions_retained`; `embedded/journal.py`                                                                                |
| Past-version read              | 1 000 000 triples (larger of the version and the head); 128 Mi characters of N-Triples for the past versions of one query; rebuild 10 s | `AT_VERSION_TOO_LARGE`                                                                                                 | `EmbeddedLimits.max_at_version_triples`, `max_at_version_chars`, `at_version_rebuild_ms`; `embedded/query.py` · `QueryMixin._past_store` |

### Gate registration limits

| Limit                                                                   | Value                                                                                                                | Over it                    | Source                                                       |
| ----------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------- | -------------------------- | ------------------------------------------------------------ |
| Gates per registration / call gates per call                            | 1 to 64 / 10                                                                                                         | `GraphInvalidRequestError` | proto `RegisterGatesRequest`, `ApplyPatchRequest.call_gates` |
| `gate_id`                                                               | `^[A-Z0-9][A-Z0-9_-]*(:[A-Za-z0-9_.-]+)?$`, 128 characters                                                           | `GraphInvalidRequestError` | proto `GateDefinition.gate_id`                               |
| `query_id`                                                              | `^[A-Za-z][A-Za-z0-9_.-]*$`                                                                                          | `GraphInvalidRequestError` | proto `NamedQuery.query_id`                                  |
| `graph_patterns`                                                        | 16                                                                                                                   | `GraphInvalidRequestError` | proto `GateDefinition`                                       |
| Measure at registration (opt-in, `EmbeddedGraphDb(measure_gates=True)`) | each gate on a 50 000-node graph (99 915 triples), at the edit stage, against its budget capped at its class default | `GATE_DEFINITION_INVALID`  | `embedded/bench.py` · `GateBench.measure`                    |

Gate budgets, `max_rows` and the LOCAL batch threshold are in [Gates](#gates).

## Local engine

`DefaultGraph` runs the whole contract in process on a pyoxigraph store. `ServicesConfig` in local mode builds one `EmbeddedGraphDb` and hands it to every `DefaultGraph` of that configuration, so the callers of one server or test share one database (source: `services/services_config.py` · `ServicesConfig.__init__`).

```python
from agentic_mesh_protocol.common.v1 import common_enums_pb2
from digitalkin.services.graph import DefaultGraph, EmbeddedGraphDb

db = EmbeddedGraphDb()
alice = KnowledgeGraph(DefaultGraph(
    "missions:m1", "setups:s1", "setup_versions:sv-0000000001",
    user_id="users:alice", organization_id="organizations:acme-00000000",
    org_role=common_enums_pb2.ORG_MEMBER, db=db,
))
```

Several `DefaultGraph` over one `db` with different identities simulate several users. `limits=` overrides `EmbeddedLimits` field by field (0 keeps the default).

What it simulates: the per-action ACL, the graph map and `GraphSelection` caps, compare-and-set, idempotency (50 000 keys, oldest evicted), `ApplyBatch`, the version journal, named queries, custom gates, the strict built-in gates compiled at `PinOntology`, the cost guard, query timeouts, and the limits above with the service's reasons, messages and hints, every version kept (source: `services/graph/embedded/strategy.py`).

What it does not:

- SHACL shapes (compile them to gates, see [Rules](#rules-shacl-compiled-to-gates));
- billing, and the heavy-work slots of a shard (a retryable `SHARD_UNAVAILABLE`, not a refusal);
- `SCHEMA_LOCKED` and `FUNCTIONAL_PROPERTY`, which the service does not send either;
- Filesystem sources and destinations (`FileRef`, `to_filesystem`, `file_id`) and zstd: `GraphUnsupportedError`;
- membership of a user in the organization (no directory).

Where it decides differently from the service:

- the nodes a write touches are both ends of every changed triple, blank nodes included; the service takes the IRI subjects (for a PATH gate, the subjects of the added triples), and a PATH gate runs here over the whole graph (source: `services/graph/embedded/writes.py` · `WriteMixin._gate_report`);
- `$this` is not a focus variable here: a LOCAL gate names `$focus` (the service binds either);
- node by node, a `$focus` named only in a `FILTER` or `MINUS` errors the gate (fail closed): pyoxigraph binds it by substitution, which needs it in scope; the service writes the IRI into the text (source: `EmbeddedGates._query`);
- an `ASK` gate's verdict counts its failing nodes in `row_count` and carries no rows; the service adds an `{ask, focus}` row per failing node;
- a regex the scan accepts is not compiled before it runs: the service also compiles it with JavaScript's `RegExp` (flag `u`) and refuses what that engine rejects ("syntax error ()"), a check bound to that engine and its wording (source: `services/graph/checks.py` · `GraphChecks._regex_scan`);
- a template triple written twice in one template of a SPARQL update counts once, and the blank nodes a template creates are labelled by pyoxigraph, so their bytes differ from the service's (source: `WriteMixin._update_step`);
- an empty ontology document is not refused `EMPTY_IMPORT`: it fails on its hash or its profile (source: `services/graph/embedded/bindings.py` · `BindingsMixin._pin_ontology`);
- the `at_version` character cap counts each past graph once rebuilt, not along the rebuild (source: `services/graph/embedded/query.py` · `QueryMixin._past_store`); `DiffVersions` has no character cap here;
- a query nested deeper than about 36 groups, up to the 64 the service accepts, is refused `QUERY_REJECTED` ("the cost guard cannot analyze this query"): the guard's parser, rdflib, runs out of recursion. The strict xfail `guard-nesting-64` records it;
- a free query over strict graphs is not checked against their ontologies: the service refuses `QUERY_REJECTED` a predicate or class the ontologies do not declare, constants bound to a variable by `VALUES`, `BIND`, `=` or `IN` included ("predicate is not declared by the ontology"); here the query runs and matches nothing for it.

Lengths the service counts in UTF-16 code units (a regex pattern, the N-Triples text of a delta or of a rebuilt version, a gate hint) are counted the same way here. The proto rules (literal, IRI, SPARQL text) count code points on both sides.

Execution: every RPC validates a copy of its request, then runs in a worker thread under the db lock. A query takes the lock only to resolve its dataset, then evaluates on an engine thread without it, so a query past its deadline blocks no other call. Patches, updates, restores and imports compute deltas on the live store; only a past-version read rebuilds that version, in a store that lives as long as the query. `content_sha256` is computed lazily: on a write when the graph holds at most 1000 triples, and by `versions.list` or `snapshot` when it holds at most 250 000; above, it is left unset (source: `services/graph/embedded/journal.py` · `JournalMixin._stamp`).

### Admission

| Setting                        | Default | Behaviour                                                                                                                                             | Source                               |
| ------------------------------ | ------- | ----------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------ |
| `EmbeddedGraphDb.engine_slots` | 8       | queries running at once                                                                                                                               | `embedded/db.py` · `EmbeddedGraphDb` |
| `engine_queue`                 | 32      | queries waiting in arrival order; the next one: `GraphTransportError("UNAVAILABLE", reason="SHARD_UNAVAILABLE", retryable=True)`                      | same                                 |
| `org_places`                   | 3       | once every slot is taken, an organization already holding 3 places (running, queued or held) is refused `SHARD_UNAVAILABLE` at once; the others queue | same                                 |
| `overdue_hold_s`               | 300 s   | a query cut by its deadline keeps its slot until its thread returns or this elapses; then the slot counts as free while the thread may still run      | same                                 |

A queued query whose own deadline passes gets `QUERY_TIMEOUT` ("waiting for an engine slot"). A query that overlaps a write being staged on its dataset runs once more, then raises a retryable `UNAVAILABLE`.

## Agent toolkit

`GraphTools` (`community/agno/toolkits/graph/`) gives an agent ten tools over `context.graph`: `describe`, `search`, `edit`, `validate`, `inspect`, `import_graph`, `export_graph`, `schema`, `define_rules`, `drop_graph`. It is opt-in: `DefaultToolkits.build(context, graph=True, graph_options={...})`. A refusal never raises: it returns an envelope whose `metadata.refusal` holds `family`, `reason`, `message`, `detail`, `hints`, `closest`, `gates`, `problems`, `versions` and `patch` (the proposed fix). Its `mission` scope is the personal graph; `per_mission_graphs=True` prefixes the graph id with a short stable mission key. `role_policy=RolePolicy(...)` can only narrow what the service allows (`ROLE_DENIED`).

`drop_graph(graph_id, expected_version, scope="user")` calls `GraphHandle.drop` (`DropGraph`): the graph is unreachable at once, the purge is asynchronous, and the answer is `{graph, scope, dropped_version, purge_pending}` (`scope` is the scope really addressed). `expected_version` is required: nothing is dropped when the head moved (`VERSION_CONFLICT`). It needs `ARCHIVE`: on an organization graph, its responsible user or `ORG_ADMIN`, else `NOT_RESPONSIBLE`. The handle gives the call one idempotency key and a transport retry resends the same request, so a drop whose answer is lost is replayed, not applied twice. `RolePolicy` has no per-action right: a drop needs `write`. Refusals of a drop add a hint for `GRAPH_NOT_FOUND`, `GRAPH_PURGING` (already dropped), `VERSION_CONFLICT`, `NOT_RESPONSIBLE` and `ROLE_DENIED` (source: `community/agno/toolkits/graph/writing.py` · `Writer.drop`; `community/agno/toolkits/graph/refusal.py` · `Hints.drop`; `community/agno/toolkits/graph/roles.py` · `RolePolicy.WRITES`).

`edit`, `validate` and `schema` check every operation before sending anything. A refusal names the first refused operation; `problems` lists each one with `operation` (its index in the patch; none for `schema`), `field` (the input path, e.g. `add_triples[2].object`), `predicate`, `value` (cut at 500 characters) and its reason, while the message stays static. `validate` then sends nothing: the gates of the other operations would judge another change. `schema` follows `iri_policy` like `edit` (source: `community/agno/toolkits/graph/text.py` · `Problems`; `community/agno/toolkits/graph/writing.py` · `Writer.operations`; `community/agno/toolkits/graph/schema.py` · `SchemaWriter.operations`).

A dry run (`import_graph(dry_run=True)`, `validate` of a graph not created yet) answers `passes`; when a blocking gate fails, `passes` is false and `findings` holds `gates`, `problems` and `patch` as `validate` gives them (source: `community/agno/toolkits/graph/writing.py` · `Writer.written`, `Writer.validate_new`).

`inspect` locates each term in subject and object position; in predicate position it probes, on a strict graph, only the properties the ontology declares and the `rdf`, `rdfs`, `owl` and `xsd` terms, because the service refuses a whole query that binds a class or an instance to a predicate variable (source: `community/agno/toolkits/graph/inspection.py` · `Inspector.uses`).

`import_graph` reads `turtle`, `ntriples`, `nquads` and `trig`, what the service reads. A bare transport `NOT_FOUND`, which the Filesystem relay answers for an unknown `file_id`, is family `not_found`, reason `NOT_FOUND`; the summary of `export_graph` names the exported version (source: `community/agno/toolkits/graph/transfer.py` · `Transfer`; `community/agno/toolkits/graph/refusal.py` · `Refusal.failure`).

| Limit                                 | Default                                                                                                       | Option                               | Source                                                                                  |
| ------------------------------------- | ------------------------------------------------------------------------------------------------------------- | ------------------------------------ | --------------------------------------------------------------------------------------- |
| `describe` answer                     | 2000 tokens (characters / 4), cut parts named in `truncated`; `budget_tokens` at least 1, else `OUT_OF_RANGE` | `describe_budget=`, `budget_tokens=` | `community/agno/toolkits/graph/kit.py` · `GraphTools`; `reading.py` · `Reader.describe` |
| Rendered view                         | 8000 characters                                                                                               | `view_chars=`                        | same                                                                                    |
| `search` page                         | `limit` (100), at most 1000 rows; up to 100 `graph_ids`                                                       | `max_search_rows=`                   | `kit.py` · `GraphTools.search`; `reading.py` · `Reader.page_rows`                       |
| Query answer kept                     | 4 MiB                                                                                                         | `max_result_bytes=`                  | `kit.py` · `GraphTools`                                                                 |
| Inline import / inline export read    | 262 144 B; above, use `file_id` / `destination="file"`                                                        | `inline_import_bytes=`               | `kit.py`; `transfer.py`                                                                 |
| Inline export                         | 200 triples; `max_triples` at least 1, else `OUT_OF_RANGE`                                                    | `max_triples=`                       | `kit.py` · `GraphTools.export_graph`; `transfer.py` · `Transfer.dump`                   |
| Literal shown                         | 500 characters, then `…(+n)`                                                                                  |                                      | `text.py`                                                                               |
| Incoming references read on a removal | 900                                                                                                           |                                      | `writing.py` · `Writer.INCOMING`                                                        |
| Schema read of an open graph          | 5000 rows                                                                                                     |                                      | `catalog.py`                                                                            |
| `schema_mode="strict"`                | needs `ontology_sha256`                                                                                       |                                      | `kit.py` (`ValueError`)                                                                 |

## Tests

`KnowledgeGraph(DefaultGraph(...))` runs the whole client in process. The client tests run on `DefaultGraph` and on `GrpcGraph` against an in-process `GraphServicer` wrapping the same engine (source: `tests/services/graph/client/conftest.py` · `kind`). What the parity tests prove is in [Parity with the graph service](#parity-with-the-graph-service). The graph tests need no Redis:

```bash
uv run pytest tests/services/graph -q                  # client, local engine, rules, contract
uv run pytest tests/services/graph -m "not grpc" -q    # local engine only (no GrpcGraph leg)
uv run pytest -m service_knowledge_graph -q            # every graph test, the toolkit included (benchmarks skip)
```

Backends, the live shard (`DK_GRAPH_LIVE_TARGET`), the shared corpus and the benchmarks are in [Knowledge-graph tests](https://digitalkin.com/dev/testing/#knowledge-graph-tests).

## Model and design

### Scopes and rights

`Scope` has three members, the proto's: `SETUP_VERSIONS`, `USERS`, `ORGANIZATIONS`. There is no mission scope. A personal graph is keyed by (user, organization), an organization graph by organization, a setup graph by setup version (source: `services/graph/client/enums.py` · `Scope`; `services/graph/embedded/acl.py` · `AclMixin._target`).

Rights are per action (`VIEW`, `VIEW_CURRENT`, `EDIT`, `SET_CURRENT_VERSION`, `ARCHIVE`, `GRANT`, `SET_RULES`); no action implies another, except `VIEW` covers `VIEW_CURRENT` (the head only). `GraphInfo.caller_actions` lists what the caller holds. The matrix is the graph service's (DEV-1000), decided locally by `AclMixin._actions` and its refusals by `AclMixin._require`:

| Scope        | All actions                                             | Reads                                                                                                                           | An ACL entry can grant                  | Refused                                                                                                                                  |
| ------------ | ------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------- |
| Personal     | its user (the responsible), in the same organization    | organization members, when the graph is `INTERNAL` and an `org` or `role` entry names them                                      | `VIEW`, to the organization or a role   | a write by a reader: `READ_ONLY_SCOPE`; `set_responsible`: `ACTION_DENIED`                                                               |
| Organization | its responsible user, `ORG_ADMIN`                       | every member                                                                                                                    | `VIEW` or `EDIT`, to a role or a person | a member's `EDIT` without an entry: `ROLE_DENIED`; `SET_CURRENT_VERSION`, `ARCHIVE`, `GRANT`, `SET_RULES` by a member: `NOT_RESPONSIBLE` |
| Setup        | the setup owner and `ORG_ADMIN`, on the current version | other members of the setup's organization; another organization `VIEW_CURRENT` only, when the setup is public or shared with it | nothing (no entries)                    | a write by others or on a past version: `SETUP_VERSION_READ_ONLY`; history by another organization: `ACTION_DENIED`                      |

A past setup version keeps its reads only. A `READ_ONLY` graph refuses every action but reads (`READ_ONLY_SCOPE`). An unreadable graph is `GRAPH_NOT_FOUND`, never a permission error. The creator of a graph is its responsible user; for a setup graph it is the setup owner (source: `services/graph/embedded/writes.py` · `WriteMixin._new_record`).

### One graph per scope and ACL; reads join graphs

A graph has one scope, one ACL and one version line. A write addresses one graph (`patch`, `load`, `restore`, `rules.set`), or 2 to 16 distinct graphs of one organization all or nothing (`batch`). Data that needs different readers or writers goes to different graphs; associations across them are made at read time. A query reads a dataset of graphs from any scopes the caller can read: up to 16 handles (each at the head or a past version) or a `GraphSelection` resolved at the heads, capped at 100 graphs and 10 M triples. The dataset graphs are both the union default graph and named graphs (source: `services/graph/embedded/query.py` · `QueryMixin._execute`, `QueryMixin._check_dataset_caps`). The toolkit's `search` does the same with `<scope>:<graph_id>` names, for example a mission graph joined with a reference graph of the setup.

The code gives no reason for this model; it states the model only.

### Why a local engine

`DefaultGraph` is the same contract in process, for modules and tests that run without the graph service; it is the `local` strategy of `ServicesConfig` like `DefaultStorage` or `DefaultCost`. The alternative, a remote-only client, would leave local modules and the SDK's own tests without a graph. The cost is a second engine that must decide as the service does, hence the parity mechanisms below. Choices inside it, with the reasons the code gives:

- One database per services configuration, not per process: it replaced a process-wide singleton "so a server or a test builds its own" (source: `services/services_config.py` · `ServicesConfig.__init__`).
- Queries evaluate outside the db lock, so a query past its deadline blocks no other call; admission mirrors one shard of the service (source: `services/graph/embedded/strategy.py`; `services/graph/embedded/db.py` · `EmbeddedGraphDb`).
- No second copy of a graph: writes compute deltas on the live store (same source).
- `content_sha256` is lazy: "a write does not pay for it above a few triples, a caller that asks (`ListVersions`, `Snapshot`) does" (source: `services/graph/embedded/journal.py` · `JournalMixin._stamp`).
- Gate measurement at registration is off by default: "building that graph is slow" (source: `services/graph/embedded/db.py` · `EmbeddedGraphDb.measure_gates`).

### Parity with the graph service

The graph service is written in TypeScript and lives in another repository. What keeps `DefaultGraph` equal to it:

| Mechanism                                       | What it covers                                                                                                            | Backed by                                                                                                                                                                                                                                                                             |
| ----------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `tests/shared/limits.json`                      | every `EmbeddedLimits` number                                                                                             | `tests/services/graph/test_embedded_limits.py` fails when `EmbeddedLimits` differs from the file                                                                                                                                                                                      |
| Shared corpus `tests/shared/*.jsonl`            | `queries` (107, among them 48 guard cases), `verdicts` (31), `literals` (80), `hashes` (39), `acl` (1095), `digests` (15) | replayed on `DefaultGraph` by `tests/services/graph/test_shared_corpus.py` and `test_digests.py`; on every backend by `tests/services/graph/contract/test_corpus.py` (all but `digests`); one known local gap, a strict xfail: `guard-nesting-64` (see [Local engine](#local-engine)) |
| Generated cases                                 | `generated_verdicts.jsonl` (96), `generated_hashes.jsonl` (6), from the built-in schema                                   | `tests/services/graph/testing/test_shared_generated.py`                                                                                                                                                                                                                               |
| Contract tests `tests/services/graph/contract/` | each RPC and refusal on `default`, `grpc` and, when named, `live`                                                         | the `grpc` backend wraps the same engine: it proves the gRPC path adds and loses nothing, not equality with the service                                                                                                                                                               |
| Live shard                                      | the contract tests, the corpus, the generated cases and `test_kg_scenarios.py` against a real shard                       | only with `DK_GRAPH_LIVE_TARGET=host:port`; not collected without it, as in CI                                                                                                                                                                                                        |

Known departures of the live shard are strict xfails with a `BUG(back)` reason, four today: a bound GLOBAL gate listing `STAGE_EDIT` is ignored on writes; a bound GLOBAL gate listing no stage runs on every write; registered set ids are not `dk.gate-set.v2` / `dk.query-set.v2` yet; a LOCAL gate that does not project `?focus` is accepted (sources: `tests/services/graph/contract/test_gate_verdicts.py`, `test_set_ids.py`, `test_focus_projection.py`).

Asserted only in comments or in the corpus README, not checked in this repository:

- "decides like the graph service" or "same refusal as the service" for a behaviour no corpus case or contract test covers (`services/graph/embedded/strategy.py`, `services/graph/checks.py`, `services/graph/embedded/bindings.py`);
- equality with the service's own constants: the service does not replay `tests/shared` yet and checks nothing against `limits.json`; it holds hand-made copies of two digest vectors and some `rdfc10-xsd` values ([DEV-988](https://linear.app/digitalkin/issue/DEV-988));
- that the cost guard is a port of the service's `checkQuerySafety` (`services/graph/checks.py` · `GraphChecks`): the parity is the 48 guard cases, not the code;
- that the strict built-ins have the service's ids, rows and hints (`services/graph/embedded/strategy.py`): checked only when `tests/services/graph/test_kg_scenarios.py` runs against a live shard.

### Rules: SHACL compiled to gates

`DefaultGraph` does not evaluate SHACL shapes (source: `services/graph/embedded/strategy.py`). The SDK compiles them on the client: `RuleCompiler.compile` (`services/graph/rules/compiler.py`) turns a strict OWL ontology, SHACL Core and SHACL-SPARQL into SPARQL gates with stable ids, a LOCAL / PATH / GLOBAL class, a severity and a budget each (at most the class default, as the service caps it), plus the strict built-ins (closed vocabulary, domain, range, cardinality, functional, acyclic on any property typed with a class named `AcyclicProperty` unless `acyclic_marker` says otherwise) and the `rdfs:subClassOf*` closure. Every gate passes the function matrix (`QUERY_FUNCTION_UNSUPPORTED` otherwise); a SHACL component the compiler does not support is refused (`DefinitionInvalidError`) or listed in `CompiledRules.skipped`. `DefaultGraph` compiles the strict built-ins of an ontology when it is pinned (source: `services/graph/embedded/bindings.py`). Rule folders (`RuleFolder`, `RulePinner`) keep gates, queries, views and test suites as `.sparql` and `.jsonl` files; a failing suite blocks the pinning. The compiled gates are `graph_messages_pb2.GateDefinition` messages, registered through the strategy (`kg.port`).

The alternative, an engine that evaluates shapes at write time, is what `DefaultGraph` lists as not enforced; the code gives no reason for the choice. What the compiled form gives, by construction: every rule is a gate with a class, a budget and a pass rule, run at the stages of [When a gate runs](#when-a-gate-runs), and the generated corpus replays each compiled gate (`tests/shared/generated_verdicts.jsonl`).

The stage rule: a gate without stages runs at every stage, except a custom GLOBAL gate, which runs in the audit only because "an unfocused gate reads the whole graph" (source: `services/graph/embedded/gates.py` · `EmbeddedGates.runs_at`). The live shard runs such a gate on every write: a strict xfail in `tests/services/graph/contract/test_gate_verdicts.py` records the departure and the audit-only decision (2026-12-11).

### Cost guard

`GraphChecks.cost_guard` (`services/graph/checks.py`) refuses, wherever the service applies it: `QUERY_REJECTED` for a query, a named query or the `WHERE` of a SPARQL update, `GATE_DEFINITION_INVALID` for a gate at registration or a call gate. It refuses:

- (a) a cartesian product: the patterns, `OPTIONAL`, `UNION`, `GRAPH ?g` and sub-queries of a block must share variables, and a nested block (`OPTIONAL`, `UNION` branch, `MINUS`, `EXISTS`) must share one with its surroundings; `VALUES`, `BIND`, `FILTER`, `MINUS` and blank nodes join nothing;
- (b) more than 3 patterns on three distinct variables (`?s ?p ?o`; a `*` / `+` closure between two variables counts as one);
- (c) a closure over a negated property set.

Before these, as the service orders them, the regex rules on every `REGEX` / `REPLACE`: its pattern and flags are string literals; the pattern holds at most 256 UTF-16 code units; the flags are among `i s m x q`; unless `q` makes it plain text, the pattern has no lookaround, no backreference, no nested quantifier (`(a+)+`), no repeated group of overlapping alternatives (`(a|ab)*`) and no unbalanced parenthesis. Then `STR`, `isIRI`, `isURI` and `isBLANK` nested more than 3 deep. A query lists every problem in `hints`; a gate or an update `WHERE` is refused with the first, no hints (source: `services/graph/checks.py` · `GraphChecks`). Ahead of parsing, `EmbeddedSparql.nesting` refuses a query, gate or update whose `(`, `{` and `[` nest more than 64 deep. A query the guard cannot analyze is refused, not run. `GraphChecks` holds the checks that need no server state as pure methods; `GrpcGraph` does not call them: the service decides.

### Content hashing

`GraphCanonicalizer` (`services/graph/canonical.py`) computes `rdfc10-xsd`: literals in canonical XSD form, RDFC-1.0 blank-node labels, each quad written as an N-Quads line escaped as rdf-canonize 5.0.0 does, lines sorted by code point (UTF-8 byte order, not JavaScript's UTF-16 sort), sha256 of the result. The reason given: "two graphs that hold the same information hash the same, whatever the blank node labels, the order of the triples or the way their numbers are written", and the algorithm is the contract the service replays. It names a pinned ontology (`urn:dk:onto:<sha256>`) and gives `VersionInfo.content_sha256`. Test vectors: `tests/shared/hashes.jsonl`, `generated_hashes.jsonl`. Registered gate and query sets are identified by `dk.gate-set.v2` / `dk.query-set.v2` digests (`services/graph/digests.py`, vectors in `tests/shared/digests.jsonl`).
