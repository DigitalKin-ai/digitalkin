# Knowledge graph

`KnowledgeGraph` is the typed client of the graph service for module authors, and it is what `context.graph` is. It
wraps the strategy of the module (remote `GrpcGraph` or local `DefaultGraph`, chosen by the services configuration) and
exposes Python types only: no protobuf message appears in a signature. The raw strategy stays reachable as
`context.graph.port`, and `ModuleContext.cleanup()` closes it.

```python
from digitalkin.services.graph.client import IRI, KnowledgeGraph, Literal, Patch, SchemaMode

kg = context.graph                     # a KnowledgeGraph
kg = KnowledgeGraph(strategy)          # the same, over any GraphStrategy (tests, scripts)
EX = "http://example.org/"
```

## Addressing a graph

A graph is named by a scope and an id. `KnowledgeGraph` gives a `GraphHandle`; every operation on one graph hangs off it.

```python
notes = kg.personal("notes")                 # the caller's own graph
shared = kg.organization("playbook")         # the caller's organization
setup = kg.setup("config")                   # the setup the task runs (setup_id= / version_id= for another)
same = kg.handle(notes.ref)                  # from a ready-made GraphRef
```

A handle is cheap and holds no state: create it before the graph exists.

## Terms and patches

`IRI`, `BlankNode` and `Literal` are frozen values. A Python value becomes a typed literal: `int` is `xsd:integer`,
`float` `xsd:double`, `Decimal` `xsd:decimal`, `bool` `xsd:boolean`, `date`, a timezone-aware `datetime`, and a `str`
a plain string (`Literal("chat", lang="fr")` for a language tag). A naive `datetime` is refused. A bare `str` is always
a literal: wrap IRIs in `IRI(...)`.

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

Build large patches with `add_many(iterable)`: chaining `add` copies the operations each time. `Patch.sparql("INSERT
DATA {...}")` sends a SPARQL Update instead (not mixable with operations).

## Writes

All writes are atomic and gated. `expected_version` is the compare-and-set token (`VersionConflictError` carries
`expected_version` and `actual_version`).

```python
await notes.patch(patch, expected_version=result.version)
await notes.patch(patch, dry_run=True)                       # gates, CAS and quotas only
check = await notes.validate(patch)                          # verdict, never raises on a failing gate
audit = await notes.validate()                               # whole-graph audit
await notes.load(turtle_bytes, format=RdfFormat.TURTLE, mode=ImportMode.MERGE)
await kg.batch(                                              # 2 to 16 graphs, all or nothing
    notes.bind(patch_a, expected_version=3), shared.bind(patch_b, expected_version=7)
)
```

Every write carries an idempotency key, a fresh UUIDv4 per call. To make a retry safe, pass your own
(16 to 128 characters): the second call returns the stored result with `idempotent_replay=True`.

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

`check_only=True` parses and checks the query without running it: the stream opens with its `header` (form,
variables) and delivers no row. `follow=False` reads one page and leaves the cursor in `rows.trailer.next_page_token`;
pass it back as `page_token=` to read the next page (`kg.queries.run` takes the same two arguments).

`over` takes handles (`notes.at(3)` reads version 3) or a `GraphSelection(scopes=(Scope.USERS,), prefix="proj-")`
picked from the graph map. A query with an `ORDER BY` that hits a cap continues on its own, page after page, until
`max_rows` rows were delivered; without `ORDER BY` the server cannot continue and `rows.truncated` is set.
Entering the `async with` sends the request and reads the header, so a refusal raises there.

## Nothing holds a whole graph

The client keeps what a query answers and nothing more. A row stream holds the page in flight (`page_size`, at most
`max_rows` in all). A CONSTRUCT or DESCRIBE document is the one result kept whole, and it is capped: `construct`
takes `max_bytes` (4 MiB by default) and `query` caps the document at its `max_bytes`; a result over the cap raises
`QUERY_RESULT_TOO_LARGE` while it streams, never after it was gathered. An export is read chunk by chunk
(`async for`): write the chunks out or fold them, or let the server write a Filesystem file with
`export(format=..., to_filesystem=True, file_name=...)` (`chunks.trailer.file_id` names it). Listings (`graphs`,
`versions.list`, `gates.list`, `queries.list`) fetch a page at a time; `graph_page` reads one page and its total.
Loading takes bytes you already hold, an iterable of chunks (sync or async) or a `FileRef`: prefer the last two
for a large document. `ontologies.get(content=True)` returns a pinned ontology whole: an ontology is a schema, not
data.

## Streams close themselves

`query`, `export` and `versions.diff` return async context managers. Leaving the block, a `break`, an exception or a
cancellation closes the underlying call.

```python
async with notes.export(format=RdfFormat.TURTLE) as chunks:
    async for data in chunks:               # one chunk at a time
        sink.write(data)
print(chunks.trailer.sha256)

async with notes.versions.diff(from_version=2, to_version=5) as changes:
    async for change in changes:            # Change(kind=ADDED|REMOVED, triple=Triple(...))
        ...
```

## Listings

Listings are async iterators that fetch pages as you consume them (`page_size=` to tune).

```python
async for info in kg.graphs(prefix="proj-", stats=True):     # the graph map, never triples
    print(info.ref.graph_id, info.version, info.triple_count)
async for version in notes.versions.list(): ...
async for event in notes.acl.history(): ...
async for gate in kg.gates.list(gate_set_sha256=sha): ...
async for query in kg.queries.list(sha): ...
```

## Versions, ACL, rules, registries

| Area | Calls |
|---|---|
| `notes.versions` | `list`, `oldest_restorable`, `diff`, `restore`, `snapshot` |
| `notes.acl` | `get`, `set`, `set_responsible`, `history` |
| `notes.rules` | `set` (ontology, gate set), `clear_gate_set` |
| `kg.ontologies` | `pin` (the hash is computed when `expected_sha256` is omitted), `get` |
| `kg.gates` | `register`, `list` |
| `kg.queries` | `register`, `list`, `get`, `run` |

```python
sha = (await kg.gates.register([gate])).gate_set_sha256
await notes.rules.set(expected_version=4, gate_set_sha256=sha)
set_ = await kg.queries.register([NamedQuery(query_id="by_name", sparql="SELECT ?s ?n WHERE { ... }")])
async with kg.queries.run(set_.query_set_sha256, "by_name", over=[notes], parameters={"n": "Ada"}) as rows: ...
```

`acl.set` and `acl.set_responsible` read the current ACL version when `expected_acl_version` is not given.

### When a gate runs

A gate runs at the stages it lists (`stages`, `@stages` in a rule file). Without any, it runs at every stage, except a
bound GLOBAL gate: without `$focus` it reads the whole graph, so it runs in the audit only (`validate()` with no patch,
`rules.set`). Listing `STAGE_EDIT` makes it run on every write, on the GLOBAL budget. Built-ins run on every write, and
a call gate on its call.

An invariant over the whole graph that must refuse a write starts from `$focus`, the node the write touches, and reaches
the rest of the graph through the indexes: its cost follows the write, not the graph.

| Invariant | Gate |
|---|---|
| Unique value | `SELECT ?focus WHERE { GRAPH {{data}} { ?focus ex:email ?e . ?other ex:email ?e FILTER(?other != ?focus) } }` |
| One instance of a class | `SELECT ?focus WHERE { GRAPH {{data}} { ?focus a ?c . ?other a ?c FILTER(?c = ex:Root && ?other != ?focus) } }` |
| At most N instances | `SELECT ?focus WHERE { GRAPH {{data}} { ?focus a ex:Seat } { SELECT (COUNT(?s) AS ?n) WHERE { GRAPH {{data}} { ?s a ex:Seat } } } FILTER(?n > 10) }` |

Two patterns that share no variable are a cartesian product, which the cost guard refuses: join them on a variable, as
`?c` above. A whole-graph check that stops at its first match (at least one instance, like the built-in `NON-EMPTY`)
lists `STAGE_EDIT`. Anything else stays in the audit: the write passes and the audit reports it.

## Errors

Exceptions, not result types. The SDK exceptions come through unchanged: `GraphServiceError` subclasses for in-band
refusals (`GateViolationError.gate_report`, `VersionConflictError.actual_version`, ...), `GraphInvalidRequestError`,
`GraphUnsupportedError` and `GraphTransportError` (`code`, `reason`, `retryable`), all `KnowledgeGraphError`.
`GraphHandle.get` returns `None` for an absent graph; a failing validation is a `ValidationResult` (`ok` is false).

## Local engine admission

Query admission mirrors one shard of the graph back: `EmbeddedGraphDb.engine_slots` (8) queries run and `engine_queue` (32)
wait; the next one raises `GraphTransportError("UNAVAILABLE", reason="SHARD_UNAVAILABLE", retryable=True)`. A queued
query whose own deadline passes gets `QUERY_TIMEOUT`. A running query cut by its deadline keeps its slot until its thread
returns or `overdue_hold_s` (300 s) elapse; after that the slot counts as free although the thread may still run.

The places are shared per organization (`org_places`, 3): while a slot is free an organization takes it; once all are
taken, an organization already holding 3 places (running, queued or held) is refused `SHARD_UNAVAILABLE` at once and the
others queue.

## Local engine decisions

The local engine decides like the TypeScript graph service; the numbers are `EmbeddedLimits`
(`services/graph/embedded/limits.py`), mirrored by `tests/shared/limits.json`.

- **Cost guard** (`GraphChecks.cost_guard`), the graph service's, wherever the service applies it: `QUERY_REJECTED` for a
  query, a named query or the WHERE of a SPARQL update, `GATE_DEFINITION_INVALID` for a gate at registration or a call
  gate. It refuses (a) a cartesian product: the patterns, OPTIONAL, UNION, `GRAPH ?g` and sub-queries of a block share
  variables, a nested block (OPTIONAL, UNION branch, MINUS, EXISTS) shares one with its surroundings, and VALUES, BIND,
  FILTER, MINUS and blank nodes join nothing; (b) more than 3 patterns on three distinct variables (`?s ?p ?o`; a
  `*` / `+` closure between two variables counts as one); (c) a closure over a negated property set.
- **Gate budgets**: without `budget_ms` a gate has 250 ms (LOCAL), 1000 ms (PATH) or 10000 ms (GLOBAL), always enforced
  against `EmbeddedGraphDb.clock`; `max_rows` defaults to 20, 50 at most. `EmbeddedGraphDb(measure_gates=True)` also
  measures each gate at registration on a 100 000-triple graph (off by default: building it is slow).
- **`NOW()`** is accepted in a gate and replaced, before the query runs and at any depth, by the `evaluated_at` of the
  report as an `xsd:dateTime` literal; `EmbeddedGraphDb.now` is the injectable UTC wall clock. There is no `$now`
  variable: a substituted variable is not seen inside a subquery.
- Rebuilding a past version is stopped after 10 s: `AT_VERSION_TOO_LARGE`.
- `GraphChecks` (`services/graph/checks.py`) holds the checks that need no server state as pure methods; the remote client
  does not call them: the service decides.

## Tests

`KnowledgeGraph(DefaultGraph(...))` runs the whole client in process (pyoxigraph). The facade tests of the SDK
run on `DefaultGraph` and on `GrpcGraph` against an in-process `GraphServicer`.
