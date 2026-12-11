# Knowledge graph

`quickstart.py` pins `ontology.ttl` (compiled into built-in gates), creates a strict personal graph, writes a task, has an
undeclared property refused and queries the result, on the local engine.

```bash
uv run python examples/knowledge_graph/quickstart.py
```

## Tests

```bash
uv run pytest tests/services/graph -q                             # client, local engine, rules, contract
uv run pytest tests/services/graph/contract -m contract -q         # both strategies: DefaultGraph and GrpcGraph
uv run pytest tests/services/graph -m "not grpc" -q                # local engine only
uv run pytest tests/community/agno/toolkits -k graph -q            # GraphTools agent toolkit
uv run pytest tests/community/agno/toolkits/test_graph_tools_rules.py -q  # define_rules: LLM ontology + rules, user/org
uv run pytest tests/services/graph/test_shared_corpus.py -q        # corpus shared with the graph service (tests/shared)
uv run pytest tests/services/graph/contract/test_wire_int.py -q    # C-22 bounds (xfail = known gaps with the service)
uv run pytest tests/benchmarks/graph -m benchmarks -q              # timings, kept out of the unit leg
```

See `docs/knowledge_graph.md` for the client API.
