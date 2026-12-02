"""DefaultGraph: create, patch, CAS, idempotency, batch, validate, gates, history, ontologies."""

import pytest
from agentic_mesh_protocol.common.v1 import common_enums_pb2
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2
from agentic_mesh_protocol.pagination.v1 import pagination_pb2
from tests.services.graph.conftest import EX, Build, make

from digitalkin.services.graph import (
    BatchError,
    DefinitionInvalidError,
    GateViolationError,
    GraphAlreadyExistsError,
    GraphInvalidRequestError,
    GraphNotFoundError,
    IdempotencyKeyReusedError,
    OntologyError,
    QuotaExceededError,
    VersionConflictError,
    VersionNotRestorableError,
)
from digitalkin.services.graph.canonical import GraphCanonicalizer

USERS = graph_enums_pb2.USERS


async def create(g, graph_id="g", scope=USERS, **kw):
    kw.setdefault("schema_mode", graph_enums_pb2.OPEN)
    return (await g.create_graph(graph_dto_pb2.CreateGraphRequest(ref=Build.ref(graph_id, scope), **kw))).graph


class TestCreateAndMap:
    async def test_create_get_and_defaults(self, alice) -> None:
        info = await create(alice)
        assert info.version == 1
        assert info.status == graph_enums_pb2.ACTIVE
        assert info.visibility == common_enums_pb2.PRIVATE
        assert info.responsible_user_id == "users:alice"
        assert info.graph_iri.startswith("urn:dk:graph:")
        details = await alice.get_graph(graph_dto_pb2.GetGraphRequest(ref=Build.ref(), include_limits=True, include_acl=True))
        assert details.limits.max_dataset_graphs == 100
        assert details.graph.schema_mode == graph_enums_pb2.OPEN
        assert graph_enums_pb2.GRANT in details.graph.caller_actions

    async def test_duplicate_name_refused(self, alice) -> None:
        await create(alice)
        with pytest.raises(GraphAlreadyExistsError):
            await create(alice)

    async def test_same_id_in_different_scopes_is_distinct(self, alice) -> None:
        await create(alice, "g", USERS)
        await create(alice, "g", graph_enums_pb2.ORGANIZATIONS)

    async def test_unknown_graph(self, alice) -> None:
        with pytest.raises(GraphNotFoundError):
            await alice.get_graph(graph_dto_pb2.GetGraphRequest(ref=Build.ref("nope")))

    async def test_strict_requires_pinned_ontology(self, alice) -> None:
        with pytest.raises(GraphInvalidRequestError):  # the request validation: STRICT needs ontology_sha256
            await create(alice, schema_mode=graph_enums_pb2.STRICT)
        with pytest.raises(OntologyError) as info:
            await create(alice, schema_mode=graph_enums_pb2.STRICT, ontology_sha256="a" * 64)
        assert info.value.reason == graph_enums_pb2.ONTOLOGY_NOT_PINNED

    async def test_graph_quota(self, db) -> None:
        g = make(db, limits=graph_messages_pb2.GraphLimits(max_graphs_per_scope=1, max_dataset_graphs=50))
        await create(g, "a")
        with pytest.raises(QuotaExceededError) as info:
            await create(g, "b")
        assert info.value.reason == graph_enums_pb2.QUOTA_GRAPHS

    async def test_graph_map_has_stats_and_no_triples(self, alice) -> None:
        await alice.apply_patch(
            Build.patch("g", USERS, ("a", "p", "b"), ("a", "q", 3), create_if_missing=True)
        )
        page = await alice.list_graphs(
            graph_dto_pb2.ListGraphsRequest(include_stats=True, pagination=pagination_pb2.PaginationRequest(limit=50))
        )
        assert page.pagination.total_count == 1
        info = page.graphs[0]
        assert info.triple_count == 2
        assert {t.iri for t in info.stats.top_predicates} == {EX + "p", EX + "q"}

    async def test_graph_map_pagination_and_order(self, alice) -> None:
        for name in "cab":
            await create(alice, name)
        req = graph_dto_pb2.ListGraphsRequest()
        req.pagination.order = "graph_id"
        req.pagination.limit = 2
        page = await alice.list_graphs(req)
        assert [g.ref.graph_id for g in page.graphs] == ["a", "b"]
        assert page.pagination.total_pages == 2
        newest = await alice.list_graphs(graph_dto_pb2.ListGraphsRequest())
        assert [g.ref.graph_id for g in newest.graphs] == ["b", "a", "c"]

    async def test_drop_makes_graph_unreachable(self, alice) -> None:
        await create(alice)
        key = "d" * 16
        dropped = await alice.drop_graph(graph_dto_pb2.DropGraphRequest(ref=Build.ref(), expected_version=1, idempotency_key=key))
        assert dropped.dropped_version == 2
        assert dropped.purge_pending
        with pytest.raises(GraphNotFoundError) as info:
            await alice.get_graph(graph_dto_pb2.GetGraphRequest(ref=Build.ref()))
        assert info.value.reason == graph_enums_pb2.GRAPH_PURGING
        assert (await alice.list_graphs(graph_dto_pb2.ListGraphsRequest())).pagination.total_count == 0
        await create(alice)  # the name is free again once purged

    async def test_drop_cas(self, alice) -> None:
        await create(alice)
        with pytest.raises(VersionConflictError):
            await alice.drop_graph(graph_dto_pb2.DropGraphRequest(ref=Build.ref(), expected_version=9))


class TestPatchCas:
    async def test_create_if_missing_then_patch(self, alice) -> None:
        r = await alice.apply_patch(Build.patch("g", USERS, ("a", "p", "b"), create_if_missing=True, expected_version=0))
        assert r.created
        assert r.version.kind == graph_enums_pb2.CREATE
        assert r.graph.version == 1
        r2 = await alice.apply_patch(Build.patch("g", USERS, ("a", "p", "c"), expected_version=1))
        assert r2.graph.version == 2
        assert r2.triples_added == 1

    async def test_missing_graph_without_create(self, alice) -> None:
        with pytest.raises(GraphNotFoundError):
            await alice.apply_patch(Build.patch("g", USERS, ("a", "p", "b")))

    async def test_version_conflict_carries_both_versions(self, alice) -> None:
        await create(alice)
        with pytest.raises(VersionConflictError) as info:
            await alice.apply_patch(Build.patch("g", USERS, ("a", "p", "b"), expected_version=7))
        assert (info.value.expected_version, info.value.actual_version) == (7, 1)

    async def test_expected_zero_on_existing_graph_conflicts(self, alice) -> None:
        await create(alice)
        with pytest.raises(VersionConflictError) as info:
            await alice.apply_patch(Build.patch("g", USERS, ("a", "p", "b"), expected_version=0, create_if_missing=True))
        assert info.value.actual_version == 1

    async def test_open_graph_accepts_absent_expected_version(self, alice) -> None:
        await create(alice)
        assert (await alice.apply_patch(Build.patch("g", USERS, ("a", "p", "b")))).graph.version == 2

    async def test_strict_graph_requires_expected_version(self, alice) -> None:
        sha = await _pin(alice)
        await create(alice, schema_mode=graph_enums_pb2.STRICT, ontology_sha256=sha)
        with pytest.raises(VersionConflictError) as info:
            await alice.apply_patch(Build.patch("g", USERS, ("a", "p", "b")))
        assert info.value.reason == graph_enums_pb2.EXPECTED_VERSION_REQUIRED

    async def test_unchanged_patch_mints_nothing(self, alice) -> None:
        await alice.apply_patch(Build.patch("g", USERS, ("a", "p", "b"), create_if_missing=True))
        r = await alice.apply_patch(Build.patch("g", USERS, ("a", "p", "b")))
        assert r.unchanged
        assert r.operations_skipped == 1
        assert r.graph.version == 1

    async def test_dry_run_writes_nothing(self, alice) -> None:
        await create(alice)
        r = await alice.apply_patch(Build.patch("g", USERS, ("a", "p", "b"), dry_run=True))
        assert r.dry_run
        assert r.next_version == 2
        info = (await alice.get_graph(graph_dto_pb2.GetGraphRequest(ref=Build.ref()))).graph
        assert (info.version, info.triple_count) == (1, 0)

    async def test_all_operation_kinds_and_net_delta(self, alice) -> None:
        await alice.apply_patch(Build.patch("g", USERS, ("a", "p", "1"), ("a", "p", "2"), ("a", "q", "x"), create_if_missing=True))
        ops = [
            graph_messages_pb2.PatchOperation(remove=Build.triple("a", "p", "1")),
            graph_messages_pb2.PatchOperation(
                replace_values=graph_messages_pb2.ReplaceValues(
                    subject=Build.term("a"), predicate=Build.term("q"), values=[Build.term("y"), Build.term("z")]
                )
            ),
            graph_messages_pb2.PatchOperation(
                remove_matching=graph_messages_pb2.TriplePattern(subject=Build.term("a"), predicate=Build.term("p"))
            ),
            graph_messages_pb2.PatchOperation(add=Build.triple("a", "p", "2")),  # re-added after the pattern removal
        ]
        r = await alice.apply_patch(
            graph_dto_pb2.ApplyPatchRequest(ref=Build.ref(), patch=graph_messages_pb2.PatchBody(operations=ops))
        )
        assert r.triples_added == 2  # y, z
        assert r.triples_removed == 2  # a p 1, a q x ; a p 2 was removed then re-added: net zero
        assert r.graph.triple_count == 3

    async def test_sparql_update(self, alice) -> None:
        await create(alice)
        upd = f'INSERT DATA {{ <{EX}a> <{EX}p> "v" }}'
        r = await alice.apply_patch(
            graph_dto_pb2.ApplyPatchRequest(ref=Build.ref(), patch=graph_messages_pb2.PatchBody(sparql_update=upd))
        )
        assert r.triples_added == 1

    @pytest.mark.parametrize("update", ["CLEAR ALL", f"INSERT DATA {{ GRAPH <{EX}g> {{ <{EX}a> <{EX}p> 1 }} }}"])
    async def test_forbidden_update_features(self, alice, update) -> None:
        from digitalkin.services.graph import QueryRefusedError

        await create(alice)
        with pytest.raises(QueryRefusedError) as info:
            await alice.apply_patch(
                graph_dto_pb2.ApplyPatchRequest(ref=Build.ref(), patch=graph_messages_pb2.PatchBody(sparql_update=update))
            )
        assert info.value.reason == graph_enums_pb2.QUERY_REJECTED

    async def test_too_many_operations(self, db) -> None:
        g = make(db, limits=graph_messages_pb2.GraphLimits(max_operations_per_patch=2, max_graphs_per_scope=9, max_dataset_graphs=5))
        await create(g)
        with pytest.raises(QuotaExceededError) as info:
            await g.apply_patch(Build.patch("g", USERS, ("a", "p", "1"), ("a", "p", "2"), ("a", "p", "3")))
        assert info.value.reason == graph_enums_pb2.PATCH_TOO_LARGE

    async def test_triple_quota(self, db) -> None:
        g = make(db, limits=graph_messages_pb2.GraphLimits(max_triples_per_graph=1, max_triples_per_organization=10, max_graphs_per_scope=9, max_operations_per_patch=9, max_dataset_graphs=5))
        with pytest.raises(QuotaExceededError) as info:
            await g.apply_patch(Build.patch("g", USERS, ("a", "p", "1"), ("a", "p", "2"), create_if_missing=True))
        assert info.value.reason == graph_enums_pb2.QUOTA_TRIPLES


async def _pin(g, extra: str = "") -> str:
    import pyoxigraph as ox

    doc = (f"<{EX}Thing> <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <http://www.w3.org/2002/07/owl#Class> .\n" + extra).encode()
    triples = {q.triple for q in ox.parse(doc, format=ox.RdfFormat.N_TRIPLES)}
    sha = GraphCanonicalizer.digest(triples)
    await g.pin_ontology(graph_dto_pb2.PinOntologyRequest(expected_sha256=sha, format=graph_enums_pb2.N_TRIPLES, content=doc))
    return sha


class TestIdempotency:
    async def test_replay_returns_stored_result(self, alice) -> None:
        req = Build.patch("g", USERS, ("a", "p", "b"), create_if_missing=True, idempotency_key="k" * 20)
        first = await alice.apply_patch(req)
        again = await alice.apply_patch(req)
        assert again.idempotent_replay
        assert again.version.version == first.version.version == 1
        info = (await alice.get_graph(graph_dto_pb2.GetGraphRequest(ref=Build.ref()))).graph
        assert info.version == 1  # applied once

    async def test_same_key_different_request_is_refused(self, alice) -> None:
        await alice.apply_patch(Build.patch("g", USERS, ("a", "p", "b"), create_if_missing=True, idempotency_key="k" * 20))
        with pytest.raises(IdempotencyKeyReusedError):
            await alice.apply_patch(Build.patch("g", USERS, ("a", "p", "OTHER"), idempotency_key="k" * 20))

    async def test_refused_write_does_not_record_the_key(self, alice) -> None:
        await create(alice)
        with pytest.raises(VersionConflictError):
            await alice.apply_patch(Build.patch("g", USERS, ("a", "p", "b"), expected_version=9, idempotency_key="k" * 20))
        fixed = await alice.apply_patch(Build.patch("g", USERS, ("a", "p", "b"), expected_version=1, idempotency_key="k" * 20))
        assert not fixed.idempotent_replay
        assert fixed.graph.version == 2

    async def test_create_replay_and_default_key(self, alice) -> None:
        req = graph_dto_pb2.CreateGraphRequest(ref=Build.ref(), schema_mode=graph_enums_pb2.OPEN)
        await alice.create_graph(req)
        assert not req.idempotency_key  # the caller's request is never modified: the key is minted on a copy
        with pytest.raises(GraphAlreadyExistsError):  # a new key per call: not a replay
            await alice.create_graph(req)

    async def test_create_replay_with_the_callers_key(self, alice) -> None:
        req = graph_dto_pb2.CreateGraphRequest(ref=Build.ref(), schema_mode=graph_enums_pb2.OPEN, idempotency_key="k" * 20)
        first = await alice.create_graph(req)
        again = await alice.create_graph(req)
        assert again.idempotent_replay
        assert again.graph.graph_uid == first.graph.graph_uid


class TestBatch:
    async def _two(self, alice):
        await create(alice, "a")
        await create(alice, "b")

    def _batch(self, *items, **kw):
        req = graph_dto_pb2.ApplyBatchRequest(**kw)
        for graph_id, triple, expected in items:
            item = req.items.add(ref=Build.ref(graph_id), patch=Build.add(triple))
            if expected is not None:
                item.expected_version = expected
        return req

    async def test_commit_shares_commit_id(self, alice) -> None:
        await self._two(alice)
        result = await alice.apply_batch(self._batch(("a", ("x", "p", "1"), 1), ("b", ("x", "p", "2"), 1)))
        assert result.commit_id
        assert {r.version.commit_id for r in result.results} == {result.commit_id}
        assert [r.graph.version for r in result.results] == [2, 2]

    async def test_all_or_nothing_on_cas_conflict(self, alice) -> None:
        await self._two(alice)
        with pytest.raises(VersionConflictError) as info:
            await alice.apply_batch(self._batch(("a", ("x", "p", "1"), 1), ("b", ("x", "p", "2"), 5)))
        assert info.value.batch_item_index == 1
        for name in "ab":
            assert (await alice.get_graph(graph_dto_pb2.GetGraphRequest(ref=Build.ref(name)))).graph.version == 1

    async def test_duplicate_graph(self, alice) -> None:
        await self._two(alice)
        with pytest.raises(GraphInvalidRequestError):  # the request validation refuses two identical refs
            await alice.apply_batch(self._batch(("a", ("x", "p", "1"), 1), ("a", ("x", "p", "2"), 1)))

    async def test_two_refs_of_one_graph_are_a_duplicate(self, alice) -> None:
        """The refs differ on the wire (setup_id / setup_version_id) but name one graph: the engine refuses it."""
        scope = graph_enums_pb2.SETUP_VERSIONS
        by_setup = graph_messages_pb2.GraphRef(scope=scope, graph_id="kb", setup_id="setups:s1")
        by_version = graph_messages_pb2.GraphRef(scope=scope, graph_id="kb", setup_version_id="setup_versions:sv-0000000001")
        await create(alice, "kb", scope)
        await create(alice, "other")
        items = [
            graph_dto_pb2.BatchItem(ref=ref, patch=Build.add(("x", "p", "1")), expected_version=1)
            for ref in (by_setup, by_version)
        ]
        with pytest.raises(BatchError) as info:
            await alice.apply_batch(graph_dto_pb2.ApplyBatchRequest(items=items))
        assert info.value.reason == graph_enums_pb2.BATCH_DUPLICATE_GRAPH
        assert info.value.batch_item_index == 1

    async def test_missing_graph_names_the_item(self, alice) -> None:
        await create(alice, "a")
        with pytest.raises(GraphNotFoundError) as info:
            await alice.apply_batch(self._batch(("a", ("x", "p", "1"), 1), ("zzz", ("x", "p", "2"), 1)))
        assert info.value.batch_item_index == 1

    async def test_total_operations_cap(self, db) -> None:
        g = make(db, limits=graph_messages_pb2.GraphLimits(max_operations_per_patch=1, max_graphs_per_scope=9, max_dataset_graphs=5))
        await self._two(g)
        with pytest.raises(QuotaExceededError):
            await g.apply_batch(self._batch(("a", ("x", "p", "1"), 1), ("b", ("x", "p", "2"), 1)))

    async def test_batch_size_and_idempotent_replay(self, alice) -> None:
        await self._two(alice)
        with pytest.raises(GraphInvalidRequestError):
            await alice.apply_batch(self._batch(("a", ("x", "p", "1"), 1)))
        req = self._batch(("a", ("x", "p", "1"), 1), ("b", ("x", "p", "2"), 1), idempotency_key="b" * 20)
        await alice.apply_batch(req)
        assert (await alice.apply_batch(req)).idempotent_replay

    async def test_dry_run(self, alice) -> None:
        await self._two(alice)
        result = await alice.apply_batch(self._batch(("a", ("x", "p", "1"), 1), ("b", ("x", "p", "2"), 1), dry_run=True))
        assert not result.commit_id
        assert (await alice.get_graph(graph_dto_pb2.GetGraphRequest(ref=Build.ref("a")))).graph.version == 1


def gate(gate_id="NO-BAD", sparql=None, pass_when=graph_enums_pb2.EMPTY, **kw):
    return graph_messages_pb2.GateDefinition(
        gate_id=gate_id,
        sparql=sparql or f"SELECT ?s WHERE {{ GRAPH {{{{data}}}} {{ ?s <{EX}bad> ?o }} }}",
        pass_when=pass_when,
        **kw,
    )


class TestGates:
    async def test_call_gate_blocks_and_reports(self, alice) -> None:
        await create(alice)
        with pytest.raises(GateViolationError) as info:
            await alice.apply_patch(Build.patch("g", USERS, ("a", "bad", "x"), call_gates=[gate()]))
        report = info.value.gate_report
        assert not report.passed
        verdict = report.verdicts[0]
        assert (verdict.gate_id, verdict.status, verdict.row_count) == ("NO-BAD", graph_enums_pb2.FAIL, 1)
        assert verdict.rows[0]["s"] == f"<{EX}a>"
        assert (await alice.get_graph(graph_dto_pb2.GetGraphRequest(ref=Build.ref()))).graph.triple_count == 0

    async def test_passing_gate_is_in_the_receipt(self, alice) -> None:
        await create(alice)
        r = await alice.apply_patch(Build.patch("g", USERS, ("a", "ok", "x"), call_gates=[gate()]))
        assert r.gate_report.passed
        assert r.gate_report.verdicts[0].status == graph_enums_pb2.PASS
        receipt = (await alice.get_graph(graph_dto_pb2.GetGraphRequest(ref=Build.ref(), include_gate_report=True))).last_gate_report
        assert receipt.gate_set_sha256 == r.gate_report.gate_set_sha256

    async def test_warning_does_not_block(self, alice) -> None:
        await create(alice)
        r = await alice.apply_patch(Build.patch("g", USERS, ("a", "bad", "x"), call_gates=[gate(severity=graph_enums_pb2.WARNING)]))
        assert r.gate_report.passed
        assert r.gate_report.verdicts[0].status == graph_enums_pb2.FAIL

    @pytest.mark.parametrize(
        ("pass_when", "ask", "violates"),
        [
            (graph_enums_pb2.ASK_FALSE, f"ASK {{ GRAPH {{{{data}}}} {{ ?s <{EX}bad> ?o }} }}", True),
            (graph_enums_pb2.ASK_TRUE, f"ASK {{ GRAPH {{{{data}}}} {{ ?s <{EX}good> ?o }} }}", True),
        ],
    )
    async def test_ask_pass_rules(self, alice, pass_when, ask, violates) -> None:
        await create(alice)
        g = gate("ASK-G", ask, pass_when)
        bad = ("a", "bad", "x") if pass_when == graph_enums_pb2.ASK_FALSE else ("a", "other", "x")
        with pytest.raises(GateViolationError):
            await alice.apply_patch(Build.patch("g", USERS, bad, call_gates=[g]))
        good = ("a", "good", "x") if pass_when == graph_enums_pb2.ASK_TRUE else ("a", "fine", "x")
        assert (await alice.apply_patch(Build.patch("g", USERS, good, call_gates=[g]))).gate_report.passed

    async def test_local_gate_runs_on_touched_subjects_only(self, alice) -> None:
        await create(alice)
        local = gate("LOCAL-G", f"SELECT ?focus WHERE {{ GRAPH {{{{data}}}} {{ ?focus <{EX}bad> ?o }} }}")
        await alice.apply_patch(Build.patch("g", USERS, ("old", "bad", "x")))  # no gate yet
        r = await alice.apply_patch(Build.patch("g", USERS, ("new", "ok", "x"), call_gates=[local]))
        verdict = r.gate_report.verdicts[0]
        assert verdict.delta_only
        assert verdict.status == graph_enums_pb2.PASS  # the old violation is out of the delta
        with pytest.raises(GateViolationError):
            await alice.apply_patch(Build.patch("g", USERS, ("new2", "bad", "x"), call_gates=[local]))

    async def test_gate_error_fails_closed(self, alice) -> None:
        await create(alice)
        broken = gate("BROKEN", f"SELECT ?o WHERE {{ GRAPH {{{{data}}}} {{ ?focus ?p ?o }} }}", scope_class=graph_enums_pb2.LOCAL)
        with pytest.raises(GateViolationError) as info:
            await alice.apply_patch(Build.patch("g", USERS, ("a", "p", "x"), call_gates=[broken]))  # ?focus not projected
        assert info.value.gate_report.verdicts[0].status == graph_enums_pb2.GATE_ERROR

    async def test_registered_gate_set_bound_to_graph(self, alice) -> None:
        sha = (await alice.register_gates(graph_dto_pb2.RegisterGatesRequest(gates=[gate()]))).gate_set_sha256
        await create(alice, gate_set_sha256=sha)
        with pytest.raises(GateViolationError):
            await alice.apply_patch(Build.patch("g", USERS, ("a", "bad", "x")))
        listed = await alice.list_gates(graph_dto_pb2.ListGatesRequest(graph=Build.ref()))
        assert [g.gate_id for g in listed.gates] == ["NO-BAD"]
        assert listed.gates[0].sparql_sha256

    async def test_call_gate_id_must_be_new(self, alice) -> None:
        sha = (await alice.register_gates(graph_dto_pb2.RegisterGatesRequest(gates=[gate()]))).gate_set_sha256
        await create(alice, gate_set_sha256=sha)
        with pytest.raises(DefinitionInvalidError):
            await alice.apply_patch(Build.patch("g", USERS, ("a", "p", "x"), call_gates=[gate()]))

    @pytest.mark.parametrize(
        "bad",
        [
            gate("SYNTAX", "SELEC nope"),
            gate("FORM", f"ASK {{ ?s ?p ?o }}", graph_enums_pb2.EMPTY),
            gate("SERVICE", "SELECT ?s WHERE { SERVICE <http://x/> { ?s ?p ?o } }"),
            gate("UNFOCUSED-PATH", f"SELECT ?n WHERE {{ ?n <{EX}p>+ ?n }}", scope_class=graph_enums_pb2.PATH),
            gate("UNFOCUSED-LOCAL", f"SELECT ?s WHERE {{ ?s <{EX}bad> ?o }}", scope_class=graph_enums_pb2.LOCAL),
        ],
    )
    async def test_invalid_definitions_refused_at_registration(self, alice, bad) -> None:
        with pytest.raises(DefinitionInvalidError) as info:
            await alice.register_gates(graph_dto_pb2.RegisterGatesRequest(gates=[bad]))
        assert info.value.reason == graph_enums_pb2.GATE_DEFINITION_INVALID

    async def test_a_declared_local_or_path_gate_names_its_focus_like_the_service(self, alice) -> None:
        unfocused = gate("CYCLE", f"SELECT ?n WHERE {{ ?n <{EX}p>+ ?n }}", scope_class=graph_enums_pb2.PATH)
        with pytest.raises(DefinitionInvalidError) as info:
            await alice.register_gates(graph_dto_pb2.RegisterGatesRequest(gates=[unfocused]))
        assert info.value.message == "CYCLE: a PATH gate binds $focus to the node it checks"
        focused = gate("CYCLE", f"SELECT ?focus WHERE {{ ?focus <{EX}p>+ ?focus }}", scope_class=graph_enums_pb2.PATH)
        await alice.register_gates(graph_dto_pb2.RegisterGatesRequest(gates=[focused]))
        await alice.register_gates(graph_dto_pb2.RegisterGatesRequest(gates=[gate(scope_class=graph_enums_pb2.GLOBAL)]))

    async def test_validate_patch_and_audit(self, alice) -> None:
        await create(alice)
        await alice.apply_patch(Build.patch("g", USERS, ("a", "bad", "x")))
        would_fail = await alice.validate(
            graph_dto_pb2.ValidateRequest(ref=Build.ref(), patch=Build.add(("b", "bad", "y")), call_gates=[gate()])
        )
        assert would_fail.verdict == graph_enums_pb2.WOULD_FAIL
        assert would_fail.graph_version == 2
        assert would_fail.next_version == 3
        local = gate("LOCAL-G", f"SELECT ?focus WHERE {{ GRAPH {{{{data}}}} {{ ?focus <{EX}bad> ?o }} }}")
        passes = await alice.validate(  # the old violation is outside the delta of a LOCAL gate
            graph_dto_pb2.ValidateRequest(ref=Build.ref(), patch=Build.add(("b", "ok", "y")), call_gates=[local])
        )
        assert passes.verdict == graph_enums_pb2.WOULD_PASS
        audit = await alice.validate(graph_dto_pb2.ValidateRequest(ref=Build.ref(), whole_graph=True, call_gates=[gate()]))
        assert audit.verdict == graph_enums_pb2.AUDIT_FAIL
        only = await alice.validate(
            graph_dto_pb2.ValidateRequest(ref=Build.ref(), whole_graph=True, call_gates=[gate()], gate_ids=["OTHER"])
        )
        assert only.verdict == graph_enums_pb2.AUDIT_PASS
        assert (await alice.get_graph(graph_dto_pb2.GetGraphRequest(ref=Build.ref()))).graph.version == 2

    async def test_set_graph_rules_audits_then_mints_rules_version(self, alice) -> None:
        await create(alice)
        await alice.apply_patch(Build.patch("g", USERS, ("a", "bad", "x")))
        sha = (await alice.register_gates(graph_dto_pb2.RegisterGatesRequest(gates=[gate()]))).gate_set_sha256
        with pytest.raises(GateViolationError):
            await alice.set_graph_rules(
                graph_dto_pb2.SetGraphRulesRequest(ref=Build.ref(), gate_set_sha256=sha, expected_version=2)
            )
        await alice.apply_patch(Build.patch("g", USERS, expected_version=2) if False else _remove_bad())
        r = await alice.set_graph_rules(graph_dto_pb2.SetGraphRulesRequest(ref=Build.ref(), gate_set_sha256=sha, expected_version=3))
        assert r.version.kind == graph_enums_pb2.RULES
        assert r.graph.gate_set_sha256 == sha
        cleared = await alice.set_graph_rules(
            graph_dto_pb2.SetGraphRulesRequest(ref=Build.ref(), clear_gate_set=True, expected_version=4)
        )
        assert not cleared.graph.HasField("gate_set_sha256")

    async def test_the_rules_of_an_empty_strict_graph_change(self, alice) -> None:
        onto = await _pin(alice)
        await create(alice, schema_mode=graph_enums_pb2.STRICT, ontology_sha256=onto)
        sha = (await alice.register_gates(graph_dto_pb2.RegisterGatesRequest(gates=[gate()]))).gate_set_sha256
        r = await alice.set_graph_rules(graph_dto_pb2.SetGraphRulesRequest(ref=Build.ref(), gate_set_sha256=sha, expected_version=1))
        assert r.version.kind == graph_enums_pb2.RULES
        assert "NON-EMPTY" not in {v.gate_id for v in r.gate_report.verdicts}

    async def test_a_graph_lists_the_acyclic_gates_of_its_ontology(self, alice) -> None:
        rdf_type = "<http://www.w3.org/1999/02/22-rdf-syntax-ns#type>"
        onto = await _pin(
            alice,
            f"<{EX}dependsOn> {rdf_type} <http://www.w3.org/2002/07/owl#ObjectProperty> .\n"
            f"<{EX}dependsOn> {rdf_type} <kin://kg/AcyclicProperty> .\n",
        )
        await create(alice, schema_mode=graph_enums_pb2.STRICT, ontology_sha256=onto)
        listed = await alice.list_gates(graph_dto_pb2.ListGatesRequest(graph=Build.ref()))
        (acyclic,) = [g for g in listed.gates if g.gate_id.startswith("ACYCLIC:")]
        assert (acyclic.gate_id, acyclic.builtin) == ("ACYCLIC:dependsOn", True)
        generic = await alice.list_gates(graph_dto_pb2.ListGatesRequest(include_builtins=True, schema_mode=graph_enums_pb2.STRICT))
        assert not [g for g in generic.gates if g.gate_id.startswith("ACYCLIC:")]

    async def test_ontology_on_open_graph_refused(self, alice) -> None:
        sha = await _pin(alice)
        await create(alice)
        with pytest.raises(OntologyError) as info:
            await alice.set_graph_rules(graph_dto_pb2.SetGraphRulesRequest(ref=Build.ref(), ontology_sha256=sha, expected_version=1))
        assert info.value.reason == graph_enums_pb2.SCHEMA_MODE_MISMATCH


def _remove_bad() -> graph_dto_pb2.ApplyPatchRequest:
    op = graph_messages_pb2.PatchOperation(remove=Build.triple("a", "bad", "x"))
    return graph_dto_pb2.ApplyPatchRequest(ref=Build.ref(), patch=graph_messages_pb2.PatchBody(operations=[op]), expected_version=2)


class TestHistory:
    async def _history(self, alice):
        await alice.apply_patch(Build.patch("g", USERS, ("a", "p", "1"), create_if_missing=True))  # v1
        await alice.apply_patch(Build.patch("g", USERS, ("a", "p", "2"), expected_version=1))  # v2
        op = graph_messages_pb2.PatchOperation(remove=Build.triple("a", "p", "1"))
        await alice.apply_patch(
            graph_dto_pb2.ApplyPatchRequest(ref=Build.ref(), patch=graph_messages_pb2.PatchBody(operations=[op]), expected_version=2)
        )  # v3

    async def test_list_versions_newest_first_with_provenance(self, alice) -> None:
        await self._history(alice)
        page = await alice.list_versions(graph_dto_pb2.ListVersionsRequest(ref=Build.ref(), include_receipts=True, pagination=pagination_pb2.PaginationRequest(limit=10)))
        assert [v.version for v in page.versions] == [3, 2, 1]
        assert page.versions[0].author_user_id == "users:alice"
        assert page.versions[0].mission_id == "missions:m1"
        assert page.versions[0].kind == graph_enums_pb2.PATCH
        assert page.oldest_restorable_version == 1

    async def test_diff_versions_net(self, alice) -> None:
        await self._history(alice)
        frames = [f async for f in alice.diff_versions(graph_dto_pb2.DiffVersionsRequest(ref=Build.ref(), from_version=1, to_version=3))]
        assert [f.WhichOneof("frame") for f in frames] == ["header", "page", "trailer"]
        assert [t.object.iri for t in frames[1].page.added] == [EX + "2"]
        assert [t.object.iri for t in frames[1].page.removed] == [EX + "1"]
        assert frames[2].trailer.versions_merged == 2
        from_empty = [f async for f in alice.diff_versions(graph_dto_pb2.DiffVersionsRequest(ref=Build.ref(), from_version=0, to_version=1))]
        assert from_empty[-1].trailer.added_count == 1

    async def test_restore_version(self, alice) -> None:
        await self._history(alice)
        r = await alice.restore_version(
            graph_dto_pb2.RestoreVersionRequest(ref=Build.ref(), target_version=1, expected_version=3)
        )
        assert r.version.kind == graph_enums_pb2.RESTORE
        assert r.graph.version == 4
        assert (r.triples_added, r.triples_removed) == (1, 1)
        with pytest.raises(VersionConflictError):
            await alice.restore_version(graph_dto_pb2.RestoreVersionRequest(ref=Build.ref(), target_version=1, expected_version=3))
        with pytest.raises(VersionNotRestorableError):
            await alice.restore_version(graph_dto_pb2.RestoreVersionRequest(ref=Build.ref(), target_version=99, expected_version=4))

    async def test_snapshot_flags_the_head(self, alice) -> None:
        await self._history(alice)
        snap = await alice.snapshot(graph_dto_pb2.SnapshotRequest(ref=Build.ref(), label="v3"))
        assert snap.version.snapshot
        assert snap.snapshot_id
        only = await alice.list_versions(graph_dto_pb2.ListVersionsRequest(ref=Build.ref(), snapshots_only=True))
        assert [v.version for v in only.versions] == [3]
        assert only.versions[0].label == "v3"

    async def test_retention_window(self, db) -> None:
        g = make(db, limits=graph_messages_pb2.GraphLimits(versions_retained=2, max_graphs_per_scope=9, max_dataset_graphs=5, max_at_version_triples=100))
        await self._history(g)
        page = await g.list_versions(graph_dto_pb2.ListVersionsRequest(ref=Build.ref()))
        assert page.oldest_restorable_version == 2
        with pytest.raises(VersionNotRestorableError):
            await g.restore_version(graph_dto_pb2.RestoreVersionRequest(ref=Build.ref(), target_version=1, expected_version=3))


class TestOntologyAndQuerySets:
    async def test_pin_is_content_addressed(self, alice) -> None:
        sha = await _pin(alice)
        again = await alice.pin_ontology(
            graph_dto_pb2.PinOntologyRequest(
                expected_sha256=sha, format=graph_enums_pb2.N_TRIPLES, content=f"<{EX}Thing> <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <http://www.w3.org/2002/07/owl#Class> .".encode()
            )
        )
        assert again.already_pinned
        doc = await alice.get_ontology(graph_dto_pb2.GetOntologyRequest(sha256=sha, include_content=True, format=graph_enums_pb2.N_TRIPLES))
        assert b"owl#Class" in doc.content

    async def test_pin_mismatch_and_parse_errors(self, alice) -> None:
        with pytest.raises(OntologyError) as info:
            await alice.pin_ontology(
                graph_dto_pb2.PinOntologyRequest(expected_sha256="0" * 64, format=graph_enums_pb2.N_TRIPLES, content=f"<{EX}a> <{EX}b> <{EX}c> .".encode())
            )
        assert info.value.reason == graph_enums_pb2.ONTOLOGY_MISMATCH
        from digitalkin.services.graph import RdfDocumentError

        with pytest.raises(RdfDocumentError):
            await alice.pin_ontology(graph_dto_pb2.PinOntologyRequest(expected_sha256="0" * 64, format=graph_enums_pb2.TURTLE, content=b"not rdf ((("))

    async def test_strict_graph_binds_pinned_ontology(self, alice) -> None:
        sha = await _pin(alice)
        info = await create(alice, schema_mode=graph_enums_pb2.STRICT, ontology_sha256=sha)
        assert info.ontology_sha256 == sha
        details = await alice.get_graph(graph_dto_pb2.GetGraphRequest(ref=Build.ref()))
        assert details.ontology.triple_count == 1
