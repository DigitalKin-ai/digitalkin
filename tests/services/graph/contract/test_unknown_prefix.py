"""Predeclared prefixes and undeclared ones, at every entry point that takes SPARQL, as the graph service answers.

``kg:`` (``kin://kg/``), ``rdf:``, ``rdfs:``, ``owl:`` and ``xsd:`` hold without a ``PREFIX`` line in a query, a named
query, a gate and every form of SPARQL update (ApplyBatch included); a ``PREFIX`` the author writes overrides them;
any other undeclared prefix is ``UNKNOWN_PREFIX``.
"""

import logging
from collections.abc import Awaitable, Callable
from typing import Any

import pytest
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2
from tests.services.graph.conftest import EX, Build
from tests.services.graph.contract.builders import Req
from tests.services.graph.contract.conftest import Harness

from digitalkin.services.graph import GateViolationError, GraphServiceError, GraphStrategy, QueryRefusedError

pytestmark = [pytest.mark.service_knowledge_graph, pytest.mark.comp_services, pytest.mark.timeout(60)]

Call = Callable[[GraphStrategy], Awaitable[Any]]


class Entry:
    """The calls under test, each built around one predicate and an optional ``PREFIX`` head."""

    KG = "kin://kg/"
    TELOS = "kin://telos/kg#"
    TELOS_HEAD = f"PREFIX kg: <{TELOS}> "
    HINT = "Use kg:, rdf:, rdfs:, owl:, xsd: or declare it with PREFIX."
    GATES = ("register_gates", "call_gate", "validate_call_gate")
    NAMES = (
        "query",
        "check_only",
        "register_queries",
        "register_gates",
        "call_gate",
        "validate_call_gate",
        "update_insert_data",
        "update_delete_data",
        "update_delete_insert_where",
        "update_delete_where",
        "batch_update",
    )

    @staticmethod
    async def drain(stream: Any) -> list[Any]:
        return [f async for f in stream]

    @staticmethod
    def iri(value: str) -> graph_messages_pb2.Term:
        return graph_messages_pb2.Term(iri=value)

    @classmethod
    def triple(cls, predicate: str, obj: str = "o") -> graph_messages_pb2.PatchBody:
        """A patch adding ``ex:s <predicate> ex:<obj>``."""
        add = graph_messages_pb2.Triple(
            subject=cls.iri(f"{EX}s"), predicate=cls.iri(predicate), object=cls.iri(EX + obj)
        )
        return graph_messages_pb2.PatchBody(operations=[graph_messages_pb2.PatchOperation(add=add)])

    @staticmethod
    def gate(sparql: str) -> graph_messages_pb2.GateDefinition:
        return graph_messages_pb2.GateDefinition(gate_id="G", sparql=sparql, pass_when=graph_enums_pb2.EMPTY)

    @classmethod
    def update(cls, sparql: str) -> Call:
        body = graph_messages_pb2.PatchBody(sparql_update=sparql)
        return lambda a: a.apply_patch(graph_dto_pb2.ApplyPatchRequest(ref=Build.ref("g"), patch=body))

    @classmethod
    def calls(cls, predicate: str, head: str = "") -> dict[str, Call]:
        """Every entry point, its SPARQL using ``predicate`` (a prefixed name) after ``head``."""
        select = f"{head}SELECT ?s WHERE {{ ?s {predicate} ?o }}"
        gate = cls.gate(f"{head}SELECT ?focus WHERE {{ GRAPH {{{{data}}}} {{ ?focus {predicate} ?o }} }}")
        query = graph_messages_pb2.NamedQuery(query_id="q", sparql=select)
        insert = f"{head}INSERT DATA {{ <{EX}s> {predicate} <{EX}o> }}"
        batch = graph_dto_pb2.ApplyBatchRequest(
            items=[
                graph_dto_pb2.BatchItem(ref=Build.ref("g"), patch=graph_messages_pb2.PatchBody(sparql_update=insert)),
                graph_dto_pb2.BatchItem(ref=Build.ref("h"), patch=Build.add(("a", "ok", "x"))),
            ]
        )
        return {
            "query": lambda a: cls.drain(a.query(Req.select("g", sparql=select))),
            "check_only": lambda a: cls.drain(a.query(Req.select("g", sparql=select, check_only=True))),
            "register_queries": lambda a: a.register_queries(graph_dto_pb2.RegisterQueriesRequest(queries=[query])),
            "register_gates": lambda a: a.register_gates(graph_dto_pb2.RegisterGatesRequest(gates=[gate])),
            "call_gate": lambda a: a.apply_patch(Req.patch("g", ("b", "ok", "y"), call_gates=[gate])),
            "validate_call_gate": lambda a: a.validate(
                graph_dto_pb2.ValidateRequest(ref=Build.ref("g"), whole_graph=True, call_gates=[gate])
            ),
            "update_insert_data": cls.update(insert),
            "update_delete_data": cls.update(f"{head}DELETE DATA {{ <{EX}s> {predicate} <{EX}o> }}"),
            "update_delete_insert_where": cls.update(
                f"{head}DELETE {{ ?s {predicate} ?o }} INSERT {{ ?s {predicate}2 ?o }} WHERE {{ ?s {predicate} ?o }}"
            ),
            "update_delete_where": cls.update(f"{head}DELETE WHERE {{ ?s {predicate} ?o }}"),
            "batch_update": lambda a: a.apply_batch(batch),
        }

    @classmethod
    async def graphs(cls, alice: GraphStrategy) -> None:
        """Alice's open graphs ``g`` and ``h``."""
        await alice.create_graph(Req.create())
        await alice.create_graph(Req.create("h"))

    @classmethod
    async def seed(cls, alice: GraphStrategy, *predicates: str) -> None:
        """Write ``ex:s <predicate> ex:o`` into ``g`` for each predicate."""
        for predicate in predicates:
            await alice.apply_patch(graph_dto_pb2.ApplyPatchRequest(ref=Build.ref("g"), patch=cls.triple(predicate)))


@pytest.mark.parity
class TestUnknownPrefix:
    """Class, reason, message and hints of the refusal, as the shard words them."""

    @pytest.mark.parametrize("name", Entry.NAMES)
    async def test_refusal_per_entry_point(self, name: str, harness: Harness, caplog: pytest.LogCaptureFixture) -> None:
        caplog.set_level(logging.INFO, logger="digitalkin")
        alice = await harness.caller("alice", "org-a")
        await Entry.graphs(alice)
        with pytest.raises(GraphServiceError) as refused:
            await Entry.calls("ex:p")[name](alice)
        error = refused.value
        label = {"batch_update": "Batch item 0: "}.get(name, "G: " if name in Entry.GATES else "")
        assert (type(error), error.reason_name, error.message, error.hints) == (
            QueryRefusedError,
            "UNKNOWN_PREFIX",
            f"{label}The prefix 'ex:' is not defined",
            [Entry.HINT],
        )
        if name == "batch_update":
            assert error.batch_item_index == 0
            if not harness.live:
                assert Build.logged(caplog, "GRAPH-BATCH-ITEM-MESSAGE") == [
                    "[VALIDATE GRAPH-BATCH-ITEM-MESSAGE] Batch item 0: The prefix 'ex:' is not defined"
                ]
        if not harness.live:
            assert Build.logged(caplog, "GRAPH-UNKNOWN-PREFIX") == [
                "[VALIDATE GRAPH-UNKNOWN-PREFIX] undeclared prefix 'ex:'"
            ]

    async def test_the_first_undeclared_prefix_is_named(self, harness: Harness) -> None:
        alice = await harness.caller("alice", "org-a")
        await Entry.graphs(alice)
        with pytest.raises(GraphServiceError) as refused:
            await Entry.drain(
                alice.query(Req.select("g", sparql="SELECT ?s WHERE { ?s kg:p ?o . ?s ex:q ?o . ?s dc:r ?o }"))
            )
        assert (type(refused.value), refused.value.reason_name, refused.value.message) == (
            QueryRefusedError,
            "UNKNOWN_PREFIX",
            "The prefix 'ex:' is not defined",
        )

    @pytest.mark.parametrize("name", ["update_insert_data", "update_delete_insert_where", "update_delete_where"])
    async def test_a_refused_update_writes_nothing(self, name: str, harness: Harness) -> None:
        alice = await harness.caller("alice", "org-a")
        await Entry.graphs(alice)
        with pytest.raises(GraphServiceError):
            await Entry.calls("ex:p")[name](alice)
        assert await Build.content(alice) == []

    async def test_a_declared_prefix_is_accepted(self, harness: Harness) -> None:
        alice = await harness.caller("alice", "org-a")
        await Entry.graphs(alice)
        head = f"PREFIX ex: <{EX}> "
        frames = await Entry.drain(alice.query(Req.select("g", sparql=f"{head}SELECT ?s WHERE {{ ?s ex:p ?o }}")))
        assert [graph_enums_pb2.QueryForm.Name(frames[0].header.form), Build.rows(frames)] == ["SELECT", []]


@pytest.mark.parity
class TestPredeclaredPrefixes:
    """``kg:`` and the four W3C prefixes need no ``PREFIX``; a ``PREFIX`` of the author wins."""

    ALL_FIVE = (
        "SELECT ?c ?o WHERE { ?c rdf:type owl:Class . ?c rdfs:label ?l . ?c kg:p ?o FILTER(DATATYPE(?l) = xsd:string) }"
    )

    @pytest.mark.parametrize("name", Entry.NAMES)
    async def test_every_entry_point_knows_kg(self, name: str, harness: Harness) -> None:
        alice = await harness.caller("alice", "org-a")
        await Entry.graphs(alice)
        await Entry.seed(alice, f"{Entry.KG}p")
        await Entry.calls("kg:p")[name](alice)

    @pytest.mark.parametrize("name", Entry.NAMES)
    async def test_every_entry_point_takes_the_prefix_the_author_declares(self, name: str, harness: Harness) -> None:
        alice = await harness.caller("alice", "org-a")
        await Entry.graphs(alice)
        await Entry.seed(alice, f"{Entry.TELOS}p")
        await Entry.calls("kg:p", Entry.TELOS_HEAD)[name](alice)

    @pytest.mark.parametrize(
        ("head", "used"),
        [("", "kg, rdf"), (Entry.TELOS_HEAD, "rdf"), (f"PREFIX rdf: <{Entry.KG}> PREFIX kg: <{Entry.TELOS}> ", "")],
    )
    async def test_the_predeclared_prefixes_a_query_relies_on_are_logged(
        self, head: str, used: str, harness: Harness, caplog: pytest.LogCaptureFixture
    ) -> None:
        harness.skip_live("the in-process engine logs its [VALIDATE] lines")
        caplog.set_level(logging.INFO, logger="digitalkin")
        alice = await harness.caller("alice", "org-a")
        await Entry.graphs(alice)
        sparql = f"{head}SELECT ?s WHERE {{ ?s rdf:type kg:X }}"
        await Entry.drain(alice.query(Req.select("g", sparql=sparql, check_only=True)))
        assert Build.logged(caplog, "GRAPH-PREDECLARED-PREFIXES") == (
            [f"[VALIDATE GRAPH-PREDECLARED-PREFIXES] {used} used without PREFIX"] if used else []
        )

    async def test_the_predeclared_prefixes_an_update_relies_on_are_logged(
        self, harness: Harness, caplog: pytest.LogCaptureFixture
    ) -> None:
        harness.skip_live("the in-process engine logs its [VALIDATE] lines")
        caplog.set_level(logging.INFO, logger="digitalkin")
        alice = await harness.caller("alice", "org-a")
        await Entry.graphs(alice)
        await Entry.update(f"INSERT DATA {{ <{EX}s> rdf:type kg:X }}")(alice)
        assert Build.logged(caplog, "GRAPH-PREDECLARED-PREFIXES") == [
            "[VALIDATE GRAPH-PREDECLARED-PREFIXES] kg, rdf used without PREFIX"
        ]

    async def test_the_five_prefixes_read_their_namespaces(self, harness: Harness) -> None:
        alice = await harness.caller("alice", "org-a")
        await Entry.graphs(alice)
        rdf, rdfs, owl = (
            "http://www.w3.org/1999/02/22-rdf-syntax-ns#type",
            "http://www.w3.org/2000/01/rdf-schema#label",
            "http://www.w3.org/2002/07/owl#Class",
        )
        for predicate, obj in ((rdf, graph_messages_pb2.Term(iri=owl)), (f"{Entry.KG}p", Entry.iri(f"{EX}o"))):
            triple = graph_messages_pb2.Triple(subject=Entry.iri(f"{EX}s"), predicate=Entry.iri(predicate), object=obj)
            await alice.apply_patch(
                graph_dto_pb2.ApplyPatchRequest(
                    ref=Build.ref("g"),
                    patch=graph_messages_pb2.PatchBody(operations=[graph_messages_pb2.PatchOperation(add=triple)]),
                )
            )
        label = graph_messages_pb2.Triple(
            subject=Entry.iri(f"{EX}s"),
            predicate=Entry.iri(rdfs),
            object=graph_messages_pb2.Term(literal=graph_messages_pb2.Literal(lexical="x")),
        )
        body = graph_messages_pb2.PatchBody(operations=[graph_messages_pb2.PatchOperation(add=label)])
        await alice.apply_patch(graph_dto_pb2.ApplyPatchRequest(ref=Build.ref("g"), patch=body))
        frames = await Entry.drain(alice.query(Req.select("g", sparql=self.ALL_FIVE)))
        assert Build.rows(frames) == [[f"{EX}s", f"{EX}o"]]

    @pytest.mark.parametrize(("head", "object_"), [("", "o"), (Entry.TELOS_HEAD, "o2")])
    async def test_a_query_reads_the_namespace_in_force(self, head: str, object_: str, harness: Harness) -> None:
        alice = await harness.caller("alice", "org-a")
        await Entry.graphs(alice)
        await Entry.seed(alice, f"{Entry.KG}p")
        await alice.apply_patch(
            graph_dto_pb2.ApplyPatchRequest(ref=Build.ref("g"), patch=Entry.triple(f"{Entry.TELOS}p", "o2"))
        )
        frames = await Entry.drain(alice.query(Req.select("g", sparql=f"{head}SELECT ?o WHERE {{ ?s kg:p ?o }}")))
        assert Build.rows(frames) == [[EX + object_]]

    @pytest.mark.parametrize(("head", "expected"), [("", "kin://kg/p"), (Entry.TELOS_HEAD, "kin://telos/kg#p")])
    @pytest.mark.parametrize("name", ["update_insert_data", "batch_update"])
    async def test_an_insert_writes_the_namespace_in_force(
        self, name: str, head: str, expected: str, harness: Harness
    ) -> None:
        alice = await harness.caller("alice", "org-a")
        await Entry.graphs(alice)
        await Entry.calls("kg:p", head)[name](alice)
        assert await Build.content(alice) == [[f"{EX}s", expected, f"{EX}o"]]

    @pytest.mark.parametrize(
        ("head", "forced", "other"),
        [("", Entry.KG, Entry.TELOS), (Entry.TELOS_HEAD, Entry.TELOS, Entry.KG)],
    )
    @pytest.mark.parametrize("name", ["update_delete_data", "update_delete_where", "update_delete_insert_where"])
    async def test_a_delete_reaches_the_namespace_in_force(
        self, name: str, head: str, forced: str, other: str, harness: Harness
    ) -> None:
        alice = await harness.caller("alice", "org-a")
        await Entry.graphs(alice)
        await Entry.seed(alice, f"{Entry.KG}p", f"{Entry.TELOS}p")
        await Entry.calls("kg:p", head)[name](alice)
        rows = [[f"{EX}s", f"{other}p", f"{EX}o"]]
        if name == "update_delete_insert_where":
            rows.append([f"{EX}s", f"{forced}p2", f"{EX}o"])
        assert await Build.content(alice) == sorted(rows)

    @pytest.mark.parametrize(
        ("head", "bad", "failing"),
        [
            ("", f"{Entry.KG}bad", True),
            ("", f"{Entry.TELOS}bad", False),
            (Entry.TELOS_HEAD, f"{Entry.KG}bad", False),
            (Entry.TELOS_HEAD, f"{Entry.TELOS}bad", True),
        ],
    )
    @pytest.mark.parametrize("path", ["call", "registered", "validate"])
    async def test_a_gate_reads_the_namespace_in_force(
        self, path: str, head: str, bad: str, failing: bool, harness: Harness
    ) -> None:
        alice = await harness.caller("alice", "org-a")
        gate = Entry.gate(f"{head}SELECT ?focus WHERE {{ GRAPH {{{{data}}}} {{ ?focus kg:bad ?o }} }}")
        if path == "registered":
            sha = (await alice.register_gates(graph_dto_pb2.RegisterGatesRequest(gates=[gate]))).gate_set_sha256
            await alice.create_graph(Req.create(gate_set_sha256=sha))
            call_gates = []
        else:
            await alice.create_graph(Req.create())
            call_gates = [gate] if path == "call" else []
        write = Req.patch("g", ("a", "ok", "x"), call_gates=call_gates)
        write.patch.CopyFrom(Entry.triple(bad))
        if path == "validate":
            await alice.apply_patch(graph_dto_pb2.ApplyPatchRequest(ref=Build.ref("g"), patch=Entry.triple(bad)))
            report = (
                await alice.validate(
                    graph_dto_pb2.ValidateRequest(ref=Build.ref("g"), whole_graph=True, call_gates=[gate])
                )
            ).report
            assert [(v.gate_id, v.status) for v in report.verdicts] == [
                ("G", graph_enums_pb2.FAIL if failing else graph_enums_pb2.PASS)
            ]
        elif failing:
            with pytest.raises(GateViolationError) as refused:
                await alice.apply_patch(write)
            assert [(v.gate_id, v.status) for v in refused.value.gate_report.verdicts] == [("G", graph_enums_pb2.FAIL)]
            assert await Build.content(alice) == []
        else:
            await alice.apply_patch(write)
            assert await Build.content(alice) == [[f"{EX}s", bad, f"{EX}o"]]
