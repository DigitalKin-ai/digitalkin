"""A binding names an IRI or a literal, never a blank node, on every backend.

``graph_messages.proto``: a blank node label is scoped to one request or one result, so a label a result showed (or a
patch wrote) names nothing in a later request. The shard refuses such a binding with ``QUERY_PARAMETER_INVALID``, before
anything runs; ``DefaultGraph`` used to let it reach the stored node by its label.
"""

import logging

import pytest
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2
from tests.services.graph.conftest import EX, Build
from tests.services.graph.contract.builders import Req
from tests.services.graph.contract.conftest import Harness

from digitalkin.services.graph import GraphStrategy, QueryRefusedError
from digitalkin.services.graph.client import BlankNode, KnowledgeGraph

pytestmark = [pytest.mark.service_knowledge_graph, pytest.mark.comp_services, pytest.mark.timeout(60)]


class Bound:
    """A graph holding a stored blank node, and the requests that bind its shown label."""

    SELECT = "SELECT ?s ?o WHERE { ?s ?p ?o }"
    REFUSED = graph_enums_pb2.QUERY_PARAMETER_INVALID

    @staticmethod
    def blank(name: str, label: str) -> graph_messages_pb2.Binding:
        return graph_messages_pb2.Binding(name=name, value=graph_messages_pb2.Term(blank_node=label))

    @staticmethod
    def iri(name: str, iri: str) -> graph_messages_pb2.Binding:
        return graph_messages_pb2.Binding(name=name, value=graph_messages_pb2.Term(iri=iri))

    @classmethod
    async def seeded(cls, alice: GraphStrategy) -> str:
        """Graph ``g`` at v2 (v1 empty, v2 adds a blank and an IRI subject); the label shown for the blank one."""
        await alice.create_graph(Req.create())
        term = graph_messages_pb2.Term
        operations = [
            graph_messages_pb2.PatchOperation(
                add=graph_messages_pb2.Triple(subject=subject, predicate=term(iri=f"{EX}p"), object=term(iri=f"{EX}o"))
            )
            for subject in (term(blank_node="b"), term(iri=f"{EX}a"))
        ]
        await alice.apply_patch(
            graph_dto_pb2.ApplyPatchRequest(
                ref=Build.ref("g"), patch=graph_messages_pb2.PatchBody(operations=operations), expected_version=1
            )
        )
        frames = [f async for f in alice.query(Req.select("g", sparql=cls.SELECT))]
        return next(
            row.values[0].blank_node
            for f in frames
            if f.WhichOneof("frame") == "solutions"
            for row in f.solutions.rows
            if row.values[0].WhichOneof("value") == "blank_node"
        )

    @staticmethod
    def refusal(error: QueryRefusedError) -> tuple[int, str, list[str]]:
        return error.reason, error.message, list(error.hints)

    @classmethod
    async def named(cls, alice: GraphStrategy) -> str:
        """Register one query per parameter kind, all reading ``?s ?o``; the set sha."""
        kinds = {
            "term": graph_enums_pb2.PARAMETER_TERM,
            "iri": graph_enums_pb2.PARAMETER_IRI,
            "literal": graph_enums_pb2.PARAMETER_LITERAL,
        }
        queries = [
            graph_messages_pb2.NamedQuery(
                query_id=name,
                sparql=cls.SELECT,
                parameters=[graph_messages_pb2.QueryParameter(name="s", kind=kind, required=True)],
            )
            for name, kind in kinds.items()
        ]
        return (await alice.register_queries(graph_dto_pb2.RegisterQueriesRequest(queries=queries))).query_set_sha256

    @staticmethod
    def run(sha: str, query_id: str, *parameters: graph_messages_pb2.Binding) -> graph_dto_pb2.RunNamedQueryRequest:
        return graph_dto_pb2.RunNamedQueryRequest(
            query_set_sha256=sha,
            query_id=query_id,
            graphs=graph_dto_pb2.DatasetGraphs(graphs=[graph_messages_pb2.DatasetGraph(ref=Build.ref("g"))]),
            parameters=list(parameters),
        )


@pytest.mark.parity
class TestQueryBindings:
    """``Query.bindings``: refused whatever the dataset, before the engine starts."""

    MESSAGE = "?s is bound to a blank node: a query binds an IRI or a literal"

    @pytest.mark.parametrize("label", ["shown", "written"])
    async def test_a_binding_naming_a_blank_node_is_refused(self, label: str, harness: Harness) -> None:
        alice = await harness.caller("alice", "org-a")
        shown = await Bound.seeded(alice)
        request = Req.select("g", sparql=Bound.SELECT, bindings=[Bound.blank("s", shown if label == "shown" else "b")])
        with pytest.raises(QueryRefusedError) as info:
            [f async for f in alice.query(request)]
        assert Bound.refusal(info.value) == (Bound.REFUSED, self.MESSAGE, [])

    async def test_a_check_only_query_is_refused_too(self, harness: Harness) -> None:
        alice = await harness.caller("alice", "org-a")
        shown = await Bound.seeded(alice)
        request = Req.select("g", sparql=Bound.SELECT, bindings=[Bound.blank("s", shown)], check_only=True)
        with pytest.raises(QueryRefusedError) as info:
            [f async for f in alice.query(request)]
        assert Bound.refusal(info.value) == (Bound.REFUSED, self.MESSAGE, [])

    async def test_a_past_version_is_refused_too(self, harness: Harness) -> None:
        alice = await harness.caller("alice", "org-a")
        shown = await Bound.seeded(alice)
        request = graph_dto_pb2.QueryRequest(
            sparql=Bound.SELECT,
            graphs=graph_dto_pb2.DatasetGraphs(
                graphs=[graph_messages_pb2.DatasetGraph(ref=Build.ref("g"), at_version=1)]
            ),
            bindings=[Bound.blank("s", shown)],
        )
        with pytest.raises(QueryRefusedError) as info:
            [f async for f in alice.query(request)]
        assert Bound.refusal(info.value) == (Bound.REFUSED, self.MESSAGE, [])

    async def test_the_first_blank_binding_is_named(self, harness: Harness) -> None:
        alice = await harness.caller("alice", "org-a")
        shown = await Bound.seeded(alice)
        request = Req.select("g", sparql=Bound.SELECT, bindings=[Bound.blank("o", shown), Bound.blank("s", shown)])
        with pytest.raises(QueryRefusedError) as info:
            [f async for f in alice.query(request)]
        assert Bound.refusal(info.value) == (
            Bound.REFUSED,
            "?o is bound to a blank node: a query binds an IRI or a literal",
            [],
        )

    async def test_an_iri_binding_still_runs(self, harness: Harness) -> None:
        alice = await harness.caller("alice", "org-a")
        await Bound.seeded(alice)
        request = Req.select("g", sparql=Bound.SELECT, bindings=[Bound.iri("o", f"{EX}o")])
        frames = [f async for f in alice.query(request)]
        assert [f.WhichOneof("frame") for f in frames] == ["header", "solutions", "trailer"]

    async def test_the_typed_client_surfaces_the_refusal(self, harness: Harness) -> None:
        alice = await harness.caller("alice", "org-a")
        shown = await Bound.seeded(alice)
        kg = KnowledgeGraph(alice)
        with pytest.raises(QueryRefusedError) as info:
            async with kg.query(Bound.SELECT, over=[kg.personal("g")], bindings={"s": BlankNode(shown)}) as rows:
                [row async for row in rows]
        assert Bound.refusal(info.value) == (Bound.REFUSED, self.MESSAGE, [])


@pytest.mark.parity
class TestNamedQueryParameters:
    """``RunNamedQuery.parameters`` (a view is a named query): a blank node fits no parameter kind."""

    @pytest.mark.parametrize(
        ("query_id", "message"),
        [
            ("term", "term: s takes an IRI or a literal"),
            ("iri", "iri: s takes an IRI"),
            ("literal", "literal: s takes a literal of http://www.w3.org/2001/XMLSchema#string"),
        ],
    )
    async def test_a_parameter_naming_a_blank_node_is_refused(
        self, query_id: str, message: str, harness: Harness
    ) -> None:
        alice = await harness.caller("alice", "org-a")
        shown = await Bound.seeded(alice)
        sha = await Bound.named(alice)
        with pytest.raises(QueryRefusedError) as info:
            [f async for f in alice.run_named_query(Bound.run(sha, query_id, Bound.blank("s", shown)))]
        assert Bound.refusal(info.value) == (Bound.REFUSED, message, [])

    async def test_an_unknown_parameter_is_named_before_a_blank_one(self, harness: Harness) -> None:
        alice = await harness.caller("alice", "org-a")
        shown = await Bound.seeded(alice)
        sha = await Bound.named(alice)
        request = Bound.run(sha, "term", Bound.blank("s", shown), Bound.iri("zz", f"{EX}a"))
        with pytest.raises(QueryRefusedError) as info:
            [f async for f in alice.run_named_query(request)]
        assert Bound.refusal(info.value) == (Bound.REFUSED, "term has no parameter zz", [])

    async def test_an_iri_parameter_still_runs(self, harness: Harness) -> None:
        alice = await harness.caller("alice", "org-a")
        await Bound.seeded(alice)
        sha = await Bound.named(alice)
        frames = [f async for f in alice.run_named_query(Bound.run(sha, "term", Bound.iri("s", f"{EX}a")))]
        assert [f.WhichOneof("frame") for f in frames] == ["header", "solutions", "trailer"]

    async def test_the_typed_client_surfaces_the_refusal(self, harness: Harness) -> None:
        alice = await harness.caller("alice", "org-a")
        shown = await Bound.seeded(alice)
        sha = await Bound.named(alice)
        kg = KnowledgeGraph(alice)
        with pytest.raises(QueryRefusedError) as info:
            async with kg.queries.run(sha, "term", over=[kg.personal("g")], parameters={"s": BlankNode(shown)}) as rows:
                [row async for row in rows]
        assert Bound.refusal(info.value) == (Bound.REFUSED, "term: s takes an IRI or a literal", [])


@pytest.mark.parity
class TestRefusalIsLogged:
    """The in-process engines log what they refuse; the shard has its own logs."""

    async def test_each_refusal_logs_the_variable(self, harness: Harness, caplog: pytest.LogCaptureFixture) -> None:
        harness.skip_live("the in-process engine logs its [VALIDATE] lines")
        caplog.set_level(logging.INFO, logger="digitalkin")
        alice = await harness.caller("alice", "org-a")
        shown = await Bound.seeded(alice)
        sha = await Bound.named(alice)
        with pytest.raises(QueryRefusedError):
            [f async for f in alice.query(Req.select("g", sparql=Bound.SELECT, bindings=[Bound.blank("s", shown)]))]
        with pytest.raises(QueryRefusedError):
            [f async for f in alice.run_named_query(Bound.run(sha, "iri", Bound.blank("s", shown)))]
        assert Build.logged(caplog, "GRAPH-BINDING-BLANK-NODE") == [
            "[VALIDATE GRAPH-BINDING-BLANK-NODE] ?s is bound to a blank node: refused",
            "[VALIDATE GRAPH-BINDING-BLANK-NODE] parameter s is a blank node: refused",
        ]
