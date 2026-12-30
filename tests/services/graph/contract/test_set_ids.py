"""The id of a registered gate set or query set is the digest of the set as stored (``dk.gate-set.v2`` / ``dk.query-set.v2``).

The format is ``digitalkin/services/graph/digests.py`` and ``tests/shared/digests.jsonl``; the digest is computed here from
the set the service returns, so any backend that stores the set it returns and hashes it as documented passes.
"""

import pytest
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2
from tests.services.graph.conftest import EX
from tests.services.graph.contract.builders import Req
from tests.services.graph.contract.conftest import Backend, Harness

from digitalkin.services.graph.digests import GraphDigests

pytestmark = [pytest.mark.service_knowledge_graph, pytest.mark.comp_services, pytest.mark.timeout(60)]

BUG = "BUG(back): registered set ids are not dk.gate-set.v2 / dk.query-set.v2 yet (agreed 2026-12-09)"


@pytest.mark.parity
class TestRegisteredSetIds:
    GATES = (
        graph_messages_pb2.GateDefinition(
            gate_id="NO-BAD",
            sparql=f"SELECT ?focus WHERE {{ GRAPH {{{{data}}}} {{ ?focus <{EX}bad> ?o }} }}",
            pass_when=graph_enums_pb2.EMPTY,
            stages=[graph_enums_pb2.STAGE_EDIT, graph_enums_pb2.STAGE_AUDIT],
            graph_patterns=["kg-*", "a-*"],
            max_rows=5,
            budget_ms=200,
            description="no bad value",
            version="3",
        ),
        graph_messages_pb2.GateDefinition(
            gate_id="ANY-TRIPLE",
            sparql="ASK { GRAPH {{data}} { ?s ?p ?o } }",
            pass_when=graph_enums_pb2.ASK_TRUE,
            severity=graph_enums_pb2.WARNING,
        ),
    )
    QUERIES = (
        graph_messages_pb2.NamedQuery(
            query_id="by-subject",
            version="2",
            sparql="SELECT ?o WHERE { ?s ?p ?o }",
            parameters=[graph_messages_pb2.QueryParameter(name="s", kind=graph_enums_pb2.PARAMETER_IRI, required=True)],
            budget_ms=500,
            description="the values of a subject",
        ),
        graph_messages_pb2.NamedQuery(query_id="all", sparql="SELECT ?s WHERE { ?s ?p ?o }"),
    )

    @Backend.diverging(BUG)
    async def test_a_gate_set_id_is_the_v2_digest_of_the_stored_set(self, harness: Harness) -> None:
        alice = await harness.caller("alice", "org-a")
        registered = await alice.register_gates(graph_dto_pb2.RegisterGatesRequest(gates=self.GATES))
        assert registered.gate_set_sha256 == GraphDigests.gate_set(registered.gates)

    @Backend.diverging(BUG)
    async def test_a_gate_set_id_under_an_ontology_is_the_v2_digest_with_it(self, harness: Harness) -> None:
        alice = await harness.caller("alice", "org-a")
        sha = Req.sha()
        await alice.pin_ontology(Req.pin())
        request = graph_dto_pb2.RegisterGatesRequest(gates=self.GATES, ontology_sha256=sha)
        registered = await alice.register_gates(request)
        assert registered.gate_set_sha256 == GraphDigests.gate_set(registered.gates, sha)

    @Backend.diverging(BUG)
    async def test_a_query_set_id_is_the_v2_digest_of_the_stored_set(self, harness: Harness) -> None:
        alice = await harness.caller("alice", "org-a")
        registered = await alice.register_queries(graph_dto_pb2.RegisterQueriesRequest(queries=self.QUERIES))
        assert registered.query_set_sha256 == GraphDigests.query_set(registered.queries)

    @Backend.diverging(BUG)
    async def test_a_query_set_id_under_an_ontology_is_the_v2_digest_with_it(self, harness: Harness) -> None:
        alice = await harness.caller("alice", "org-a")
        sha = Req.sha()
        await alice.pin_ontology(Req.pin())
        request = graph_dto_pb2.RegisterQueriesRequest(queries=self.QUERIES, ontology_sha256=sha)
        registered = await alice.register_queries(request)
        assert registered.query_set_sha256 == GraphDigests.query_set(registered.queries, sha)
