"""Integer bounds (C-22) on every backend: versions within the JS safe range, integer literals within 64 bits signed.

The graph service holds versions as JS safe integers (``0..2**53 - 1``, ``Number.MAX_SAFE_INTEGER``) and refuses an
``xsd:integer`` outside 64 bits signed with ``LITERAL_FORMAT`` (plan C-5 / C-22). The SDK client refuses both before
sending (``WireInt.check``); a raw request that skips the client (another SDK, a hand-built proto) reaches the server,
which must refuse it the same way.
"""

import pytest
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2
from tests.services.graph.conftest import EX, Build
from tests.services.graph.contract.builders import Req
from tests.services.graph.contract.conftest import Harness, UncheckedGrpcGraph

from digitalkin.services.graph import GateViolationError, GraphInvalidRequestError, VersionConflictError
from digitalkin.services.graph.client import IRI, GraphHandle, KnowledgeGraph, Literal, Patch, SchemaMode

pytestmark = [pytest.mark.service_knowledge_graph, pytest.mark.comp_services, pytest.mark.timeout(60)]


class Ints:
    """Bounds and raw requests of the integer tests."""

    MAX_SAFE = 2**53 - 1
    INT64_MIN, INT64_MAX = -(2**63), 2**63 - 1
    XSD = "http://www.w3.org/2001/XMLSchema#"

    @staticmethod
    def literal(lexical: str, datatype: str = "integer") -> graph_messages_pb2.PatchBody:
        obj = graph_messages_pb2.Term(literal=graph_messages_pb2.Literal(lexical=lexical, datatype=Ints.XSD + datatype))
        triple = graph_messages_pb2.Triple(
            subject=graph_messages_pb2.Term(iri=EX + "a"), predicate=graph_messages_pb2.Term(iri=EX + "p"), object=obj
        )
        return graph_messages_pb2.PatchBody(operations=[graph_messages_pb2.PatchOperation(add=triple)])

    @staticmethod
    def add(value: object) -> Patch:
        return Patch().add(IRI(EX + "a"), IRI(EX + "p"), value)

    @staticmethod
    async def graph(harness: Harness) -> GraphHandle:
        """Alice's empty open graph ``g`` at version 1, through the facade."""
        alice = await harness.caller("alice")
        await alice.create_graph(Req.create())
        return KnowledgeGraph(alice).personal("g")


@pytest.mark.parity
class TestLiteralBounds:
    """An integer literal from ``-2**63`` to ``2**63 - 1`` is stored; one past either end never is."""

    async def test_the_64_bit_bounds_are_stored(self, harness: Harness) -> None:
        g = await Ints.graph(harness)
        patch = Ints.add(Ints.INT64_MAX).add(IRI(EX + "a"), IRI(EX + "q"), Ints.INT64_MIN)
        result = await g.patch(patch, expected_version=1)
        assert (result.version, result.triples_added) == (2, 2)

    @pytest.mark.parametrize("value", [2**63, -(2**63) - 1, 2**64], ids=["max+1", "min-1", "2**64"])
    async def test_the_client_refuses_one_past_the_bounds(self, value: int, harness: Harness) -> None:
        kg = KnowledgeGraph(await harness.caller("alice"))
        with pytest.raises(GraphInvalidRequestError, match=f"integer {value} does not fit 64 bits signed"):
            await kg.personal("g").patch(
                Patch().add(IRI(EX + "a"), IRI(EX + "p"), Literal(value)), create=SchemaMode.OPEN
            )
        assert await kg.personal("g").get() is None

    @pytest.mark.parametrize("value", [2**63, -(2**63) - 1, 2**100], ids=["max+1", "min-1", "2**100"])
    async def test_the_server_refuses_a_raw_literal_past_the_bounds(self, value: int, harness: Harness) -> None:
        alice = await harness.caller("alice", client_cls=UncheckedGrpcGraph)
        await alice.create_graph(Req.create())
        with pytest.raises(GateViolationError) as refused:
            await alice.apply_patch(graph_dto_pb2.ApplyPatchRequest(ref=Build.ref(), patch=Ints.literal(str(value))))
        assert refused.value.reason_name == "LITERAL_FORMAT"
        assert (await alice.get_graph(Req.get())).graph.version == 1

    async def test_the_server_stores_a_raw_literal_at_the_bounds(self, harness: Harness) -> None:
        alice = await harness.caller("alice", client_cls=UncheckedGrpcGraph)
        await alice.create_graph(Req.create())
        for version, value in enumerate((Ints.INT64_MAX, Ints.INT64_MIN), start=2):
            result = await alice.apply_patch(
                graph_dto_pb2.ApplyPatchRequest(ref=Build.ref(), patch=Ints.literal(str(value)))
            )
            assert (result.graph.version, result.triples_added) == (version, 1)


@pytest.mark.parity
class TestVersionBounds:
    """A version up to ``2**53 - 1`` travels exactly; past it, the request is malformed."""

    async def test_the_max_safe_version_is_echoed_exactly(self, harness: Harness) -> None:
        g = await Ints.graph(harness)
        with pytest.raises(VersionConflictError) as conflict:
            await g.patch(Ints.add(2), expected_version=Ints.MAX_SAFE)
        assert (conflict.value.reason_name, conflict.value.expected_version, conflict.value.actual_version) == (
            "VERSION_CONFLICT",
            Ints.MAX_SAFE,
            1,
        )

    async def test_the_client_refuses_a_version_past_the_safe_range(self, harness: Harness) -> None:
        g = await Ints.graph(harness)
        with pytest.raises(GraphInvalidRequestError, match=rf"version {Ints.MAX_SAFE + 1} is outside 0\.\.2\*\*53 - 1"):
            await g.patch(Ints.add(2), expected_version=Ints.MAX_SAFE + 1)
        details = await g.get()
        assert details is not None
        assert details.graph.version == 1

    @pytest.mark.parametrize("version", [2**53 + 1, 2**63 - 1], ids=["2**53+1", "int64-max"])
    async def test_the_client_refuses_a_version_far_past_the_safe_range(self, version: int, harness: Harness) -> None:
        g = await Ints.graph(harness)
        with pytest.raises(GraphInvalidRequestError, match=r"outside 0\.\.2\*\*53"):
            await g.patch(Ints.add(2), expected_version=version)
        with pytest.raises(GraphInvalidRequestError, match=r"outside 0\.\.2\*\*53"):
            await g.drop(expected_version=version)
        details = await g.get()
        assert details is not None
        assert (details.graph.version, details.graph.status) == (1, graph_enums_pb2.ACTIVE)

    @pytest.mark.parametrize("version", [2**53 + 1, 2**63 - 1], ids=["2**53+1", "int64-max"])
    async def test_the_server_refuses_a_raw_version_past_the_safe_range(self, version: int, harness: Harness) -> None:
        alice = await harness.caller("alice", client_cls=UncheckedGrpcGraph)
        await alice.create_graph(Req.create())
        with pytest.raises(GraphInvalidRequestError, match=str(version)):
            await alice.apply_patch(Req.patch("g", ("a", "p", "2"), expected_version=version))
        assert (await alice.get_graph(Req.get())).graph.version == 1


@pytest.mark.parity
class TestLiteralFormat:
    """An ill-typed literal, or an ``xsd:decimal`` past 18 decimals or 10**20 (plan C-5), is refused: LITERAL_FORMAT."""

    @pytest.mark.parametrize(
        ("lexical", "datatype"),
        [
            ("abc", "integer"),
            ("1.0", "integer"),
            ("one", "double"),
            ("yes", "boolean"),
            ("0.1234567890123456789", "decimal"),
            ("100000000000000000000", "decimal"),
        ],
        ids=["integer-abc", "integer-1.0", "double-one", "boolean-yes", "decimal-19-places", "decimal-10**20"],
    )
    async def test_refused(self, lexical: str, datatype: str, harness: Harness) -> None:
        alice = await harness.caller("alice", client_cls=UncheckedGrpcGraph)
        await alice.create_graph(Req.create())
        with pytest.raises(GateViolationError) as refused:
            await alice.apply_patch(
                graph_dto_pb2.ApplyPatchRequest(ref=Build.ref(), patch=Ints.literal(lexical, datatype))
            )
        assert refused.value.reason_name == "LITERAL_FORMAT"
        assert (await alice.get_graph(Req.get())).graph.version == 1

    @pytest.mark.parametrize("lexical", ["0.123456789012345678", "99999999999999999999", "-99999999999999999999.5"])
    async def test_decimals_within_the_bounds_are_stored(self, lexical: str, harness: Harness) -> None:
        alice = await harness.caller("alice", client_cls=UncheckedGrpcGraph)
        await alice.create_graph(Req.create())
        result = await alice.apply_patch(
            graph_dto_pb2.ApplyPatchRequest(ref=Build.ref(), patch=Ints.literal(lexical, "decimal"))
        )
        assert (result.graph.version, result.triples_added) == (2, 1)
