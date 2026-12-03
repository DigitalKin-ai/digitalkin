"""C-22 integer bounds, end to end on both strategies: versions within 0..2**53, integers within 64 bits signed.

The SDK client refuses out-of-bound values before sending (``WireInt.check``). The xfail cases are the known gaps
against the graph service, kept visible until they are aligned with the back: a raw request that skips the client
(another SDK version, a hand-built proto) still reaches the local engine, which accepts it. The shared corpus
(``literals.jsonl`` ``integer-huge``) still expects a 30-digit ``xsd:integer`` to be accepted.
"""

import pytest
from agentic_mesh_protocol.graph.v1 import graph_enums_pb2
from tests.services.graph.contract.builders import Req
from tests.services.graph.contract.conftest import UncheckedGrpcGraph

from digitalkin.services.graph import GraphInvalidRequestError
from digitalkin.services.graph.client import IRI, KnowledgeGraph, Literal, Patch, SchemaMode

pytestmark = pytest.mark.contract

EX = "http://example.org/"
C22_GAP = "C-22 gap with the graph service: the local engine accepts it, the back refuses it (DEV-993)"


class TestClientRefusesBeforeSending:
    async def test_integer_literal_beyond_64_bits(self, harness) -> None:
        kg = KnowledgeGraph(await harness.caller("alice"))
        with pytest.raises(GraphInvalidRequestError, match="64 bits"):
            await kg.personal("g").patch(
                Patch().add(IRI(EX + "a"), IRI(EX + "p"), Literal(2**64)), create=SchemaMode.OPEN
            )
        assert await kg.personal("g").get() is None

    async def test_integer_literal_at_64_bits_signed_bounds(self, harness) -> None:
        kg = KnowledgeGraph(await harness.caller("alice"))
        patch = Patch().add(IRI(EX + "a"), IRI(EX + "p"), 2**63 - 1).add(IRI(EX + "a"), IRI(EX + "q"), -(2**63))
        assert (await kg.personal("g").patch(patch, create=SchemaMode.OPEN)).version == 1

    async def test_version_beyond_2_53(self, harness) -> None:
        kg = KnowledgeGraph(await harness.caller("alice"))
        g = kg.personal("g")
        await g.patch(Patch().add(IRI(EX + "a"), IRI(EX + "p"), 1), create=SchemaMode.OPEN)
        with pytest.raises(GraphInvalidRequestError, match=r"2\*\*53"):
            await g.patch(Patch().add(IRI(EX + "a"), IRI(EX + "p"), 2), expected_version=2**53 + 1)
        with pytest.raises(GraphInvalidRequestError, match=r"2\*\*53"):
            await g.drop(expected_version=2**53 + 1)
        details = await g.get()
        assert details is not None
        assert details.graph.version == 1


class TestRawRequestSkippingTheClient:
    @pytest.mark.xfail(strict=True, reason=C22_GAP)
    async def test_lexical_integer_beyond_64_bits(self, harness) -> None:
        alice = await harness.caller("alice", client_cls=UncheckedGrpcGraph)
        with pytest.raises(GraphInvalidRequestError):
            await alice.apply_patch(
                Req.patch("g", ("a", "p", 2**100), create_if_missing=True, schema_mode=graph_enums_pb2.OPEN)
            )

    @pytest.mark.xfail(strict=True, reason=C22_GAP)
    async def test_version_beyond_2_53(self, harness) -> None:
        alice = await harness.caller("alice", client_cls=UncheckedGrpcGraph)
        await alice.apply_patch(Req.patch("g", ("a", "p", 1), create_if_missing=True, schema_mode=graph_enums_pb2.OPEN))
        with pytest.raises(GraphInvalidRequestError):
            await alice.apply_patch(Req.patch("g", ("a", "p", 2), expected_version=2**53 + 1))
