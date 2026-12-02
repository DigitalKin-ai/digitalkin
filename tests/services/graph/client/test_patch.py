"""The immutable patch builder and its proto form."""

import pytest
from agentic_mesh_protocol.graph.v1 import graph_messages_pb2

from digitalkin.services.graph.client import (
    IRI,
    AddTriple,
    BlankNode,
    Literal,
    Patch,
    RemoveMatching,
    RemoveTriple,
    ReplaceValues,
    Triple,
)
from digitalkin.services.graph.client.codec import GraphCodec
from digitalkin.services.graph.errors import GraphInvalidRequestError

A, P, Q = IRI("urn:a"), IRI("urn:p"), IRI("urn:q")


class TestBuilder:
    def test_every_method_returns_a_new_patch(self) -> None:
        empty = Patch()
        added = empty.add(A, P, 1)
        assert empty.operations == ()
        assert added is not empty
        assert added.operations == (AddTriple(triple=Triple(subject=A, predicate=P, object=Literal(1))),)

    def test_a_shared_base_can_fork(self) -> None:
        base = Patch().add(A, P, 1)
        left, right = base.add(A, Q, 2), base.remove(A, P, 1)
        assert len(base.operations) == 1
        assert isinstance(left.operations[1], AddTriple)
        assert isinstance(right.operations[1], RemoveTriple)

    def test_the_patch_is_frozen(self) -> None:
        with pytest.raises(ValueError, match="frozen"):
            Patch().operations = ()  # type: ignore[misc]

    def test_object_values_are_typed_and_terms_kept(self) -> None:
        patch = Patch().add(A, P, 3).add(A, P, "x").add(A, P, Q).add(BlankNode("b"), P, BlankNode("c"))
        objects = [op.triple.object for op in patch.operations]  # type: ignore[union-attr]
        assert objects[0] == Literal(3)
        assert objects[1] == Literal("x")
        assert objects[2] == Q
        assert objects[3] == BlankNode("c")

    def test_remove_matching_is_a_pattern(self) -> None:
        op = Patch().remove_matching(subject=A).operations[0]
        assert op == RemoveMatching(subject=A)

    def test_remove_matching_needs_a_subject_or_a_predicate(self) -> None:
        with pytest.raises(GraphInvalidRequestError, match="subject or a predicate"):
            Patch().remove_matching(object="x")
        assert Patch().remove_matching(predicate=P, object="x").operations

    def test_replace(self) -> None:
        op = Patch().replace(A, P, 1, "two").operations[0]
        assert op == ReplaceValues(subject=A, predicate=P, values=(Literal(1), Literal("two")))
        assert Patch().replace(A, P).operations[0].values == ()  # type: ignore[union-attr]

    def test_add_many_copies_once(self) -> None:
        patch = Patch().add_many((A, P, i) for i in range(500))
        assert len(patch.operations) == 500

    def test_concatenation(self) -> None:
        both = Patch().add(A, P, 1) + Patch().remove(A, P, 1)
        assert [type(o) for o in both.operations] == [AddTriple, RemoveTriple]

    def test_a_subject_must_be_a_node(self) -> None:
        with pytest.raises(ValueError):  # noqa: PT011
            Patch().add(Literal(1), P, 1)  # type: ignore[arg-type]

    def test_a_predicate_must_be_an_iri(self) -> None:
        with pytest.raises(ValueError):  # noqa: PT011
            Patch().add(A, BlankNode("p"), 1)  # type: ignore[arg-type]


class TestSparqlUpdate:
    def test_holds_the_text(self) -> None:
        patch = Patch.sparql("INSERT DATA { <urn:a> <urn:p> 1 }")
        assert GraphCodec.patch_to_proto(patch).sparql_update.startswith("INSERT DATA")

    def test_cannot_mix_with_operations(self) -> None:
        with pytest.raises(GraphInvalidRequestError, match="not both"):
            Patch.sparql("INSERT DATA {}").add(A, P, 1)
        with pytest.raises(GraphInvalidRequestError, match="not both"):
            Patch().add(A, P, 1) + Patch.sparql("INSERT DATA {}")


class TestProtoForm:
    def test_operations_in_order(self) -> None:
        patch = Patch().add(A, P, 1).remove(A, P, 2).remove_matching(subject=A, object="x").replace(A, Q, "v")
        body = GraphCodec.patch_to_proto(patch)
        assert [o.WhichOneof("op") for o in body.operations] == ["add", "remove", "remove_matching", "replace_values"]
        added = body.operations[0].add
        assert added.object.literal.lexical == "1"
        assert added.object.literal.datatype.endswith("#integer")
        pattern = body.operations[2].remove_matching
        assert pattern.subject.iri == "urn:a"
        assert not pattern.HasField("predicate")
        assert pattern.object.literal.lexical == "x"
        assert [v.literal.lexical for v in body.operations[3].replace_values.values] == ["v"]

    def test_blank_nodes(self) -> None:
        body = GraphCodec.patch_to_proto(Patch().add(BlankNode("b"), P, BlankNode("c")))
        triple = body.operations[0].add
        assert (triple.subject.blank_node, triple.object.blank_node) == ("b", "c")

    def test_triple_round_trip(self) -> None:
        triple = Triple(subject=A, predicate=P, object=Literal("x", lang="en"))
        assert GraphCodec.triple_from_proto(GraphCodec.triple_to_proto(triple)) == triple

    def test_empty_patch_is_an_empty_body(self) -> None:
        assert GraphCodec.patch_to_proto(Patch()) == graph_messages_pb2.PatchBody()
