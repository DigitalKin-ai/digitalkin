"""The immutable patch builder and its proto form."""

import pytest
from agentic_mesh_protocol.graph.v1 import graph_messages_pb2
from pydantic import ValidationError
from tests.services.graph.client.conftest import Ex, RecordingGraph

from digitalkin.services.graph.client import (
    IRI,
    AddTriple,
    BlankNode,
    KnowledgeGraph,
    Literal,
    Patch,
    RemoveMatching,
    RemoveTriple,
    ReplaceValues,
    Triple,
)
from digitalkin.services.graph.client.codec import GraphCodec
from digitalkin.services.graph.errors import GraphInvalidRequestError

pytestmark = [pytest.mark.service_knowledge_graph, pytest.mark.comp_services, pytest.mark.timeout(10)]


class T:
    """Terms of this file."""

    a = IRI("urn:a")
    p = IRI("urn:p")
    q = IRI("urn:q")
    MIXED = "a patch holds typed operations or a SPARQL Update, not both"

    @staticmethod
    def literal(lexical: str, datatype: str = "") -> graph_messages_pb2.Term:
        """A proto literal term."""
        return graph_messages_pb2.Term(literal=graph_messages_pb2.Literal(lexical=lexical, datatype=datatype))


@pytest.mark.unit
class TestBuilder:
    def test_every_method_returns_a_new_patch(self) -> None:
        empty = Patch()
        added = empty.add(T.a, T.p, 1)
        assert (empty.operations, empty.update) == ((), "")
        assert added is not empty
        assert added.operations == (AddTriple(triple=Triple(subject=T.a, predicate=T.p, object=Literal(1))),)

    def test_a_shared_base_can_fork(self) -> None:
        base = Patch().add(T.a, T.p, 1)
        left, right = base.add(T.a, T.q, 2), base.remove(T.a, T.p, 1)
        first = AddTriple(triple=Triple(subject=T.a, predicate=T.p, object=Literal(1)))
        assert base.operations == (first,)
        assert left.operations == (first, AddTriple(triple=Triple(subject=T.a, predicate=T.q, object=Literal(2))))
        assert right.operations == (first, RemoveTriple(triple=Triple(subject=T.a, predicate=T.p, object=Literal(1))))

    def test_the_patch_is_frozen(self) -> None:
        patch = Patch().add(T.a, T.p, 1)
        with pytest.raises(ValidationError, match="Instance is frozen"):
            patch.operations = ()  # type: ignore[misc]
        assert patch.operations == (AddTriple(triple=Triple(subject=T.a, predicate=T.p, object=Literal(1))),)

    def test_object_values_are_typed_and_terms_kept(self) -> None:
        patch = Patch().add(T.a, T.p, 3).add(T.a, T.p, "x").add(T.a, T.p, T.q).add(BlankNode("b"), T.p, BlankNode("c"))
        assert [op.triple.object for op in patch.operations] == [  # type: ignore[union-attr]
            Literal(3),
            Literal("x"),
            T.q,
            BlankNode("c"),
        ]
        assert patch.operations[3].triple.subject == BlankNode("b")  # type: ignore[union-attr]

    def test_a_str_object_is_a_literal_never_an_iri(self) -> None:
        [op] = Patch().add(T.a, T.p, "urn:q").operations
        assert op.triple.object == Literal("urn:q")  # type: ignore[union-attr]

    @pytest.mark.parametrize(
        ("kw", "expected"),
        [
            ({"subject": T.a}, RemoveMatching(subject=T.a)),
            ({"predicate": T.p, "object": "x"}, RemoveMatching(predicate=T.p, object=Literal("x"))),
            ({"subject": T.a, "predicate": T.p}, RemoveMatching(subject=T.a, predicate=T.p)),
        ],
    )
    def test_remove_matching_is_a_pattern(self, kw: dict[str, object], expected: RemoveMatching) -> None:
        assert Patch().remove_matching(**kw).operations == (expected,)  # type: ignore[arg-type]

    @pytest.mark.parametrize("kw", [{}, {"object": "x"}])
    def test_remove_matching_needs_a_subject_or_a_predicate(self, kw: dict[str, object]) -> None:
        with pytest.raises(GraphInvalidRequestError) as caught:
            Patch().remove_matching(**kw)  # type: ignore[arg-type]
        assert str(caught.value) == "remove_matching needs a subject or a predicate"

    def test_replace(self) -> None:
        assert Patch().replace(T.a, T.p, 1, "two").operations == (
            ReplaceValues(subject=T.a, predicate=T.p, values=(Literal(1), Literal("two"))),
        )
        assert Patch().replace(T.a, T.p).operations == (ReplaceValues(subject=T.a, predicate=T.p, values=()),)

    def test_add_many_keeps_the_order(self) -> None:
        patch = Patch().add(T.a, T.q, "first").add_many((T.a, T.p, i) for i in range(500))
        assert [op.triple.object for op in patch.operations] == [  # type: ignore[union-attr]
            Literal("first"),
            *(Literal(i) for i in range(500)),
        ]

    def test_add_many_of_nothing(self) -> None:
        assert Patch().add_many([]).operations == ()

    def test_concatenation(self) -> None:
        left, right = Patch().add(T.a, T.p, 1), Patch().remove(T.a, T.p, 1)
        both = left + right
        assert both.operations == (*left.operations, *right.operations)
        assert (left.operations, right.operations) == (both.operations[:1], both.operations[1:])
        assert (Patch() + left).operations == left.operations

    @pytest.mark.parametrize(
        ("subject", "predicate", "field"),
        [
            (Literal(1), IRI("urn:p"), "subject.IRI"),
            ("urn:a", IRI("urn:p"), "subject.IRI"),
            (IRI("urn:a"), BlankNode("p"), "predicate"),
            (IRI("urn:a"), "urn:p", "predicate"),
        ],
    )
    def test_a_subject_must_be_a_node_and_a_predicate_an_iri(
        self, subject: object, predicate: object, field: str
    ) -> None:
        with pytest.raises(ValidationError) as caught:
            Patch().add(subject, predicate, 1)  # type: ignore[arg-type]
        assert caught.value.title == "Triple"
        assert field in str(caught.value)


@pytest.mark.contract
class TestSparqlUpdate:
    def test_holds_the_text(self) -> None:
        patch = Patch.sparql("INSERT DATA { <urn:a> <urn:p> 'é' }")
        assert (patch.operations, patch.update) == ((), "INSERT DATA { <urn:a> <urn:p> 'é' }")
        assert GraphCodec.patch_to_proto(patch) == graph_messages_pb2.PatchBody(
            sparql_update="INSERT DATA { <urn:a> <urn:p> 'é' }"
        )

    @pytest.mark.parametrize(
        "mix",
        [
            lambda: Patch.sparql("INSERT DATA {}").add(T.a, T.p, 1),
            lambda: Patch.sparql("INSERT DATA {}").remove_matching(subject=T.a),
            lambda: Patch().add(T.a, T.p, 1) + Patch.sparql("INSERT DATA {}"),
            lambda: Patch.sparql("INSERT DATA {}") + Patch().add(T.a, T.p, 1),
        ],
    )
    def test_cannot_mix_with_operations(self, mix: object) -> None:
        with pytest.raises(GraphInvalidRequestError) as caught:
            mix()  # type: ignore[operator]
        assert str(caught.value) == T.MIXED


@pytest.mark.wire
class TestProtoForm:
    def test_operations_in_order(self) -> None:
        patch = (
            Patch()
            .add(T.a, T.p, 1)
            .remove(T.a, T.p, 2)
            .remove_matching(subject=T.a, object="x")
            .replace(T.a, T.q, "v", 2)
        )
        a, p, q = (graph_messages_pb2.Term(iri=t.value) for t in (T.a, T.p, T.q))
        assert GraphCodec.patch_to_proto(patch) == graph_messages_pb2.PatchBody(
            operations=[
                graph_messages_pb2.PatchOperation(
                    add=graph_messages_pb2.Triple(subject=a, predicate=p, object=T.literal("1", Ex.XSD + "integer"))
                ),
                graph_messages_pb2.PatchOperation(
                    remove=graph_messages_pb2.Triple(subject=a, predicate=p, object=T.literal("2", Ex.XSD + "integer"))
                ),
                graph_messages_pb2.PatchOperation(
                    remove_matching=graph_messages_pb2.TriplePattern(subject=a, object=T.literal("x"))
                ),
                graph_messages_pb2.PatchOperation(
                    replace_values=graph_messages_pb2.ReplaceValues(
                        subject=a, predicate=q, values=[T.literal("v"), T.literal("2", Ex.XSD + "integer")]
                    )
                ),
            ]
        )

    def test_blank_nodes(self) -> None:
        [op] = GraphCodec.patch_to_proto(Patch().add(BlankNode("b"), T.p, BlankNode("c"))).operations
        assert (op.add.subject, op.add.object) == (
            graph_messages_pb2.Term(blank_node="b"),
            graph_messages_pb2.Term(blank_node="c"),
        )

    @pytest.mark.parametrize("obj", [Literal("x", lang="en"), T.q, BlankNode("z"), Literal(2**63 - 1)])
    def test_triple_round_trip(self, obj: Literal | IRI | BlankNode) -> None:
        triple = Triple(subject=T.a, predicate=T.p, object=obj)
        assert GraphCodec.triple_from_proto(GraphCodec.triple_to_proto(triple)) == triple

    def test_empty_patch_is_an_empty_body(self) -> None:
        assert GraphCodec.patch_to_proto(Patch()) == graph_messages_pb2.PatchBody()


@pytest.mark.edge_case
class TestBodyBounds:
    """A patch body holds 1 to 1000 operations or one SPARQL Update, refused before anything is written."""

    @pytest.fixture
    async def solo(self) -> KnowledgeGraph:
        kg = KnowledgeGraph(RecordingGraph("missions:m1", "setups:s1", "setup_versions:sv-0000000001"))
        await kg.personal("g").create()
        return kg

    @pytest.mark.parametrize(
        ("patch", "rule"),
        [
            (Patch(), "patch: set operations or sparql_update, not both, and not neither"),
            (Patch.sparql(""), "patch: set operations or sparql_update, not both, and not neither"),
            (
                Patch().add_many((IRI("urn:a"), IRI("urn:p"), i) for i in range(1001)),
                "patch.operations: must contain no more than 1000 item(s)",
            ),
            (Patch.sparql("#" * 262145), "patch.sparql_update: must be at most 262144 characters"),
        ],
    )
    async def test_a_body_out_of_bounds_is_refused(self, solo: KnowledgeGraph, patch: Patch, rule: str) -> None:
        g = solo.personal("g")
        with pytest.raises(GraphInvalidRequestError) as caught:
            await g.patch(patch)
        assert str(caught.value) == f"invalid ApplyPatchRequest: {rule}"
        details = await g.get()
        assert details is not None
        assert details.graph.version == 1

    async def test_a_thousand_operations_are_accepted(self, solo: KnowledgeGraph) -> None:
        result = await solo.personal("g").patch(Patch().add_many((T.a, T.p, i) for i in range(1000)))
        assert (result.version, result.triples_added, result.graph.triple_count) == (2, 1000, 1000)
