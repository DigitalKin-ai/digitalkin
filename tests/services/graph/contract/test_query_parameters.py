"""Query bindings and named-query parameters: the same reason, message, hints and check order on every backend.

The messages and the order are those of the graph service (``query-bindings.ts`` ``bindQuery`` and
``named-query.service.ts`` ``bindingsOf`` / ``check``). A view is a named query, so it follows the same rules.
"""

from typing import Any, ClassVar

import pytest
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2
from tests.services.graph.conftest import EX, Build
from tests.services.graph.contract.builders import Req
from tests.services.graph.contract.conftest import Harness

from digitalkin.services.graph import GraphStrategy, QueryRefusedError

pytestmark = [pytest.mark.service_knowledge_graph, pytest.mark.comp_services, pytest.mark.timeout(60)]

XSD = "http://www.w3.org/2001/XMLSchema#"
READ_HINT = "A value used only in the projection stays unbound: bind it inside the WHERE (BIND or VALUES)."


class Params:
    """Requests and helpers of the parameter tests."""

    KINDS: ClassVar[dict[str, int]] = {
        "term": graph_enums_pb2.PARAMETER_TERM,
        "iri": graph_enums_pb2.PARAMETER_IRI,
        "literal": graph_enums_pb2.PARAMETER_LITERAL,
    }
    ALL = "SELECT ?s ?o WHERE { ?s ?p ?o }"

    @staticmethod
    def iri(name: str, value: str) -> graph_messages_pb2.Binding:
        return graph_messages_pb2.Binding(name=name, value=Build.term(value))

    @staticmethod
    def blank(name: str) -> graph_messages_pb2.Binding:
        return graph_messages_pb2.Binding(name=name, value=graph_messages_pb2.Term(blank_node="b"))

    @staticmethod
    def lit(name: str, lexical: str, datatype: str = "", language: str = "") -> graph_messages_pb2.Binding:
        return graph_messages_pb2.Binding(name=name, value=Build.literal(lexical, datatype, language))

    @staticmethod
    async def seeded(alice: GraphStrategy) -> None:
        """Graph ``g`` at v2: ``a p 1`` and ``b p 2`` (objects are IRIs)."""
        await alice.create_graph(Req.create())
        await alice.apply_patch(Req.patch("g", ("a", "p", "1"), ("b", "p", "2"), expected_version=1))

    @staticmethod
    def refusal(error: QueryRefusedError) -> tuple[int, str, list[str]]:
        return error.reason, error.message, list(error.hints)

    @classmethod
    async def refused(cls, alice: GraphStrategy, request: graph_dto_pb2.QueryRequest) -> tuple[int, str, list[str]]:
        """The refusal an ad hoc query ends with."""
        with pytest.raises(QueryRefusedError) as info:
            [f async for f in alice.query(request)]
        return cls.refusal(info.value)

    @classmethod
    async def rows(cls, alice: GraphStrategy, request: graph_dto_pb2.QueryRequest) -> list[list[str]]:
        """The rows of an ad hoc query."""
        return Build.rows([f async for f in alice.query(request)])

    @staticmethod
    def run(sha: str, query_id: str, *parameters: graph_messages_pb2.Binding, at: int | None = None) -> Any:
        return graph_dto_pb2.RunNamedQueryRequest(
            query_set_sha256=sha, query_id=query_id, graphs=Build.named("g", at=at), parameters=list(parameters)
        )

    @classmethod
    async def named(
        cls,
        alice: GraphStrategy,
        sparql: str,
        *parameters: graph_messages_pb2.QueryParameter,
        ontology: str | None = None,
    ) -> str:
        """Register the one query ``q`` and return the set sha."""
        extra = {"ontology_sha256": ontology} if ontology else {}
        query = graph_messages_pb2.NamedQuery(query_id="q", sparql=sparql, parameters=list(parameters))
        return (
            await alice.register_queries(graph_dto_pb2.RegisterQueriesRequest(queries=[query], **extra))
        ).query_set_sha256

    @staticmethod
    def parameter(name: str, kind: str, *, required: bool = False, datatype: str = "") -> Any:
        return graph_messages_pb2.QueryParameter(
            name=name, kind=Params.KINDS[kind], required=required, datatype=datatype or None
        )

    @classmethod
    async def run_refused(
        cls, alice: GraphStrategy, request: graph_dto_pb2.RunNamedQueryRequest
    ) -> tuple[int, str, list[str]]:
        """The refusal a named query ends with."""
        with pytest.raises(QueryRefusedError) as info:
            [f async for f in alice.run_named_query(request)]
        return cls.refusal(info.value)


REFUSED = graph_enums_pb2.QUERY_PARAMETER_INVALID


@pytest.mark.parity
class TestAdHocBindings:
    """``Query.bindings``: a variable the query does not name, then one no WHERE reads, then a blank node."""

    async def test_a_variable_the_query_does_not_name(self, harness: Harness) -> None:
        alice = await harness.caller("alice", "org-a")
        await Params.seeded(alice)
        request = Req.select("g", sparql=Params.ALL, bindings=[Params.iri("zz", "a")])
        assert await Params.refused(alice, request) == (REFUSED, "?zz is bound, but the query does not name it", [])

    @pytest.mark.parametrize(
        "sparql",
        [
            "SELECT ?s ?x WHERE { ?s ?p ?o }",
            "SELECT ?s WHERE { ?s ?p ?o } ORDER BY ?x",
            "SELECT ?s WHERE { ?s ?p ?o } GROUP BY ?s HAVING (COUNT(?x) > 0)",
            "SELECT ?s WHERE { { SELECT ?s (STR(?x) AS ?n) WHERE { ?s ?p ?o } } }",
        ],
        ids=["projection", "order-by", "having", "sub-query-projection"],
    )
    async def test_a_variable_no_where_reads(self, sparql: str, harness: Harness) -> None:
        alice = await harness.caller("alice", "org-a")
        await Params.seeded(alice)
        request = Req.select("g", sparql=sparql, bindings=[Params.iri("x", "a")])
        assert await Params.refused(alice, request) == (REFUSED, "?x is bound, but no WHERE reads it", [READ_HINT])

    @pytest.mark.parametrize("variant", ["check_only", "past_version"])
    async def test_the_same_refusals_on_a_check_only_query_and_a_past_version(
        self, variant: str, harness: Harness
    ) -> None:
        alice = await harness.caller("alice", "org-a")
        await Params.seeded(alice)
        sparql, binding = ("SELECT ?s ?x WHERE { ?s ?p ?o }", Params.iri("x", "a"))
        if variant == "check_only":
            request = Req.select("g", sparql=sparql, bindings=[binding], check_only=True)
        else:
            request = graph_dto_pb2.QueryRequest(sparql=sparql, graphs=Build.named("g", at=1), bindings=[binding])
        assert await Params.refused(alice, request) == (REFUSED, "?x is bound, but no WHERE reads it", [READ_HINT])

    @pytest.mark.parametrize(
        ("bindings", "message"),
        [
            (["zz", "blank-s"], "?zz is bound, but the query does not name it"),
            (["blank-s", "zz"], "?s is bound to a blank node: a query binds an IRI or a literal"),
            (["x", "zz"], "?x is bound, but no WHERE reads it"),
            (["zz", "x"], "?zz is bound, but the query does not name it"),
            (["blank-x"], "?x is bound, but no WHERE reads it"),
        ],
        ids=["unnamed-first", "blank-first", "unread-first", "unnamed-before-unread", "unread-before-blank"],
    )
    async def test_the_bindings_are_checked_in_request_order_each_one_named_then_read_then_blank(
        self, bindings: list[str], message: str, harness: Harness
    ) -> None:
        alice = await harness.caller("alice", "org-a")
        await Params.seeded(alice)
        made = {
            "zz": Params.iri("zz", "a"),
            "x": Params.iri("x", "a"),
            "blank-s": Params.blank("s"),
            "blank-x": Params.blank("x"),
        }
        request = Req.select("g", sparql="SELECT ?s ?x WHERE { ?s ?p ?o }", bindings=[made[b] for b in bindings])
        reason, text, _ = await Params.refused(alice, request)
        assert (reason, text) == (REFUSED, message)

    async def test_a_variable_a_where_reads_runs_without_being_projected(self, harness: Harness) -> None:
        alice = await harness.caller("alice", "org-a")
        await Params.seeded(alice)
        request = Req.select("g", sparql="SELECT ?s WHERE { ?s ?p ?o }", bindings=[Params.iri("o", "1")])
        assert await Params.rows(alice, request) == [[f"{EX}a"]]

    async def test_a_variable_read_in_a_sub_query_where_runs(self, harness: Harness) -> None:
        alice = await harness.caller("alice", "org-a")
        await Params.seeded(alice)
        sparql = "SELECT ?s WHERE { { SELECT ?s WHERE { ?s ?p ?o } } }"
        request = Req.select("g", sparql=sparql, bindings=[Params.iri("o", "2")])
        assert await Params.rows(alice, request) == [[f"{EX}b"]]

    async def test_a_projected_binding_keeps_its_value_in_the_row(self, harness: Harness) -> None:
        alice = await harness.caller("alice", "org-a")
        await Params.seeded(alice)
        request = Req.select("g", sparql=Params.ALL, bindings=[Params.iri("o", "1")])
        assert await Params.rows(alice, request) == [[f"{EX}a", f"{EX}1"]]


@pytest.mark.parity
class TestNamedParameters:
    """``RunNamedQuery.parameters``: unknown ones first, then each declared parameter in declaration order."""

    async def test_an_unknown_parameter(self, harness: Harness) -> None:
        alice = await harness.caller("alice", "org-a")
        await Params.seeded(alice)
        sha = await Params.named(alice, Params.ALL, Params.parameter("s", "iri"))
        assert await Params.run_refused(alice, Params.run(sha, "q", Params.iri("x", "a"))) == (
            REFUSED,
            "q has no parameter x",
            [],
        )

    async def test_a_missing_required_parameter(self, harness: Harness) -> None:
        alice = await harness.caller("alice", "org-a")
        await Params.seeded(alice)
        sha = await Params.named(alice, Params.ALL, Params.parameter("s", "iri", required=True))
        assert await Params.run_refused(alice, Params.run(sha, "q")) == (REFUSED, "q needs the parameter s", [])

    async def test_an_absent_optional_parameter_stays_unbound(self, harness: Harness) -> None:
        alice = await harness.caller("alice", "org-a")
        await Params.seeded(alice)
        sha = await Params.named(alice, Params.ALL, Params.parameter("s", "iri"))
        frames = [f async for f in alice.run_named_query(Params.run(sha, "q"))]
        assert sorted(Build.rows(frames)) == [[f"{EX}a", f"{EX}1"], [f"{EX}b", f"{EX}2"]]

    @pytest.mark.parametrize(
        ("kind", "datatype", "value", "message"),
        [
            ("term", "", Params.blank("s"), "q: s takes an IRI or a literal"),
            ("iri", "", Params.lit("s", "x"), "q: s takes an IRI"),
            ("literal", "", Params.iri("s", "a"), f"q: s takes a literal of {XSD}string"),
            ("literal", "", Params.lit("s", "1", f"{XSD}integer"), f"q: s takes a literal of {XSD}string"),
            ("literal", f"{XSD}integer", Params.lit("s", "1"), f"q: s takes a literal of {XSD}integer"),
            ("literal", f"{XSD}integer", Params.iri("s", "a"), f"q: s takes a literal of {XSD}integer"),
        ],
        ids=[
            "term-blank",
            "iri-literal",
            "literal-iri",
            "literal-integer-for-string",
            "literal-string-for-integer",
            "literal-iri-for-integer",
        ],
    )
    async def test_a_value_of_the_wrong_kind(
        self, kind: str, datatype: str, value: graph_messages_pb2.Binding, message: str, harness: Harness
    ) -> None:
        alice = await harness.caller("alice", "org-a")
        await Params.seeded(alice)
        sha = await Params.named(alice, Params.ALL, Params.parameter("s", kind, datatype=datatype))
        assert await Params.run_refused(alice, Params.run(sha, "q", value)) == (REFUSED, message, [])

    async def test_a_value_of_the_wrong_kind_on_a_past_version(self, harness: Harness) -> None:
        alice = await harness.caller("alice", "org-a")
        await Params.seeded(alice)
        sha = await Params.named(alice, Params.ALL, Params.parameter("s", "iri"))
        assert await Params.run_refused(alice, Params.run(sha, "q", Params.lit("s", "x"), at=1)) == (
            REFUSED,
            "q: s takes an IRI",
            [],
        )

    async def test_a_language_tagged_literal_fits_a_string_parameter(self, harness: Harness) -> None:
        """From the service source (``bindingsOf``: a literal without datatype is an xsd:string), not probed."""
        alice = await harness.caller("alice", "org-a")
        await Params.seeded(alice)
        sha = await Params.named(alice, Params.ALL, Params.parameter("o", "literal"))
        frames = [f async for f in alice.run_named_query(Params.run(sha, "q", Params.lit("o", "x", language="en")))]
        assert [frames[0].WhichOneof("frame"), frames[-1].WhichOneof("frame")] == ["header", "trailer"]

    async def test_an_iri_the_ontology_does_not_declare(self, harness: Harness) -> None:
        alice = await harness.caller("alice", "org-a")
        await Params.seeded(alice)
        onto = (await alice.pin_ontology(Req.pin(Req.ONTOLOGY))).ontology.sha256
        sha = await Params.named(alice, Params.ALL, Params.parameter("s", "iri"), ontology=onto)
        assert await Params.run_refused(alice, Params.run(sha, "q", Params.iri("s", "a"))) == (
            REFUSED,
            "q: s takes an IRI the ontology declares",
            [],
        )
        frames = [
            f
            async for f in alice.run_named_query(
                Params.run(
                    sha, "q", graph_messages_pb2.Binding(name="s", value=graph_messages_pb2.Term(iri=f"{EX}Thing"))
                )
            )
        ]
        assert [frames[0].WhichOneof("frame"), frames[-1].WhichOneof("frame")] == ["header", "trailer"]

    @pytest.mark.parametrize(
        ("values", "message"),
        [
            ([], "q needs the parameter a"),
            (["b"], "q needs the parameter a"),
            (["a-literal"], "q: a takes an IRI"),
            (["a-literal", "b-literal"], "q: a takes an IRI"),
            (["b-literal"], "q needs the parameter a"),
            (["a-literal", "zz"], "q has no parameter zz"),
            (["zz", "a-literal"], "q has no parameter zz"),
            (["a", "b-literal"], "q: b takes an IRI"),
        ],
        ids=[
            "none",
            "only-b",
            "a-wrong",
            "both-wrong",
            "b-wrong-a-missing",
            "unknown-after",
            "unknown-before",
            "b-wrong",
        ],
    )
    async def test_the_checks_run_unknown_first_then_in_declaration_order(
        self, values: list[str], message: str, harness: Harness
    ) -> None:
        alice = await harness.caller("alice", "org-a")
        await Params.seeded(alice)
        sha = await Params.named(
            alice,
            "SELECT ?a ?b WHERE { ?a ?p ?b }",
            Params.parameter("a", "iri", required=True),
            Params.parameter("b", "iri", required=True),
        )
        made = {
            "a": Params.iri("a", "a"),
            "b": Params.iri("b", "b"),
            "a-literal": Params.lit("a", "x"),
            "b-literal": Params.lit("b", "x"),
            "zz": Params.iri("zz", "a"),
        }
        assert await Params.run_refused(alice, Params.run(sha, "q", *(made[v] for v in values))) == (
            REFUSED,
            message,
            [],
        )


@pytest.mark.parity
class TestRegistrationOfParameters:
    """``RegisterQueries``: a parameter is a variable a WHERE reads, projected or not."""

    @pytest.mark.parametrize(
        "sparql",
        ["SELECT ?s ?x WHERE { ?s ?p ?o }", "SELECT ?s WHERE { ?s ?p ?o } ORDER BY ?x", Params.ALL],
        ids=["projection-only", "order-by-only", "absent"],
    )
    async def test_a_parameter_no_where_reads_is_refused(self, sparql: str, harness: Harness) -> None:
        alice = await harness.caller("alice", "org-a")
        with pytest.raises(QueryRefusedError) as info:
            await Params.named(alice, sparql, Params.parameter("x", "iri"))
        assert Params.refusal(info.value) == (REFUSED, "q: the parameter x is not a variable its WHERE reads", [])

    async def test_a_datatype_on_a_parameter_that_is_not_a_literal(self, harness: Harness) -> None:
        alice = await harness.caller("alice", "org-a")
        with pytest.raises(QueryRefusedError) as info:
            await Params.named(alice, Params.ALL, Params.parameter("s", "iri", datatype=f"{XSD}integer"))
        assert Params.refusal(info.value) == (REFUSED, "q: s has a datatype, so it is a LITERAL parameter", [])

    async def test_the_read_check_comes_before_the_datatype_check(self, harness: Harness) -> None:
        alice = await harness.caller("alice", "org-a")
        with pytest.raises(QueryRefusedError) as info:
            await Params.named(alice, Params.ALL, Params.parameter("x", "iri", datatype=f"{XSD}integer"))
        assert Params.refusal(info.value)[1] == "q: the parameter x is not a variable its WHERE reads"

    async def test_a_parameter_read_but_not_projected_is_registered_and_bound(self, harness: Harness) -> None:
        alice = await harness.caller("alice", "org-a")
        await Params.seeded(alice)
        sha = await Params.named(alice, "SELECT ?s WHERE { ?s ?p ?o }", Params.parameter("o", "iri", required=True))
        frames = [f async for f in alice.run_named_query(Params.run(sha, "q", Params.iri("o", "2")))]
        assert Build.rows(frames) == [[f"{EX}b"]]
