"""``LITERAL_FORMAT``: DefaultGraph refuses an ill-typed or out-of-range literal on every write path, nothing written."""

import logging

import pyoxigraph as ox
import pytest
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2
from tests.services.graph.conftest import EX, Build

from digitalkin.services.graph import DefaultGraph, GateViolationError
from digitalkin.services.graph.canonical import GraphCanonicalizer
from digitalkin.services.graph.xsd import XsdLexical

pytestmark = [pytest.mark.service_knowledge_graph, pytest.mark.timeout(60)]

XSD = XsdLexical.NS
I64_MAX, I64_MIN = 2**63 - 1, -(2**63)


class Lit:
    """Builders of the requests of these tests."""

    @staticmethod
    def term(lexical: str, name: str) -> graph_messages_pb2.Term:
        return Build.literal(lexical, XSD + name)

    @classmethod
    def add(cls, lexical: str, name: str = "integer", subject: str = "a") -> graph_messages_pb2.PatchBody:
        return Build.add((subject, "p", cls.term(lexical, name)))

    @staticmethod
    def message(problem: str, lexical: str, name: str) -> str:
        return f"{problem} literal {lexical[:64]!r}^^<{XSD}{name}>"

    @staticmethod
    def nt(lexical: str, name: str) -> bytes:
        return f'<{EX}a> <{EX}p> "{lexical}"^^<{XSD}{name}> .\n'.encode()


@pytest.mark.unit
class TestProblem:
    """What ``XsdLexical.problem`` says of one literal."""

    @pytest.mark.parametrize(
        ("lexical", "name", "expected"),
        [
            ("abc", "integer", "ill_typed"),
            ("1.0", "integer", "ill_typed"),
            ("", "integer", "ill_typed"),
            ("one", "double", "ill_typed"),
            ("yes", "boolean", "ill_typed"),
            ("2026-02-30", "date", "ill_typed"),
            ("abc", "decimal", "ill_typed"),
            (str(I64_MAX), "integer", ""),
            (str(I64_MIN), "integer", ""),
            (str(I64_MAX + 1), "integer", "out_of_range"),
            (str(I64_MIN - 1), "integer", "out_of_range"),
            (str(2**100), "integer", "out_of_range"),
            ("+000123456789012345678901234567890", "integer", "out_of_range"),
            ("-0000000000000000000000000000000000000000000000000000", "integer", ""),
            ("0" * 5000 + "7", "integer", ""),
            ("1" + "0" * 5000, "integer", "out_of_range"),
            ("127", "byte", ""),
            ("128", "byte", "out_of_range"),
            ("-129", "byte", "out_of_range"),
            ("-1", "nonNegativeInteger", "out_of_range"),
            ("0", "positiveInteger", "out_of_range"),
            ("1", "negativeInteger", "out_of_range"),
            (str(I64_MAX), "long", ""),
            (str(I64_MAX + 1), "long", "out_of_range"),
            (str(I64_MAX), "unsignedLong", ""),
            (str(I64_MAX + 1), "unsignedLong", "out_of_range"),
            ("4294967295", "unsignedInt", ""),
            ("4294967296", "unsignedInt", "out_of_range"),
            ("0.123456789012345678", "decimal", ""),
            ("0.1234567890123456789", "decimal", "out_of_range"),
            ("-0.1234567890123456789", "decimal", "out_of_range"),
            (".123456789012345678", "decimal", ""),
            (".1234567890123456789", "decimal", "out_of_range"),
            ("1.0000000000000000000", "decimal", "out_of_range"),
            ("99999999999999999999", "decimal", ""),
            ("-99999999999999999999.5", "decimal", ""),
            ("100000000000000000000", "decimal", "out_of_range"),
            ("-100000000000000000000", "decimal", "out_of_range"),
            ("000000000000000000000000099999999999999999999", "decimal", ""),
            ("100000000000000000000.5", "decimal", "out_of_range"),
            ("1E400", "double", ""),
            ("INF", "float", ""),
        ],
    )
    def test_problem(self, lexical: str, name: str, expected: str) -> None:
        assert XsdLexical.problem(lexical, XSD + name) == expected

    def test_other_datatypes_and_languages_are_never_refused(self) -> None:
        assert [XsdLexical.problem("abc", d) for d in ("", XSD + "string", XSD + "anyURI", "http://example.org/t")] == [
            "",
            "",
            "",
            "",
        ]


@pytest.mark.edge_case
class TestRefusedOnEveryWritePath:
    """Each write RPC refuses the literal with the whole ``GraphError`` and keeps graph, version and content."""

    BAD = (("abc", "integer", "ill_typed"), (str(2**63), "integer", "out_of_range"))

    @pytest.fixture
    async def kept(self, alice: DefaultGraph) -> list[list[str]]:
        await Build.create(alice)
        await alice.apply_patch(Build.patch("g", graph_enums_pb2.USERS, ("k", "p", "1"), expected_version=1))
        return await Build.content(alice)

    @staticmethod
    async def intact(alice: DefaultGraph, content: list[list[str]]) -> None:
        assert ((await Build.get(alice)).graph.version, await Build.content(alice)) == (2, content)

    @pytest.mark.parametrize(("lexical", "name", "problem"), BAD)
    async def test_apply_patch_add(self, alice, kept, caplog, lexical, name, problem) -> None:
        caplog.set_level(logging.INFO, logger="digitalkin")
        with pytest.raises(GateViolationError) as refused:
            await alice.apply_patch(
                graph_dto_pb2.ApplyPatchRequest(ref=Build.ref(), patch=Lit.add(lexical, name), expected_version=2)
            )
        assert (refused.value.reason_name, refused.value.message, refused.value.batch_item_index) == (
            "LITERAL_FORMAT",
            Lit.message(problem, lexical, name),
            None,
        )
        assert Build.logged(caplog, "GRAPH-LITERAL-FORMAT") == [
            f"[VALIDATE GRAPH-LITERAL-FORMAT] {Lit.message(problem, lexical, name)}"
        ]
        await self.intact(alice, kept)

    async def test_apply_patch_replace_values(self, alice, kept) -> None:
        op = graph_messages_pb2.PatchOperation(
            replace_values=graph_messages_pb2.ReplaceValues(
                subject=Build.term("k"),
                predicate=Build.term("p"),
                values=[Lit.term("2", "integer"), Lit.term("yes", "boolean")],
            )
        )
        with pytest.raises(GateViolationError) as refused:
            await alice.apply_patch(Build.ops("g", op))
        assert (refused.value.reason_name, refused.value.message) == (
            "LITERAL_FORMAT",
            Lit.message("ill_typed", "yes", "boolean"),
        )
        await self.intact(alice, kept)

    async def test_apply_patch_with_a_create_writes_nothing(self, alice) -> None:
        with pytest.raises(GateViolationError) as refused:
            await alice.apply_patch(
                Build.ops(
                    "new",
                    *Lit.add("1.0", "integer").operations,
                    create_if_missing=True,
                    schema_mode=graph_enums_pb2.OPEN,
                )
            )
        assert (refused.value.reason_name, refused.value.message) == (
            "LITERAL_FORMAT",
            Lit.message("ill_typed", "1.0", "integer"),
        )
        with pytest.raises(Exception, match="GRAPH_NOT_FOUND") as missing:
            await Build.get(alice, "new")
        assert missing.value.reason_name == "GRAPH_NOT_FOUND"

    async def test_apply_patch_sparql_update(self, alice, kept) -> None:
        update = f'INSERT DATA {{ <{EX}a> <{EX}p> "9223372036854775808"^^<{XSD}integer> }}'
        with pytest.raises(GateViolationError) as refused:
            await alice.apply_patch(
                graph_dto_pb2.ApplyPatchRequest(
                    ref=Build.ref(), patch=graph_messages_pb2.PatchBody(sparql_update=update)
                )
            )
        assert (refused.value.reason_name, refused.value.message) == (
            "LITERAL_FORMAT",
            Lit.message("out_of_range", "9223372036854775808", "integer"),
        )
        await self.intact(alice, kept)

    async def test_apply_batch_names_the_item(self, alice, kept) -> None:
        await Build.create(alice, "h")
        items = [
            graph_dto_pb2.BatchItem(ref=Build.ref("h"), patch=Lit.add("1", "integer")),
            graph_dto_pb2.BatchItem(ref=Build.ref(), patch=Lit.add("-9223372036854775809", "integer")),
        ]
        with pytest.raises(GateViolationError) as refused:
            await alice.apply_batch(graph_dto_pb2.ApplyBatchRequest(items=items))
        assert (refused.value.reason_name, refused.value.message, refused.value.batch_item_index) == (
            "LITERAL_FORMAT",
            Lit.message("out_of_range", "-9223372036854775809", "integer"),
            1,
        )
        assert ((await Build.get(alice, "h")).graph.version, await Build.content(alice, "h")) == (1, [])
        await self.intact(alice, kept)

    @pytest.mark.parametrize(("lexical", "name", "problem"), BAD)
    async def test_import(self, alice, kept, lexical, name, problem) -> None:
        header = graph_dto_pb2.ImportHeader(
            ref=Build.ref(), mode=graph_enums_pb2.MERGE, format=graph_enums_pb2.N_TRIPLES
        )
        with pytest.raises(GateViolationError) as refused:
            await alice.import_graph(header, [Lit.nt(lexical, name)])
        assert (refused.value.reason_name, refused.value.message) == (
            "LITERAL_FORMAT",
            Lit.message(problem, lexical, name),
        )
        await self.intact(alice, kept)

    async def test_import_replace_keeps_the_content(self, alice, kept) -> None:
        header = graph_dto_pb2.ImportHeader(
            ref=Build.ref(), mode=graph_enums_pb2.REPLACE, format=graph_enums_pb2.N_TRIPLES
        )
        with pytest.raises(GateViolationError) as refused:
            await alice.import_graph(header, [Lit.nt("one", "double")])
        assert (refused.value.reason_name, refused.value.message) == (
            "LITERAL_FORMAT",
            Lit.message("ill_typed", "one", "double"),
        )
        await self.intact(alice, kept)

    @pytest.mark.parametrize(("lexical", "name", "problem"), BAD)
    async def test_pin_ontology(self, alice, db, lexical, name, problem) -> None:
        doc = (
            f"<{EX}Thing> <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <http://www.w3.org/2002/07/owl#Class> .\n"
            f"<{EX}knows> <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> "
            "<http://www.w3.org/2002/07/owl#ObjectProperty> .\n"
        ).encode() + Lit.nt(lexical, name)
        sha = GraphCanonicalizer.digest({q.triple for q in ox.parse(doc, format=ox.RdfFormat.N_TRIPLES)})
        before = (dict(db.ontologies), len(db.store))
        with pytest.raises(GateViolationError) as refused:
            await alice.pin_ontology(
                graph_dto_pb2.PinOntologyRequest(expected_sha256=sha, format=graph_enums_pb2.N_TRIPLES, content=doc)
            )
        assert (refused.value.reason_name, refused.value.message) == (
            "LITERAL_FORMAT",
            Lit.message(problem, lexical, name),
        )
        assert (dict(db.ontologies), len(db.store)) == before

    async def test_a_long_lexical_is_cut_in_the_message(self, alice, kept) -> None:
        lexical = "9" * 300
        with pytest.raises(GateViolationError) as refused:
            await alice.apply_patch(Build.ops("g", *Lit.add(lexical, "integer").operations))
        assert refused.value.message == f"out_of_range literal '{'9' * 64}'^^<{XSD}integer>"
        await self.intact(alice, kept)


@pytest.mark.edge_case
class TestAcceptedAtTheBounds:
    """The edges of the ranges are stored; one past is refused (covered above)."""

    @pytest.mark.parametrize(
        ("lexical", "name"),
        [
            (str(I64_MAX), "integer"),
            (str(I64_MIN), "integer"),
            (str(I64_MAX), "long"),
            ("127", "byte"),
            ("-128", "byte"),
            ("255", "unsignedByte"),
            ("0.123456789012345678", "decimal"),
            ("99999999999999999999", "decimal"),
            ("-99999999999999999999.5", "decimal"),
            ("INF", "double"),
            ("true", "boolean"),
        ],
    )
    async def test_stored(self, alice, lexical: str, name: str) -> None:
        await Build.create(alice)
        written = await alice.apply_patch(Build.ops("g", *Lit.add(lexical, name).operations, expected_version=1))
        assert (written.graph.version, written.triples_added, await Build.content(alice)) == (
            2,
            1,
            [[EX + "a", EX + "p", lexical]],
        )

    async def test_remove_of_an_unknown_literal_is_still_a_skip(self, alice) -> None:
        await Build.create(alice)
        op = graph_messages_pb2.PatchOperation(remove=Build.triple("a", "p", Lit.term("2", "integer")))
        written = await alice.apply_patch(Build.ops("g", op))
        assert (written.unchanged, written.operations_skipped) == (True, 1)
