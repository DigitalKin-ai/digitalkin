"""``LITERAL_FORMAT``: DefaultGraph refuses an ill-typed or out-of-range literal on every write path, nothing written."""

import logging

import pyoxigraph as ox
import pytest
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2
from tests.services.graph.conftest import EX, Build

from digitalkin.services.graph import DefaultGraph, GateViolationError, GraphInvalidRequestError
from digitalkin.services.graph.canonical import GraphCanonicalizer
from digitalkin.services.graph.xsd import XsdLexical

pytestmark = [pytest.mark.service_knowledge_graph, pytest.mark.comp_services, pytest.mark.timeout(60)]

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
    def nt(lexical: str, name: str) -> bytes:
        return f'<{EX}a> <{EX}p> "{lexical}"^^<{XSD}{name}> .\n'.encode()


@pytest.mark.unit
class TestProblem:
    """What ``XsdLexical.problem`` says of one literal."""

    @pytest.mark.parametrize(
        ("lexical", "name", "expected"),
        [
            ("abc", "integer", 'Not an integer: "abc"'),
            ("1.0", "integer", 'Not an integer: "1.0"'),
            ("", "integer", 'Not an integer: ""'),
            ("one", "double", 'Not a floating-point number: "one"'),
            ("one", "float", 'Not a floating-point number: "one"'),
            ("yes", "boolean", 'Not a boolean: "yes"'),
            ("2026-02-30", "date", 'Not a valid xsd:date: "2026-02-30"'),
            ("abc", "decimal", 'Not a decimal: "abc"'),
            ("\u00e9", "integer", 'Not an integer: "\u00e9"'),
            (str(I64_MAX), "integer", ""),
            (str(I64_MIN), "integer", ""),
            (str(I64_MAX + 1), "integer", "The integer 9223372036854775808 is outside the 64-bit range of xsd:integer"),
            (
                str(I64_MIN - 1),
                "integer",
                "The integer -9223372036854775809 is outside the 64-bit range of xsd:integer",
            ),
            (str(2**100), "integer", f"The integer {2**100} is outside the 64-bit range of xsd:integer"),
            (
                "+000123456789012345678901234567890",
                "integer",
                "The integer +000123456789012345678901234567890 is outside the 64-bit range of xsd:integer",
            ),
            ("-0000000000000000000000000000000000000000000000000000", "integer", ""),
            ("0" * 5000 + "7", "integer", ""),
            ("1" + "0" * 5000, "integer", f"The integer 1{'0' * 63} is outside the 64-bit range of xsd:integer"),
            ("127", "byte", ""),
            ("128", "byte", "The integer 128 is outside the 64-bit range of xsd:byte"),
            ("-129", "byte", "The integer -129 is outside the 64-bit range of xsd:byte"),
            ("-1", "nonNegativeInteger", "The integer -1 is outside the 64-bit range of xsd:nonNegativeInteger"),
            ("0", "positiveInteger", "The integer 0 is outside the 64-bit range of xsd:positiveInteger"),
            ("1", "negativeInteger", "The integer 1 is outside the 64-bit range of xsd:negativeInteger"),
            (str(I64_MAX), "long", ""),
            (str(I64_MAX + 1), "long", "The integer 9223372036854775808 is outside the 64-bit range of xsd:long"),
            (str(I64_MAX), "unsignedLong", ""),
            (
                str(I64_MAX + 1),
                "unsignedLong",
                "The integer 9223372036854775808 is outside the 64-bit range of xsd:unsignedLong",
            ),
            ("4294967295", "unsignedInt", ""),
            ("4294967296", "unsignedInt", "The integer 4294967296 is outside the 64-bit range of xsd:unsignedInt"),
            ("0.123456789012345678", "decimal", ""),
            (
                "0.1234567890123456789",
                "decimal",
                "The decimal 0.1234567890123456789 has more than 18 decimals or reaches 10^20",
            ),
            (
                "-0.1234567890123456789",
                "decimal",
                "The decimal -0.1234567890123456789 has more than 18 decimals or reaches 10^20",
            ),
            (".123456789012345678", "decimal", ""),
            (
                ".1234567890123456789",
                "decimal",
                "The decimal .1234567890123456789 has more than 18 decimals or reaches 10^20",
            ),
            (
                "1.0000000000000000000",
                "decimal",
                "The decimal 1.0000000000000000000 has more than 18 decimals or reaches 10^20",
            ),
            ("99999999999999999999", "decimal", ""),
            ("-99999999999999999999.5", "decimal", ""),
            (
                "100000000000000000000",
                "decimal",
                "The decimal 100000000000000000000 has more than 18 decimals or reaches 10^20",
            ),
            (
                "-100000000000000000000",
                "decimal",
                "The decimal -100000000000000000000 has more than 18 decimals or reaches 10^20",
            ),
            ("000000000000000000000000099999999999999999999", "decimal", ""),
            (
                "100000000000000000000.5",
                "decimal",
                "The decimal 100000000000000000000.5 has more than 18 decimals or reaches 10^20",
            ),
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

    BAD = (
        ("abc", "integer", 'Not an integer: "abc"'),
        (str(2**63), "integer", "The integer 9223372036854775808 is outside the 64-bit range of xsd:integer"),
    )

    @pytest.fixture
    async def kept(self, alice: DefaultGraph) -> list[list[str]]:
        await Build.create(alice)
        await alice.apply_patch(Build.patch("g", graph_enums_pb2.USERS, ("k", "p", "1"), expected_version=1))
        return await Build.content(alice)

    @staticmethod
    async def intact(alice: DefaultGraph, content: list[list[str]]) -> None:
        assert ((await Build.get(alice)).graph.version, await Build.content(alice)) == (2, content)

    @pytest.mark.parametrize(("lexical", "name", "message"), BAD)
    async def test_apply_patch_add(self, alice, kept, caplog, lexical, name, message) -> None:
        caplog.set_level(logging.INFO, logger="digitalkin")
        with pytest.raises(GateViolationError) as refused:
            await alice.apply_patch(
                graph_dto_pb2.ApplyPatchRequest(ref=Build.ref(), patch=Lit.add(lexical, name), expected_version=2)
            )
        assert (refused.value.reason_name, refused.value.message, refused.value.batch_item_index) == (
            "LITERAL_FORMAT",
            message,
            None,
        )
        assert Build.logged(caplog, "GRAPH-LITERAL-FORMAT") == [f"[VALIDATE GRAPH-LITERAL-FORMAT] {message}"]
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
            'Not a boolean: "yes"',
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
            'Not an integer: "1.0"',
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
            "The integer 9223372036854775808 is outside the 64-bit range of xsd:integer",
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
            "Batch item 1: The integer -9223372036854775809 is outside the 64-bit range of xsd:integer",
            1,
        )
        assert ((await Build.get(alice, "h")).graph.version, await Build.content(alice, "h")) == (1, [])
        await self.intact(alice, kept)

    @pytest.mark.parametrize(("lexical", "name", "message"), BAD)
    async def test_import(self, alice, kept, lexical, name, message) -> None:
        header = graph_dto_pb2.ImportHeader(
            ref=Build.ref(), mode=graph_enums_pb2.MERGE, format=graph_enums_pb2.N_TRIPLES
        )
        with pytest.raises(GateViolationError) as refused:
            await alice.import_graph(header, [Lit.nt(lexical, name)])
        assert (refused.value.reason_name, refused.value.message) == (
            "LITERAL_FORMAT",
            message,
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
            'Not a floating-point number: "one"',
        )
        await self.intact(alice, kept)

    @pytest.mark.parametrize(("lexical", "name", "message"), BAD)
    async def test_pin_ontology(self, alice, db, lexical, name, message) -> None:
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
            message,
        )
        assert (dict(db.ontologies), len(db.store)) == before

    async def test_a_long_value_is_cut_in_the_message(self, alice, kept) -> None:
        lexical = "9" * 300
        with pytest.raises(GateViolationError) as refused:
            await alice.apply_patch(Build.ops("g", *Lit.add(lexical, "integer").operations))
        assert refused.value.message == f"The integer {'9' * 64} is outside the 64-bit range of xsd:integer"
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


@pytest.mark.edge_case
class TestLiteralLength:
    """A literal is at most 65536 characters (code points, not UTF-8 bytes): the proto bounds it on patches and batches, the engine on RDF text."""

    TOO_LONG = "A literal is limited to 65536 characters"

    @pytest.fixture(params=["\u00e9", "\U0001f600"], ids=["two-bytes", "four-bytes"])
    def char(self, request: pytest.FixtureRequest) -> str:
        return request.param

    @pytest.fixture
    async def kept(self, alice: DefaultGraph) -> list[list[str]]:
        await Build.create(alice)
        await alice.apply_patch(Build.patch("g", graph_enums_pb2.USERS, ("k", "p", "1"), expected_version=1))
        return await Build.content(alice)

    @staticmethod
    async def intact(alice: DefaultGraph, content: list[list[str]]) -> None:
        assert ((await Build.get(alice)).graph.version, await Build.content(alice)) == (2, content)

    @staticmethod
    def doc(text: str) -> bytes:
        return f'<{EX}a> <{EX}p> "{text}" .\n'.encode()

    async def test_apply_patch_at_the_bound(self, alice, kept, char) -> None:
        text = char * 65536
        written = await alice.apply_patch(
            Build.patch("g", graph_enums_pb2.USERS, ("a", "p", Build.literal(text)), expected_version=2)
        )
        assert (written.graph.version, written.triples_added, await Build.content(alice)) == (
            3,
            1,
            [[EX + "a", EX + "p", text], *kept],
        )

    async def test_apply_patch_past_the_bound(self, alice, kept, char) -> None:
        with pytest.raises(GraphInvalidRequestError) as refused:
            await alice.apply_patch(
                Build.patch("g", graph_enums_pb2.USERS, ("a", "p", Build.literal(char * 65537)), expected_version=2)
            )
        assert str(refused.value) == (
            "invalid ApplyPatchRequest: patch.operations.add.object.literal.lexical: must be at most 65536 characters"
        )
        await self.intact(alice, kept)

    async def test_apply_batch_at_the_bound(self, alice, kept, char) -> None:
        await Build.create(alice, "h")
        text = char * 65536
        items = [
            graph_dto_pb2.BatchItem(ref=Build.ref("h"), patch=Build.add(("a", "p", Build.literal(text)))),
            graph_dto_pb2.BatchItem(ref=Build.ref(), patch=Build.add(("b", "p", Build.literal(text)))),
        ]
        await alice.apply_batch(graph_dto_pb2.ApplyBatchRequest(items=items))
        assert (await Build.content(alice, "h")) == [[EX + "a", EX + "p", text]]

    async def test_apply_batch_past_the_bound(self, alice, kept, char) -> None:
        await Build.create(alice, "h")
        items = [
            graph_dto_pb2.BatchItem(ref=Build.ref("h"), patch=Build.add(("a", "p", Build.literal("ok")))),
            graph_dto_pb2.BatchItem(ref=Build.ref(), patch=Build.add(("a", "p", Build.literal(char * 65537)))),
        ]
        with pytest.raises(GraphInvalidRequestError) as refused:
            await alice.apply_batch(graph_dto_pb2.ApplyBatchRequest(items=items))
        assert str(refused.value) == (
            "invalid ApplyBatchRequest: items.patch.operations.add.object.literal.lexical: "
            "must be at most 65536 characters"
        )
        assert ((await Build.get(alice, "h")).graph.version, await Build.content(alice, "h")) == (1, [])
        await self.intact(alice, kept)

    @pytest.mark.parametrize(
        ("fmt", "wrap"),
        [
            (graph_enums_pb2.N_TRIPLES, lambda t: f'<{EX}a> <{EX}p> "{t}" .\n'),
            (graph_enums_pb2.TURTLE, lambda t: f'<{EX}a> <{EX}p> """{t}""" .\n'),
        ],
        ids=["ntriples", "turtle"],
    )
    async def test_import_at_the_bound(self, alice, kept, char, fmt, wrap) -> None:
        text = char * 65536
        header = graph_dto_pb2.ImportHeader(ref=Build.ref(), mode=graph_enums_pb2.MERGE, format=fmt)
        done = await alice.import_graph(header, [wrap(text).encode()])
        assert (done.graph.version, await Build.content(alice)) == (
            3,
            [[EX + "a", EX + "p", text], *kept],
        )

    @pytest.mark.parametrize(
        ("fmt", "wrap"),
        [
            (graph_enums_pb2.N_TRIPLES, lambda t: f'<{EX}a> <{EX}p> "{t}" .\n'),
            (graph_enums_pb2.TURTLE, lambda t: f'<{EX}a> <{EX}p> """{t}""" .\n'),
        ],
        ids=["ntriples", "turtle"],
    )
    async def test_import_past_the_bound(self, alice, kept, caplog, char, fmt, wrap) -> None:
        caplog.set_level(logging.INFO, logger="digitalkin")
        header = graph_dto_pb2.ImportHeader(ref=Build.ref(), mode=graph_enums_pb2.MERGE, format=fmt)
        with pytest.raises(GateViolationError) as refused:
            await alice.import_graph(header, [wrap(char * 65537).encode()])
        assert (refused.value.reason_name, refused.value.message, refused.value.batch_item_index) == (
            "LITERAL_FORMAT",
            self.TOO_LONG,
            None,
        )
        assert Build.logged(caplog, "GRAPH-LITERAL-TOO-LONG") == [f"[VALIDATE GRAPH-LITERAL-TOO-LONG] {self.TOO_LONG}"]
        await self.intact(alice, kept)

    async def test_sparql_update_at_the_bound(self, alice, kept, char) -> None:
        text = char * 65536
        written = await alice.apply_patch(
            graph_dto_pb2.ApplyPatchRequest(
                ref=Build.ref(),
                patch=graph_messages_pb2.PatchBody(sparql_update=f'INSERT DATA {{ <{EX}a> <{EX}p> "{text}" }}'),
                expected_version=2,
            )
        )
        assert (written.graph.version, await Build.content(alice)) == (
            3,
            [[EX + "a", EX + "p", text], *kept],
        )

    async def test_sparql_update_past_the_bound(self, alice, kept, char) -> None:
        update = f'INSERT DATA {{ <{EX}a> <{EX}p> "{char * 65537}" }}'
        with pytest.raises(GateViolationError) as refused:
            await alice.apply_patch(
                graph_dto_pb2.ApplyPatchRequest(
                    ref=Build.ref(), patch=graph_messages_pb2.PatchBody(sparql_update=update)
                )
            )
        assert (refused.value.reason_name, refused.value.message, refused.value.batch_item_index) == (
            "LITERAL_FORMAT",
            self.TOO_LONG,
            None,
        )
        await self.intact(alice, kept)

    @staticmethod
    def ontology(text: str) -> tuple[bytes, str]:
        doc = (
            f"<{EX}Thing> <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <http://www.w3.org/2002/07/owl#Class> .\n"
            f"<{EX}knows> <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> "
            "<http://www.w3.org/2002/07/owl#ObjectProperty> .\n"
            f'<{EX}Thing> <http://www.w3.org/2000/01/rdf-schema#comment> "{text}" .\n'
        ).encode()
        return doc, GraphCanonicalizer.digest({q.triple for q in ox.parse(doc, format=ox.RdfFormat.N_TRIPLES)})

    async def test_pin_ontology_at_the_bound(self, alice, char) -> None:
        doc, sha = self.ontology(char * 65536)
        pinned = await alice.pin_ontology(
            graph_dto_pb2.PinOntologyRequest(expected_sha256=sha, format=graph_enums_pb2.N_TRIPLES, content=doc)
        )
        assert (pinned.ontology.sha256, pinned.already_pinned) == (sha, False)

    async def test_pin_ontology_past_the_bound(self, alice, db, char) -> None:
        doc, sha = self.ontology(char * 65537)
        before = (dict(db.ontologies), len(db.store))
        with pytest.raises(GateViolationError) as refused:
            await alice.pin_ontology(
                graph_dto_pb2.PinOntologyRequest(expected_sha256=sha, format=graph_enums_pb2.N_TRIPLES, content=doc)
            )
        assert (refused.value.reason_name, refused.value.message, refused.value.batch_item_index) == (
            "LITERAL_FORMAT",
            self.TOO_LONG,
            None,
        )
        assert (dict(db.ontologies), len(db.store)) == before
