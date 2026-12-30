"""``rdfc10-xsd``: canonical literals and the digest of a graph."""

import hashlib
import logging
from typing import ClassVar

import pyoxigraph as ox
import pytest

from digitalkin.services.graph.canonical import GraphCanonicalizer

pytestmark = [pytest.mark.service_knowledge_graph, pytest.mark.comp_services, pytest.mark.timeout(30)]


class Doc:
    """Namespaces and one-triple N-Triples documents."""

    XSD: ClassVar[str] = "http://www.w3.org/2001/XMLSchema#"
    EX: ClassVar[str] = "http://example.org/"

    @classmethod
    def one(cls, literal: str) -> str:
        """``ex:a ex:p <literal>`` as N-Triples."""
        return f"<{cls.EX}a> <{cls.EX}p> {literal} .\n"

    @classmethod
    def nquads(cls, document: str) -> str:
        """The canonical N-Quads of a document."""
        return GraphCanonicalizer.canonical_nquads(q.triple for q in ox.parse(document, format=ox.RdfFormat.N_TRIPLES))


@pytest.mark.contract
class TestDigest:
    def test_hash_algo(self) -> None:
        assert GraphCanonicalizer.hash_algo == "rdfc10-xsd"

    @pytest.mark.parametrize(
        ("literal", "line", "digest"),
        [
            ('"1"', '"1"', "20cc4416bf1e90b241847d69573561585f2b672c45b08765e3d64c2b1f534727"),
            ('"2"', '"2"', "ce34c50baf69bd03dfa46d1e6d48031cab275fd95141e169b7dfb93682acd386"),
            (
                f'"1"^^<{Doc.XSD}integer>',
                f'"1"^^<{Doc.XSD}integer>',
                "39b659dd9b1ab90e6e83f626d0c0e26f6ee9643e7a529c7611588f8f0f8b4423",
            ),
            (
                f'"1"^^<{Doc.XSD}decimal>',
                f'"1"^^<{Doc.XSD}decimal>',
                "f50b42ce98def2a34472f33f3c72c61e0f21f138942021c94d62b18b4a76c217",
            ),
            (
                f'"1.0"^^<{Doc.XSD}double>',
                f'"1.0E0"^^<{Doc.XSD}double>',
                "b040185a359d860a7ae1c1be24aa2b83f6da505b39f7b9fe63b231e9dd8f0ed1",
            ),
            (
                f'"1.0E0"^^<{Doc.XSD}double>',
                f'"1.0E0"^^<{Doc.XSD}double>',
                "b040185a359d860a7ae1c1be24aa2b83f6da505b39f7b9fe63b231e9dd8f0ed1",
            ),
        ],
    )
    def test_digest_is_the_sha256_of_the_canonical_line(self, literal: str, line: str, digest: str) -> None:
        assert Doc.nquads(Doc.one(literal)) == Doc.one(line)
        assert (
            GraphCanonicalizer.digest_document(Doc.one(literal))
            == digest
            == hashlib.sha256(Doc.one(line).encode()).hexdigest()
        )

    def test_renamed_blank_nodes_hash_the_same(self) -> None:
        ex = Doc.EX
        one = f'<{ex}a> <{ex}p> _:x .\n_:x <{ex}p> "v" .\n'
        other = f'_:renamed <{ex}p> "v" .\n<{ex}a> <{ex}p> _:renamed .\n'
        assert Doc.nquads(one) == Doc.nquads(other) == f'<{ex}a> <{ex}p> _:c14n0 .\n_:c14n0 <{ex}p> "v" .\n'
        assert GraphCanonicalizer.digest_document(one) == GraphCanonicalizer.digest_document(other)

    def test_empty_graph_is_the_hash_of_nothing(self) -> None:
        assert GraphCanonicalizer.digest([]) == hashlib.sha256(b"").hexdigest()

    def test_digest_is_the_sha256_of_the_sorted_canonical_nquads(self) -> None:
        ex = Doc.EX
        document = f'<{ex}b> <{ex}p> "x" .\n<{ex}a> <{ex}p> _:n .\n'
        lines = f'<{ex}a> <{ex}p> _:c14n0 .\n<{ex}b> <{ex}p> "x" .\n'
        assert Doc.nquads(document) == lines
        assert GraphCanonicalizer.digest_document(document) == hashlib.sha256(lines.encode()).hexdigest()

    def test_literal_escapes_echars(self) -> None:
        assert Doc.nquads(Doc.one('"q\\"\\\\\\n\\r\\t\\b\\f\\u00e9"')) == Doc.one('"q\\"\\\\\\n\\r\\t\\b\\fé"')

    @pytest.mark.parametrize("code", [c for c in (*range(32), 127) if c not in {8, 9, 10, 12, 13}])
    def test_literal_escapes_other_control_characters_as_uppercase_uchar(self, code: int) -> None:
        assert Doc.nquads(Doc.one(f'"a\\u{code:04x}b"')) == Doc.one(f'"a\\u{code:04X}b"')

    def test_literal_keeps_c1_and_non_ascii_raw(self) -> None:
        assert Doc.nquads(Doc.one('"\\u0080\\u00e9\\U0001F600"')) == Doc.one('"\x80é\U0001f600"')

    def test_language_and_string_suffixes(self) -> None:
        assert Doc.nquads(Doc.one('"x"@FR')) == Doc.one('"x"@fr')
        assert Doc.nquads(Doc.one(f'"x"^^<{Doc.XSD}string>')) == Doc.one('"x"')

    def test_iri_escapes(self) -> None:
        raw = "".join(chr(c) for c in (*range(33), *map(ord, '<>"{}|^`\\')))
        want = "".join(f"\\u{ord(c):04X}" for c in raw)
        assert raw.translate(GraphCanonicalizer._IRI_ESCAPES) == want
        assert (
            "http://example.org/a-é~_.%41".translate(GraphCanonicalizer._IRI_ESCAPES) == "http://example.org/a-é~_.%41"
        )
        assert "\x7f".translate(GraphCanonicalizer._IRI_ESCAPES) == "\x7f"

    def test_every_digest_is_logged_for_validation(self, caplog: pytest.LogCaptureFixture) -> None:
        caplog.set_level(logging.INFO, logger="digitalkin")
        sha = GraphCanonicalizer.digest([])
        assert [r.getMessage() for r in caplog.records if "[VALIDATE" in r.getMessage()] == [
            f"[VALIDATE GRAPH-HASH-ALIGN-BACK] rdfc10-xsd digest {sha} (decimal 1, rdf-canonize escapes)"
        ]


@pytest.mark.validation
class TestRefusal:
    def test_rdf_star_triple_term_is_refused(self) -> None:
        ex = Doc.EX
        triple = ox.Triple(ox.NamedNode(f"{ex}a"), ox.NamedNode(f"{ex}p"), ox.Triple(*[ox.NamedNode(f"{ex}x")] * 3))
        with pytest.raises(TypeError) as e:
            GraphCanonicalizer.canonical_nquads([triple])
        assert str(e.value) == (
            f"unsupported term <Triple subject=<NamedNode value={ex}x> predicate=<NamedNode value={ex}x> "
            f"object=<NamedNode value={ex}x>>: only IRIs, blank nodes and literals are hashed"
        )


@pytest.mark.contract
class TestLiteral:
    @pytest.mark.parametrize(
        ("lexical", "datatype", "canonical"),
        [
            ("1.0", "double", "1.0E0"),
            ("1.0E0", "double", "1.0E0"),
            (" 1e0 ", "double", "1.0E0"),
            ("1e0", "float", "1.0E0"),
            ("1E-7", "double", "1.0E-7"),
            (" 12.50 ", "double", "1.25E1"),
            ("-0", "double", "-0.0E0"),
            ("00", "double", "0.0E0"),
            ("1e400", "double", "INF"),
            ("+INF", "double", "INF"),
            ("-INF", "double", "-INF"),
            ("NaN", "double", "NaN"),
            ("+007", "integer", "7"),
            ("-0", "integer", "0"),
            ("9007199254740993", "integer", "9007199254740993"),
            ("0.10", "decimal", "0.1"),
            ("5.", "decimal", "5"),
            ("-0.0", "decimal", "0"),
            ("0", "decimal", "0"),
            ("1", "decimal", "1"),
            ("1.0", "decimal", "1"),
            ("1.00", "decimal", "1"),
            ("100", "decimal", "100"),
            ("000123.4500", "decimal", "123.45"),
            ("-.5", "decimal", "-0.5"),
            ("+1.50", "decimal", "1.5"),
            (" 12.50 ", "decimal", "12.5"),
            ("1", "boolean", "true"),
            ("0", "boolean", "false"),
        ],
    )
    def test_canonical_form(self, lexical: str, datatype: str, canonical: str) -> None:
        assert GraphCanonicalizer.literal(lexical, Doc.XSD + datatype) == canonical


@pytest.mark.edge_case
class TestInvalidLexicalForms:
    @pytest.mark.parametrize(
        ("lexical", "datatype"),
        [
            ("abc", "integer"),
            ("1e0", "integer"),
            (" 12.50 ", "integer"),
            ("", "decimal"),
            (".", "decimal"),
            ("1E-7", "decimal"),
            ("+INF", "decimal"),
            ("TRUE", "boolean"),
            ("00", "boolean"),
            ("x", "dateTime"),
        ],
    )
    def test_an_invalid_lexical_form_is_kept_as_written(self, lexical: str, datatype: str) -> None:
        assert GraphCanonicalizer.literal(lexical, Doc.XSD + datatype) == lexical

    def test_foreign_datatype_untouched(self) -> None:
        assert GraphCanonicalizer.literal("1.0", f"{Doc.EX}dt") == "1.0"
