"""``rdfc10-xsd``: canonical literals and the digest of a graph."""

import hashlib

import pyoxigraph as ox
import pytest

from digitalkin.services.graph.canonical import GraphCanonicalizer

XSD = "http://www.w3.org/2001/XMLSchema#"
EX = "http://example.org/"


class TestAlgorithmName:
    def test_hash_algo(self) -> None:
        assert GraphCanonicalizer.hash_algo == "rdfc10-xsd"


class TestDigest:
    def test_double_spellings_hash_the_same(self) -> None:
        one = f'<{EX}a> <{EX}p> "1.0"^^<{XSD}double> .\n'
        other = f'<{EX}a> <{EX}p> "1.0E0"^^<{XSD}double> .\n'
        assert GraphCanonicalizer.digest_document(one) == GraphCanonicalizer.digest_document(other)

    def test_renamed_blank_nodes_hash_the_same(self) -> None:
        one = f'<{EX}a> <{EX}p> _:x .\n_:x <{EX}p> "v" .\n'
        other = f'_:renamed <{EX}p> "v" .\n<{EX}a> <{EX}p> _:renamed .\n'
        assert GraphCanonicalizer.digest_document(one) == GraphCanonicalizer.digest_document(other)

    def test_different_graphs_differ(self) -> None:
        assert GraphCanonicalizer.digest_document(f'<{EX}a> <{EX}p> "1" .\n') != GraphCanonicalizer.digest_document(
            f'<{EX}a> <{EX}p> "2" .\n'
        )

    def test_datatype_is_part_of_the_value(self) -> None:
        integer = f'<{EX}a> <{EX}p> "1"^^<{XSD}integer> .\n'
        decimal = f'<{EX}a> <{EX}p> "1"^^<{XSD}decimal> .\n'
        assert GraphCanonicalizer.digest_document(integer) != GraphCanonicalizer.digest_document(decimal)

    def test_empty_graph_is_the_hash_of_nothing(self) -> None:
        assert GraphCanonicalizer.digest([]) == hashlib.sha256(b"").hexdigest()

    def test_digest_is_the_sha256_of_the_sorted_canonical_nquads(self) -> None:
        document = f'<{EX}b> <{EX}p> "x" .\n<{EX}a> <{EX}p> _:n .\n'
        lines = GraphCanonicalizer.canonical_nquads(q.triple for q in ox.parse(document, format=ox.RdfFormat.N_TRIPLES))
        assert lines == f'<{EX}a> <{EX}p> _:c14n0 .\n<{EX}b> <{EX}p> "x" .\n'
        assert GraphCanonicalizer.digest_document(document) == hashlib.sha256(lines.encode()).hexdigest()

    def test_escaping_is_minimal(self) -> None:
        document = f'<{EX}a> <{EX}p> "q\\"\\\\\\n\\r\\t\\u00e9" .\n'
        lines = GraphCanonicalizer.canonical_nquads(q.triple for q in ox.parse(document, format=ox.RdfFormat.N_TRIPLES))
        assert lines == f'<{EX}a> <{EX}p> "q\\"\\\\\\n\\r\té" .\n'

    def test_rdf_star_triple_term_is_refused(self) -> None:
        triple = ox.Triple(ox.NamedNode(f"{EX}a"), ox.NamedNode(f"{EX}p"), ox.Triple(*[ox.NamedNode(f"{EX}x")] * 3))
        with pytest.raises(TypeError):
            GraphCanonicalizer.canonical_nquads([triple])


class TestLiteral:
    @pytest.mark.parametrize(
        ("lexical", "datatype", "canonical"),
        [
            ("1.0", "double", "1.0E0"),
            ("1.0E0", "double", "1.0E0"),
            (" 1e0 ", "double", "1.0E0"),
            ("-0", "double", "-0.0E0"),
            ("1e400", "double", "INF"),
            ("+007", "integer", "7"),
            ("9007199254740993", "integer", "9007199254740993"),
            ("0.10", "decimal", "0.1"),
            ("5.", "decimal", "5.0"),
            ("1", "boolean", "true"),
            ("abc", "integer", "abc"),
            ("", "decimal", ""),
            (".", "decimal", "."),
            ("x", "dateTime", "x"),
        ],
    )
    def test_canonical_form(self, lexical: str, datatype: str, canonical: str) -> None:
        assert GraphCanonicalizer.literal(lexical, XSD + datatype) == canonical

    def test_foreign_datatype_untouched(self) -> None:
        assert GraphCanonicalizer.literal("1.0", f"{EX}dt") == "1.0"
