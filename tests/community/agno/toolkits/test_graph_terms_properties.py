"""Property tests of the toolkit's term handling: names to terms and back, prefixes, literals."""

import re
from typing import ClassVar

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from digitalkin.community.agno.toolkits.graph.terms import TermMaker, TermReader, TripleIn
from digitalkin.community.agno.toolkits.graph.text import Clip, InvalidInputError, InvalidReason
from digitalkin.services.graph.client import IRI
from digitalkin.services.graph.xsd import XsdLexical

pytestmark = [
    pytest.mark.service_knowledge_graph,
    pytest.mark.comp_community,
    pytest.mark.property,
    pytest.mark.timeout(120),
]


class Terms:
    """The base IRI and the bare names the properties draw from."""

    BASE: ClassVar[str] = "kin://kg/"
    NAMES: ClassVar[st.SearchStrategy[str]] = st.from_regex(r"[A-Za-z_][A-Za-z0-9_-]{0,30}", fullmatch=True)
    DATETIME_HINT: ClassVar[list[str]] = [
        "write a dateTime value such as 2026-11-18T10:00:00Z, or drop the datatype to store text"
    ]


@pytest.mark.validation
class TestNames:
    @settings(max_examples=200, deadline=None)
    @given(name=Terms.NAMES)
    def test_bare_and_prefixed_names_round_trip(self, name: str) -> None:
        maker = TermMaker(Terms.BASE)
        for text in (name, f"kg:{name}", f"<kg:{name}>", f"  {name} "):
            term = maker.term(text)
            assert (term.value, TermReader.text(term, Terms.BASE)) == (Terms.BASE + name, name)

    @settings(max_examples=100, deadline=None)
    @given(name=Terms.NAMES, path=Terms.NAMES)
    def test_slash_is_refused_under_reject_slash_and_kept_otherwise(self, name: str, path: str) -> None:
        text = f"{name}/{path}"
        with pytest.raises(InvalidInputError) as refused:
            TermMaker(Terms.BASE, reject_slash=True).iri(text)
        assert (refused.value.field, refused.value.reason, refused.value.hints) == (
            "term",
            InvalidReason.IRI_CONVENTION,
            [f"write the name with '_' instead of '/': {name}_{path}"],
        )
        assert TermReader.text(TermMaker(Terms.BASE).term(text), Terms.BASE) == text

    @settings(max_examples=100, deadline=None)
    @given(host=Terms.NAMES, path=Terms.NAMES)
    def test_absolute_iris_pass_through_and_slash_policy_does_not_touch_them(self, host: str, path: str) -> None:
        iri = f"http://{host}.example/{path}/x"
        assert TermMaker(Terms.BASE, reject_slash=True).iri(iri) == iri
        assert TermReader.text(IRI(iri), Terms.BASE) == iri

    @settings(max_examples=100, deadline=None)
    @given(
        prefix=Terms.NAMES.filter(lambda p: p not in {"kg", "rdf", "rdfs", "owl", "xsd", "urn", "mailto"}),
        name=Terms.NAMES,
    )
    def test_unknown_prefixes_are_refused(self, prefix: str, name: str) -> None:
        with pytest.raises(InvalidInputError) as refused:
            TermMaker(Terms.BASE).iri(f"{prefix}:{name}")
        assert (refused.value.reason, refused.value.hints) == (
            InvalidReason.UNKNOWN_PREFIX,
            ["write a bare name or an absolute IRI"],
        )

    @settings(max_examples=100, deadline=None)
    @given(prefix=st.sampled_from(["rdf", "rdfs", "owl", "xsd"]), name=Terms.NAMES)
    def test_known_prefixes_expand(self, prefix: str, name: str) -> None:
        namespaces = {
            "rdf": "http://www.w3.org/1999/02/22-rdf-syntax-ns#",
            "rdfs": "http://www.w3.org/2000/01/rdf-schema#",
            "owl": "http://www.w3.org/2002/07/owl#",
            "xsd": "http://www.w3.org/2001/XMLSchema#",
        }
        assert TermMaker(Terms.BASE).iri(f"{prefix}:{name}") == namespaces[prefix] + name

    @settings(max_examples=150, deadline=None)
    @given(text=st.text(max_size=20))
    def test_an_iri_the_maker_returns_is_always_a_valid_iri(self, text: str) -> None:
        refused: InvalidReason | None = None
        try:
            iri = TermMaker(Terms.BASE).iri(text)
        except InvalidInputError as error:
            refused = error.reason
        else:
            assert re.fullmatch(r"[^\x00-\x20<>\"{}|\\^`]+", iri) is not None
        assert refused in {
            None,
            InvalidReason.EMPTY_TERM,
            InvalidReason.UNKNOWN_PREFIX,
            InvalidReason.INVALID_IRI,
            InvalidReason.IRI_CONVENTION,
        }


@pytest.mark.contract
class TestLiterals:
    @settings(max_examples=200, deadline=None)
    @given(text=st.text(max_size=40))
    def test_a_plain_text_literal_keeps_its_lexical_form(self, text: str) -> None:
        term = TermMaker(Terms.BASE).object(TripleIn(subject="a", predicate="p", object=text, object_is_literal=True))
        assert (term.lexical, TermReader.text(term, Terms.BASE)) == (text, Clip.text(text))

    @settings(max_examples=200, deadline=None)
    @given(number=st.integers(-(10**30), 10**30))
    def test_a_typed_integer_is_stored_as_written(self, number: int) -> None:
        term = TermMaker(Terms.BASE).object(
            TripleIn(subject="a", predicate="p", object=str(number), datatype="xsd:integer")
        )
        assert (term.lexical, term.datatype) == (str(number), "http://www.w3.org/2001/XMLSchema#integer")

    @settings(max_examples=200, deadline=None)
    @given(text=st.text(alphabet="0123456789-:TZ.+ ", max_size=26))
    def test_the_precheck_and_the_lexical_check_agree(self, text: str) -> None:
        triple = TripleIn(subject="a", predicate="p", object=text, datatype="xsd:dateTime")
        if XsdLexical.valid(text, "http://www.w3.org/2001/XMLSchema#dateTime"):
            term = TermMaker(Terms.BASE).object(triple)
            assert (term.lexical, term.datatype) == (text, "http://www.w3.org/2001/XMLSchema#dateTime")
        else:
            with pytest.raises(InvalidInputError) as refused:
                TermMaker(Terms.BASE).object(triple)
            assert (refused.value.reason, refused.value.hints) == (InvalidReason.LITERAL_FORMAT, Terms.DATETIME_HINT)

    @pytest.mark.parametrize("text", ["2026-11-18", "2026-11-18 10:00", "2026-11-18T10:00", "20261118T100000"])
    def test_forms_the_gate_refuses_are_refused_before_the_call(self, text: str) -> None:
        with pytest.raises(InvalidInputError) as refused:
            TermMaker(Terms.BASE).object(TripleIn(subject="a", predicate="p", object=text, datatype="xsd:dateTime"))
        assert (refused.value.field, refused.value.reason, str(refused.value), refused.value.hints) == (
            "object",
            InvalidReason.LITERAL_FORMAT,
            "'object' is not a valid dateTime lexical form",
            Terms.DATETIME_HINT,
        )

    @settings(max_examples=100, deadline=None)
    @given(language=st.from_regex(r"[a-z]{2}(-[A-Z]{2})?", fullmatch=True), text=st.text(min_size=1, max_size=20))
    def test_a_language_literal_carries_its_tag_and_no_datatype_check(self, language: str, text: str) -> None:
        term = TermMaker(Terms.BASE).object(TripleIn(subject="a", predicate="p", object=text, language=language))
        assert (term.lexical, term.language, TermReader.text(term, Terms.BASE)) == (
            text,
            language,
            Clip.text(text) + f"@{language}",
        )
