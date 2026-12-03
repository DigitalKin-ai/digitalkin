"""Property tests of the toolkit's term handling: names to terms and back, prefixes, literals."""

import re

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from digitalkin.community.agno.toolkits.graph.terms import TermMaker, TermReader, TripleIn
from digitalkin.community.agno.toolkits.graph.text import Clip, InvalidInputError, InvalidReason
from digitalkin.services.graph.client import IRI
from digitalkin.services.graph.xsd import XsdLexical

pytestmark = pytest.mark.property

BASE = "kin://kg/"
NAMES = st.from_regex(r"[A-Za-z_][A-Za-z0-9_-]{0,30}", fullmatch=True)


class TestNames:
    @settings(max_examples=200, deadline=None)
    @given(name=NAMES)
    def test_bare_and_prefixed_names_round_trip(self, name: str) -> None:
        maker = TermMaker(BASE)
        for text in (name, f"kg:{name}", f"<kg:{name}>", f"  {name} "):
            term = maker.term(text)
            assert term.value == BASE + name
            assert TermReader.text(term, BASE) == name

    @settings(max_examples=100, deadline=None)
    @given(name=NAMES, path=NAMES)
    def test_slash_is_refused_under_reject_slash_and_kept_otherwise(self, name: str, path: str) -> None:
        text = f"{name}/{path}"
        with pytest.raises(InvalidInputError) as refused:
            TermMaker(BASE, reject_slash=True).iri(text)
        assert refused.value.reason == InvalidReason.IRI_CONVENTION
        assert path in refused.value.hints[0]
        assert TermReader.text(TermMaker(BASE).term(text), BASE) == text

    @settings(max_examples=100, deadline=None)
    @given(host=NAMES, path=NAMES)
    def test_absolute_iris_pass_through_and_slash_policy_does_not_touch_them(self, host: str, path: str) -> None:
        iri = f"http://{host}.example/{path}/x"
        assert TermMaker(BASE, reject_slash=True).iri(iri) == iri
        assert TermReader.text(IRI(iri), BASE) == iri

    @settings(max_examples=100, deadline=None)
    @given(prefix=NAMES.filter(lambda p: p not in {"kg", "rdf", "rdfs", "owl", "xsd", "urn", "mailto"}), name=NAMES)
    def test_unknown_prefixes_are_refused(self, prefix: str, name: str) -> None:
        with pytest.raises(InvalidInputError) as refused:
            TermMaker(BASE).iri(f"{prefix}:{name}")
        assert refused.value.reason == InvalidReason.UNKNOWN_PREFIX

    @settings(max_examples=100, deadline=None)
    @given(prefix=st.sampled_from(["rdf", "rdfs", "owl", "xsd"]), name=NAMES)
    def test_known_prefixes_expand(self, prefix: str, name: str) -> None:
        maker = TermMaker(BASE)
        assert maker.iri(f"{prefix}:{name}") == maker.table[prefix] + name

    @settings(max_examples=150, deadline=None)
    @given(text=st.text(max_size=20))
    def test_an_iri_the_maker_returns_is_always_a_valid_iri(self, text: str) -> None:
        try:
            iri = TermMaker(BASE).iri(text)
        except InvalidInputError as error:
            assert error.reason in {
                InvalidReason.EMPTY_TERM,
                InvalidReason.UNKNOWN_PREFIX,
                InvalidReason.INVALID_IRI,
                InvalidReason.IRI_CONVENTION,
            }
        else:
            assert re.fullmatch(r"[^\x00-\x20<>\"{}|\\^`]+", iri)


class TestLiterals:
    @settings(max_examples=200, deadline=None)
    @given(text=st.text(max_size=40))
    def test_a_plain_text_literal_keeps_its_lexical_form(self, text: str) -> None:
        triple = TripleIn(subject="a", predicate="p", object=text, object_is_literal=True)
        term = TermMaker(BASE).object(triple)
        assert term.lexical == text
        assert TermReader.text(term, BASE) == Clip.text(text)

    @settings(max_examples=200, deadline=None)
    @given(number=st.integers(-(10**30), 10**30))
    def test_a_typed_integer_is_stored_as_written(self, number: int) -> None:
        triple = TripleIn(subject="a", predicate="p", object=str(number), datatype="xsd:integer")
        assert TermMaker(BASE).object(triple).lexical == str(number)

    @settings(max_examples=200, deadline=None)
    @given(text=st.text(alphabet="0123456789-:TZ.+ ", max_size=26))
    def test_the_precheck_and_the_lexical_check_agree(self, text: str) -> None:
        triple = TripleIn(subject="a", predicate="p", object=text, datatype="xsd:dateTime")
        accepted = XsdLexical.valid(text, "http://www.w3.org/2001/XMLSchema#dateTime")
        if accepted:
            assert TermMaker(BASE).object(triple).datatype.endswith("#dateTime")
        else:
            with pytest.raises(InvalidInputError) as refused:
                TermMaker(BASE).object(triple)
            assert refused.value.reason == InvalidReason.LITERAL_FORMAT

    @pytest.mark.parametrize("text", ["2026-11-18", "2026-11-18 10:00", "2026-11-18T10:00", "20261118T100000"])
    def test_forms_the_gate_refuses_are_refused_before_the_call(self, text: str) -> None:
        triple = TripleIn(subject="a", predicate="p", object=text, datatype="xsd:dateTime")
        with pytest.raises(InvalidInputError) as refused:
            TermMaker(BASE).object(triple)
        assert refused.value.reason == InvalidReason.LITERAL_FORMAT
        assert "2026-11-18T10:00:00Z" in refused.value.hints[0]

    @settings(max_examples=100, deadline=None)
    @given(language=st.from_regex(r"[a-z]{2}(-[A-Z]{2})?", fullmatch=True), text=st.text(min_size=1, max_size=20))
    def test_a_language_literal_carries_its_tag_and_no_datatype_check(self, language: str, text: str) -> None:
        term = TermMaker(BASE).object(TripleIn(subject="a", predicate="p", object=text, language=language))
        assert term.language == language
        assert TermReader.text(term, BASE) == Clip.text(text) + f"@{language}"
