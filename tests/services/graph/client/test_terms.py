"""IRI, BlankNode, Literal typing, term coercion and the Python value -> Literal -> proto -> Literal round trip."""

import datetime as dt
import math
from decimal import Decimal

import pytest
from agentic_mesh_protocol.graph.v1 import graph_messages_pb2
from hypothesis import given
from hypothesis import strategies as st

from digitalkin.services.graph.client import IRI, BlankNode, Literal
from digitalkin.services.graph.client.codec import GraphCodec
from digitalkin.services.graph.client.terms import Terms, WireInt
from digitalkin.services.graph.errors import GraphInvalidRequestError, KnowledgeGraphError

XSD = "http://www.w3.org/2001/XMLSchema#"
UTC = dt.UTC


class TestLiteralTyping:
    @pytest.mark.parametrize(
        ("value", "lexical", "datatype"),
        [
            (3, "3", "integer"),
            (-7, "-7", "integer"),
            (True, "true", "boolean"),
            (False, "false", "boolean"),
            (1.5, "1.5", "double"),
            (float("inf"), "INF", "double"),
            (float("-inf"), "-INF", "double"),
            (Decimal("1.10"), "1.10", "decimal"),
            (Decimal("1E+3"), "1000", "decimal"),
            (dt.date(2026, 11, 26), "2026-11-26", "date"),
            (dt.datetime(2026, 11, 26, 8, 30, tzinfo=UTC), "2026-11-26T08:30:00+00:00", "dateTime"),
        ],
    )
    def test_python_value_is_typed_to_xsd(self, value, lexical, datatype) -> None:
        lit = Literal(value)
        assert (lit.lexical, lit.datatype) == (lexical, XSD + datatype)

    def test_bool_is_not_an_integer(self) -> None:
        assert Literal(True).datatype.endswith("boolean")

    def test_nan_has_its_xsd_form(self) -> None:
        lit = Literal(float("nan"))
        assert lit.lexical == "NaN"
        assert math.isnan(lit.value)

    def test_plain_string_has_no_datatype(self) -> None:
        assert Literal("Ada") == Literal("Ada", datatype=None)
        assert Literal("Ada").datatype == ""

    def test_language_tagged_string(self) -> None:
        lit = Literal("chat", lang="fr")
        assert (lit.lexical, lit.language, lit.datatype) == ("chat", "fr", "")

    def test_base_direction(self) -> None:
        assert Literal("שלום", lang="he", direction="rtl").direction == "rtl"

    def test_explicit_datatype_on_a_string(self) -> None:
        assert Literal("2026", datatype=XSD + "gYear").datatype == XSD + "gYear"

    def test_naive_datetime_is_refused(self) -> None:
        with pytest.raises(GraphInvalidRequestError, match="timezone"):
            Literal(dt.datetime(2026, 1, 1))  # noqa: DTZ001

    def test_offsets_xsd_cannot_write_become_utc(self) -> None:
        odd = dt.timezone(dt.timedelta(hours=-6, minutes=-41, seconds=-16))
        lit = Literal(dt.datetime(1921, 12, 31, 23, 0, tzinfo=odd))
        assert lit.lexical == "1922-01-01T05:41:16+00:00"
        assert lit.value == dt.datetime(1921, 12, 31, 23, 0, tzinfo=odd)

    def test_offset_in_whole_minutes_is_kept(self) -> None:
        lit = Literal(dt.datetime(2026, 1, 1, 12, tzinfo=dt.timezone(dt.timedelta(hours=5, minutes=30))))
        assert lit.lexical == "2026-01-01T12:00:00+05:30"

    @pytest.mark.parametrize("value", [Decimal("NaN"), Decimal("Infinity")])
    def test_non_finite_decimal_is_refused(self, value) -> None:
        with pytest.raises(GraphInvalidRequestError):
            Literal(value)

    def test_lang_on_a_non_string_is_refused(self) -> None:
        with pytest.raises(GraphInvalidRequestError):
            Literal(3, lang="en")

    def test_lang_and_datatype_together_are_refused(self) -> None:
        with pytest.raises(GraphInvalidRequestError):
            Literal("x", lang="en", datatype=XSD + "string")

    def test_unmapped_type_is_a_type_error(self) -> None:
        with pytest.raises(TypeError, match="bytes"):
            Literal(b"raw")  # type: ignore[arg-type]

    def test_refusals_are_sdk_errors(self) -> None:
        with pytest.raises(KnowledgeGraphError):
            IRI("")
        with pytest.raises(ValueError, match="empty"):
            BlankNode("")


class TestLiteralValue:
    @pytest.mark.parametrize(
        ("datatype", "lexical", "expected"),
        [
            ("integer", "+007", 7),
            ("long", "12", 12),
            ("double", "1.0E3", 1000.0),
            ("float", "-INF", float("-inf")),
            ("decimal", "0.10", Decimal("0.1")),
            ("boolean", "1", True),
            ("boolean", "false", False),
            ("date", "2026-11-26", dt.date(2026, 11, 26)),
            ("dateTime", "2026-11-26T08:30:00Z", dt.datetime(2026, 11, 26, 8, 30, tzinfo=UTC)),
            ("gYear", "2026", "2026"),
        ],
    )
    def test_server_forms_parse(self, datatype, lexical, expected) -> None:
        assert Literal(lexical, datatype=XSD + datatype).value == expected

    def test_ill_typed_lexical_raises(self) -> None:
        with pytest.raises(ValueError, match="boolean"):
            _ = Literal("maybe", datatype=XSD + "boolean").value
        with pytest.raises(ValueError):  # noqa: PT011
            _ = Literal("abc", datatype=XSD + "integer").value

    def test_unknown_datatype_gives_the_lexical_form(self) -> None:
        assert Literal("x", datatype="http://example.org/dt").value == "x"


class TestCoerce:
    def test_a_term_is_kept(self) -> None:
        iri = IRI("http://example.org/a")
        assert Terms.coerce(iri) is iri

    def test_a_str_is_a_literal_never_an_iri(self) -> None:
        assert Terms.coerce("http://example.org/a") == Literal("http://example.org/a")

    def test_other_values_are_typed(self) -> None:
        assert Terms.coerce(2).datatype == XSD + "integer"


class TestTermsAreValues:
    def test_equal_and_hashable(self) -> None:
        assert IRI("urn:a") == IRI("urn:a")
        assert len({IRI("urn:a"), IRI("urn:a"), BlankNode("urn:a")}) == 2
        assert {Literal(1): 1}[Literal(1)] == 1

    def test_frozen(self) -> None:
        with pytest.raises(ValueError, match="frozen"):
            IRI("urn:a").value = "urn:b"  # type: ignore[misc]

    def test_literals_differing_by_datatype_differ(self) -> None:
        assert Literal(1) != Literal("1")
        assert Literal(1) != Literal(1.0)

    def test_str(self) -> None:
        assert (str(IRI("urn:a")), str(BlankNode("b0")), str(Literal(4))) == ("urn:a", "_:b0", "4")


class TestProtoRoundTrip:
    def test_every_kind(self) -> None:
        for term in (IRI("urn:a"), BlankNode("b"), Literal(1), Literal("x", lang="en"), Literal("y")):
            proto = GraphCodec.term_to_proto(term)
            assert GraphCodec.term_from_proto(proto) == term

    def test_empty_proto_term_is_unbound(self) -> None:
        assert GraphCodec.term_from_proto(graph_messages_pb2.Term()) is None

    def test_explicit_xsd_string_is_normalized_to_plain(self) -> None:
        proto = graph_messages_pb2.Term(literal=graph_messages_pb2.Literal(lexical="x", datatype=XSD + "string"))
        assert GraphCodec.term_from_proto(proto) == Literal("x")

    def test_langstring_datatype_is_dropped(self) -> None:
        lit = graph_messages_pb2.Literal(lexical="x", datatype="rdf:langString", language="en")
        assert GraphCodec.term_from_proto(graph_messages_pb2.Term(literal=lit)) == Literal("x", lang="en")


@pytest.mark.property
class TestRoundTripProperties:
    """Python value -> Literal -> proto -> Literal -> Python value."""

    @staticmethod
    def via_proto(lit: Literal) -> Literal:
        back = GraphCodec.term_from_proto(GraphCodec.term_to_proto(lit))
        assert isinstance(back, Literal)
        return back

    @given(st.integers(-(2**63), 2**63 - 1))
    def test_int(self, value: int) -> None:
        back = self.via_proto(Literal(value))
        assert back == Literal(value)
        assert back.value == value
        assert type(back.value) is int

    @given(st.booleans())
    def test_bool(self, value: bool) -> None:
        back = self.via_proto(Literal(value))
        assert back.value is value

    @given(st.floats(allow_nan=False))
    def test_float(self, value: float) -> None:
        back = self.via_proto(Literal(value))
        assert back == Literal(value)
        assert back.value == value
        assert math.copysign(1, back.value) == math.copysign(1, value)  # type: ignore[arg-type]

    @given(st.decimals(allow_nan=False, allow_infinity=False))
    def test_decimal(self, value: Decimal) -> None:
        back = self.via_proto(Literal(value))
        assert back.datatype == XSD + "decimal"
        assert back.value == value

    @given(st.dates())
    def test_date(self, value: dt.date) -> None:
        assert self.via_proto(Literal(value)).value == value

    @given(st.datetimes(timezones=st.timezones()))
    def test_datetime(self, value: dt.datetime) -> None:
        back = self.via_proto(Literal(value))
        # same instant (Python's == is False across zones for a time in a fold or a gap)
        assert back.value.astimezone(UTC) == value.astimezone(UTC)  # type: ignore[union-attr]
        assert back.datatype == XSD + "dateTime"

    @given(st.text(max_size=200))
    def test_plain_string(self, value: str) -> None:
        back = self.via_proto(Literal(value))
        assert back == Literal(value)
        assert back.value == value

    @given(st.text(max_size=100), st.from_regex(r"[a-z]{2,3}(-[a-z0-9]{2,4})?", fullmatch=True))
    def test_language_string(self, value: str, lang: str) -> None:
        back = self.via_proto(Literal(value, lang=lang))
        assert (back.lexical, back.language, back.datatype) == (value, lang, "")

    @given(st.datetimes())
    def test_naive_datetime_never_gets_through(self, value: dt.datetime) -> None:
        with pytest.raises(GraphInvalidRequestError):
            Literal(value)

    @given(st.integers(-(2**63), 2**63 - 1) | st.floats(allow_nan=False) | st.text(max_size=50) | st.booleans())
    def test_distinct_python_types_stay_distinct(self, value) -> None:
        other = Literal(str(value)) if not isinstance(value, str) else Literal(value, lang="en")
        assert Literal(value) != other


class TestWireInt:
    @pytest.mark.parametrize("value", [-(2**63), 0, 2**63 - 1])
    def test_literal_within_64_bits_signed(self, value: int) -> None:
        assert Literal(value).lexical == str(value)

    @pytest.mark.parametrize("value", [-(2**63) - 1, 2**63, 2**64])
    def test_literal_beyond_64_bits_is_refused(self, value: int) -> None:
        with pytest.raises(GraphInvalidRequestError, match="64 bits"):
            Literal(value)

    @pytest.mark.parametrize("value", [None, 0, 2**53])
    def test_version_within_js_safe_range(self, value: int | None) -> None:
        assert WireInt.check(value, version=True) == value

    @pytest.mark.parametrize("value", [-1, 2**53 + 1])
    def test_version_beyond_js_safe_range_is_refused(self, value: int) -> None:
        with pytest.raises(GraphInvalidRequestError, match="2\\*\\*53"):
            WireInt.check(value, version=True)
