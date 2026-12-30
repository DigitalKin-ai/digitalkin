"""IRI, BlankNode, Literal typing, term coercion and the Python value -> Literal -> proto -> Literal round trip."""

import datetime as dt
import math
from decimal import Decimal

import pytest
from agentic_mesh_protocol.graph.v1 import graph_messages_pb2
from hypothesis import given
from hypothesis import strategies as st
from tests.services.graph.client.conftest import Ex, Logs, RecordingGraph

from digitalkin.services.graph.client import IRI, BlankNode, KnowledgeGraph, Literal, Patch, SchemaMode
from digitalkin.services.graph.client.codec import GraphCodec
from digitalkin.services.graph.client.terms import Terms, WireInt
from digitalkin.services.graph.errors import GraphInvalidRequestError

pytestmark = [pytest.mark.service_knowledge_graph, pytest.mark.comp_services, pytest.mark.timeout(60)]


@pytest.mark.contract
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
            (Decimal("-0"), "-0", "decimal"),
            (-0.0, "-0.0", "double"),
            (2**63 - 1, "9223372036854775807", "integer"),
            (dt.date(2026, 11, 26), "2026-11-26", "date"),
            (dt.datetime(2026, 11, 26, 8, 30, tzinfo=dt.UTC), "2026-11-26T08:30:00+00:00", "dateTime"),
        ],
    )
    def test_python_value_is_typed_to_xsd(self, value: object, lexical: str, datatype: str) -> None:
        lit = Literal(value)
        assert (lit.lexical, lit.datatype, lit.language, lit.direction) == (lexical, Ex.XSD + datatype, "", "")

    @pytest.mark.parametrize("flag", [True, False])
    def test_bool_is_not_an_integer(self, flag: bool) -> None:
        assert (Literal(flag).datatype, Literal(int(flag)).datatype) == (Ex.XSD + "boolean", Ex.XSD + "integer")
        assert Literal(flag) != Literal(int(flag))

    def test_nan_has_its_xsd_form(self) -> None:
        lit = Literal(float("nan"))
        assert (lit.lexical, lit.datatype) == ("NaN", Ex.XSD + "double")
        assert math.isnan(lit.value)

    def test_plain_string_has_no_datatype(self) -> None:
        assert Literal("Ada") == Literal("Ada", datatype=None)
        assert (Literal("Ada").datatype, Literal("").lexical) == ("", "")

    def test_language_tagged_string(self) -> None:
        lit = Literal("chat", lang="fr")
        assert (lit.lexical, lit.language, lit.datatype) == ("chat", "fr", "")

    def test_base_direction(self) -> None:
        lit = Literal("שלום", lang="he", direction="rtl")
        assert (lit.lexical, lit.language, lit.direction, lit.datatype) == ("שלום", "he", "rtl", "")

    def test_explicit_datatype_on_a_string(self) -> None:
        lit = Literal("2026", datatype=Ex.XSD + "gYear")
        assert (lit.lexical, lit.datatype, lit.value) == ("2026", Ex.XSD + "gYear", "2026")

    def test_naive_datetime_is_refused(self) -> None:
        with pytest.raises(GraphInvalidRequestError) as caught:
            Literal(dt.datetime(2026, 1, 1))  # ruff: ignore[call-datetime-without-tzinfo]
        assert str(caught.value) == "a datetime literal needs a timezone (naive datetimes are ambiguous)"

    def test_offsets_xsd_cannot_write_become_utc(self) -> None:
        odd = dt.timezone(dt.timedelta(hours=-6, minutes=-41, seconds=-16))
        lit = Literal(dt.datetime(1921, 12, 31, 23, 0, tzinfo=odd))
        assert lit.lexical == "1922-01-01T05:41:16+00:00"
        assert lit.value == dt.datetime(1921, 12, 31, 23, 0, tzinfo=odd)

    def test_offset_in_whole_minutes_is_kept(self) -> None:
        lit = Literal(dt.datetime(2026, 1, 1, 12, tzinfo=dt.timezone(dt.timedelta(hours=5, minutes=30))))
        assert lit.lexical == "2026-01-01T12:00:00+05:30"

    @pytest.mark.parametrize(("value", "text"), [(Decimal("NaN"), "NaN"), (Decimal("Infinity"), "Infinity")])
    def test_non_finite_decimal_is_refused(self, value: Decimal, text: str) -> None:
        with pytest.raises(GraphInvalidRequestError) as caught:
            Literal(value)
        assert str(caught.value) == f"{text} has no xsd:decimal form"

    @pytest.mark.parametrize("options", [{"lang": "en"}, {"direction": "rtl"}, {"datatype": Ex.XSD + "integer"}])
    def test_lang_direction_or_datatype_on_a_non_string_is_refused(self, options: dict[str, str]) -> None:
        with pytest.raises(GraphInvalidRequestError) as caught:
            Literal(3, **options)
        assert str(caught.value) == "lang, direction and datatype apply to a str value only"

    def test_lang_and_datatype_together_are_refused(self) -> None:
        with pytest.raises(GraphInvalidRequestError) as caught:
            Literal("x", lang="en", datatype=Ex.XSD + "string")
        assert str(caught.value) == "a language-tagged literal has no datatype"

    @pytest.mark.parametrize(("value", "name"), [(b"raw", "bytes"), (None, "NoneType"), (dt.time(1, 2), "time")])
    def test_unmapped_type_is_a_type_error(self, value: object, name: str) -> None:
        with pytest.raises(TypeError) as caught:
            Literal(value)  # type: ignore[arg-type]
        assert str(caught.value) == f"no XSD datatype for {name}"

    @pytest.mark.parametrize(
        ("build", "text"),
        [(lambda: IRI(""), "an IRI cannot be empty"), (lambda: BlankNode(""), "a blank node label cannot be empty")],
    )
    def test_empty_names_are_refused(self, build: object, text: str) -> None:
        with pytest.raises(GraphInvalidRequestError) as caught:
            build()  # type: ignore[operator]
        assert str(caught.value) == text


@pytest.mark.contract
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
            ("dateTime", "2026-11-26T08:30:00Z", dt.datetime(2026, 11, 26, 8, 30, tzinfo=dt.UTC)),
            ("gYear", "2026", "2026"),
        ],
    )
    def test_server_forms_parse(self, datatype: str, lexical: str, expected: object) -> None:
        value = Literal(lexical, datatype=Ex.XSD + datatype).value
        assert (value, type(value)) == (expected, type(expected))

    @pytest.mark.parametrize(
        ("datatype", "lexical", "text"),
        [
            ("boolean", "maybe", "'maybe' is not an xsd:boolean"),
            ("integer", "abc", "invalid literal for int() with base 10: 'abc'"),
        ],
    )
    def test_ill_typed_lexical_raises(self, datatype: str, lexical: str, text: str) -> None:
        with pytest.raises(ValueError) as caught:  # ruff: ignore[pytest-raises-too-broad]
            _ = Literal(lexical, datatype=Ex.XSD + datatype).value
        assert str(caught.value) == text

    def test_unknown_datatype_gives_the_lexical_form(self) -> None:
        assert Literal("x", datatype="http://example.org/dt").value == "x"


@pytest.mark.contract
class TestCoerce:
    @pytest.mark.parametrize("term", [IRI("http://example.org/a"), BlankNode("b"), Literal("x", lang="en")])
    def test_a_term_is_kept(self, term: IRI | BlankNode | Literal) -> None:
        assert Terms.coerce(term) is term

    def test_a_str_is_a_literal_never_an_iri(self) -> None:
        assert Terms.coerce("http://example.org/a") == Literal("http://example.org/a")

    def test_other_values_are_typed(self) -> None:
        assert Terms.coerce(2) == Literal("2", datatype=Ex.XSD + "integer")


@pytest.mark.unit
class TestTermsAreValues:
    def test_equal_and_hashable(self) -> None:
        assert IRI("urn:a") == IRI("urn:a")
        assert {IRI("urn:a"), IRI("urn:a"), BlankNode("urn:a")} == {IRI("urn:a"), BlankNode("urn:a")}
        assert {Literal(1): 1}[Literal(1)] == 1

    def test_frozen(self) -> None:
        iri = IRI("urn:a")
        with pytest.raises(ValueError, match="Instance is frozen"):
            iri.value = "urn:b"  # type: ignore[misc]
        assert iri == IRI("urn:a")

    def test_literals_differing_by_datatype_differ(self) -> None:
        assert Literal(1) != Literal("1")
        assert Literal(1) != Literal(1.0)

    def test_str(self) -> None:
        assert (str(IRI("urn:a")), str(BlankNode("b0")), str(Literal(4))) == ("urn:a", "_:b0", "4")


@pytest.mark.wire
class TestProtoRoundTrip:
    @pytest.mark.parametrize(
        ("term", "proto"),
        [
            (IRI("urn:a"), graph_messages_pb2.Term(iri="urn:a")),
            (BlankNode("b"), graph_messages_pb2.Term(blank_node="b")),
            (
                Literal(1),
                graph_messages_pb2.Term(literal=graph_messages_pb2.Literal(lexical="1", datatype=Ex.XSD + "integer")),
            ),
            (
                Literal("x", lang="en", direction="ltr"),
                graph_messages_pb2.Term(
                    literal=graph_messages_pb2.Literal(lexical="x", language="en", direction="ltr")
                ),
            ),
            (Literal("é 日本"), graph_messages_pb2.Term(literal=graph_messages_pb2.Literal(lexical="é 日本"))),
        ],
    )
    def test_every_kind(self, term: IRI | BlankNode | Literal, proto: graph_messages_pb2.Term) -> None:
        assert GraphCodec.term_to_proto(term) == proto
        assert GraphCodec.term_from_proto(proto) == term

    def test_empty_proto_term_is_unbound(self) -> None:
        assert GraphCodec.term_from_proto(graph_messages_pb2.Term()) is None

    def test_explicit_xsd_string_is_normalized_to_plain(self) -> None:
        proto = graph_messages_pb2.Term(literal=graph_messages_pb2.Literal(lexical="x", datatype=Ex.XSD + "string"))
        assert GraphCodec.term_from_proto(proto) == Literal("x")

    def test_langstring_datatype_is_dropped(self) -> None:
        lit = graph_messages_pb2.Literal(lexical="x", datatype="rdf:langString", language="en")
        assert GraphCodec.term_from_proto(graph_messages_pb2.Term(literal=lit)) == Literal("x", lang="en")


@pytest.mark.property
@pytest.mark.unit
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
        assert back.datatype == Ex.XSD + "decimal"
        assert back.value == value

    @given(st.dates())
    def test_date(self, value: dt.date) -> None:
        assert self.via_proto(Literal(value)).value == value

    @given(st.datetimes(timezones=st.timezones()))
    def test_datetime(self, value: dt.datetime) -> None:
        back = self.via_proto(Literal(value))
        # same instant (Python's == is False across zones for a time in a fold or a gap)
        assert back.value.astimezone(dt.UTC) == value.astimezone(dt.UTC)  # type: ignore[union-attr]
        assert back.datatype == Ex.XSD + "dateTime"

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
    def test_distinct_python_types_stay_distinct(self, value: object) -> None:
        other = Literal(str(value)) if not isinstance(value, str) else Literal(value, lang="en")
        assert Literal(value) != other


@pytest.mark.edge_case
class TestWireInt:
    @pytest.mark.parametrize("value", [-(2**63), 0, 2**63 - 1])
    def test_literal_within_64_bits_signed(self, value: int) -> None:
        assert Literal(value).lexical == str(value)

    @pytest.mark.parametrize("value", [-(2**63) - 1, 2**63, 2**64])
    def test_literal_beyond_64_bits_is_refused(self, value: int) -> None:
        with pytest.raises(GraphInvalidRequestError) as caught:
            Literal(value)
        assert str(caught.value) == (
            f"integer {value} does not fit 64 bits signed (the graph service refuses wider integers)"
        )

    @pytest.mark.parametrize("value", [None, 0, 2**53 - 1])
    def test_version_within_js_safe_range(self, value: int | None) -> None:
        assert WireInt.check(value, version=True) == value

    @pytest.mark.parametrize("value", [-1, 2**53, 2**53 + 1])
    def test_version_beyond_js_safe_range_is_refused(self, value: int, caplog: pytest.LogCaptureFixture) -> None:
        with Logs.capture(caplog), pytest.raises(GraphInvalidRequestError) as caught:
            WireInt.check(value, version=True)
        msg = f"version {value} is outside 0..2**53 - 1 (the graph service holds versions as JS safe integers)"
        assert str(caught.value) == msg
        assert Logs.validated(caplog, "GRAPH-VERSION-MAX-SAFE") == [f"[VALIDATE GRAPH-VERSION-MAX-SAFE] {msg}"]


@pytest.mark.edge_case
class TestWireBounds:
    """Term bounds of the proto, refused before anything is written."""

    @pytest.fixture
    async def solo(self) -> KnowledgeGraph:
        kg = KnowledgeGraph(RecordingGraph("missions:m1", "setups:s1", "setup_versions:sv-0000000001"))
        await kg.personal("g").create()
        return kg

    @pytest.mark.parametrize(
        ("obj", "rule"),
        [
            (IRI("urn:" + "x" * 4092), None),
            (IRI("urn:" + "x" * 4093), "must be at most 4096 characters"),
            (Literal("é" * 65536), None),
            (Literal("x" * 65537), "must be at most 65536 characters"),
            (Literal("x", direction="rtl"), "a base direction needs a language tag"),
            (Literal("x", lang="en", direction="up"), "must be in list [, ltr, rtl]"),
            (Literal("x", lang="not a tag"), "does not match regex pattern"),
            (Literal("x", lang="a" * 8 + "-" + "b" * 8), None),
        ],
    )
    async def test_a_term_at_and_over_its_bound(self, solo: KnowledgeGraph, obj: object, rule: str | None) -> None:
        g = solo.personal("g")
        if rule is None:
            assert (await g.patch(Patch().add(Ex.iri("a"), Ex.iri("p"), obj))).version == 2
            return
        with pytest.raises(GraphInvalidRequestError) as caught:
            await g.patch(Patch().add(Ex.iri("a"), Ex.iri("p"), obj))
        assert str(caught.value).startswith("invalid ApplyPatchRequest: patch.operations")
        assert rule in str(caught.value)
        details = await g.get()
        assert details is not None
        assert details.graph.version == 1
