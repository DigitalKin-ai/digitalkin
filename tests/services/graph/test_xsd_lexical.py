"""``XsdLexical``: one source for what a literal may look like, its canonical form and what the gates cast."""

import hashlib
import math
import string
import struct
from decimal import Decimal
from typing import Any, ClassVar

import pyoxigraph as ox
import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from digitalkin.services.graph.canonical import GraphCanonicalizer
from digitalkin.services.graph.xsd import XsdLexical

pytestmark = [pytest.mark.service_knowledge_graph, pytest.mark.comp_services, pytest.mark.timeout(120)]


class Gate:
    """The gates' well-formedness clause, evaluated by the store on one literal."""

    XSD: ClassVar[str] = XsdLexical.NS
    EX: ClassVar[str] = "http://example.org/"
    STORE: ClassVar[ox.Store] = ox.Store()

    @classmethod
    def casts(cls, lexical: str, name: str) -> bool:
        """Whether ``xsd:<name>(STR(?value))`` succeeds on a literal typed ``xsd:<name>``.

        Args:
            lexical: The lexical form.
            name: Local name of the datatype.

        Returns:
            True when the clause the gates build lets the value through.
        """
        datatype = cls.XSD + name
        clause = (
            XsdLexical.cast_check(datatype, f"<{datatype}>")
            or f" && COALESCE(isLiteral(<{datatype}>(STR(?value))), false)"
        )
        literal = ox.Literal(lexical, datatype=ox.NamedNode(datatype))
        query = f"SELECT ?value WHERE {{ VALUES ?value {{ {literal} }} FILTER(isLiteral(?value){clause}) }}"
        return any(True for _ in cls.STORE.query(query))

    @staticmethod
    def blank_graph(
        edges: list[tuple[int, str, tuple[str, Any]]], names: list[str], order: list[int]
    ) -> list[ox.Triple]:
        """Triples between blank nodes named ``names``, in ``order``."""
        triples = [
            ox.Triple(
                ox.BlankNode(names[s]),
                ox.NamedNode(Gate.EX + p),
                ox.BlankNode(names[o[1]]) if o[0] == "b" else ox.Literal(o[1]),
            )
            for s, p, o in edges
        ]
        return [triples[i] for i in order]


class Texts:
    """Hypothesis strategies for lexical forms."""

    @staticmethod
    def digits(max_size: int = 12) -> st.SearchStrategy[str]:
        """ASCII digit strings, empty included."""
        return st.text(alphabet=string.digits, min_size=0, max_size=max_size)

    @classmethod
    def numeric(cls) -> st.SearchStrategy[str]:
        """Strings near the numeric lexical spaces: well-formed, almost well-formed, and noise."""
        noisy = st.text(alphabet="0123456789+-.eE INFNa\t\n٣", max_size=14)
        shaped = st.builds(
            lambda sign, whole, frac, exp: f"{sign}{whole}{'.' + frac if frac is not None else ''}{exp}",
            st.sampled_from(["", "+", "-"]),
            cls.digits(),
            st.one_of(st.none(), cls.digits()),
            st.one_of(st.just(""), st.builds(lambda s, d: f"e{s}{d}", st.sampled_from(["", "+", "-"]), cls.digits(3))),
        )
        return st.one_of(noisy, shaped, st.sampled_from(["INF", "-INF", "+INF", "NaN", "inf", "+NaN", "1e400", "0x1"]))

    @staticmethod
    def date_time() -> st.SearchStrategy[str]:
        """Date-times around every boundary: month and day ranges, leap days, 24:00, zones, big years."""
        return st.builds(
            lambda sign, year, month, day, hour, minute, second, frac, zone: (
                f"{sign}{year:04d}-{month:02d}-{day:02d}T{hour:02d}:{minute:02d}:{second:02d}{frac}{zone}"
            ),
            st.sampled_from(["", "-"]),
            st.integers(0, 12000),
            st.integers(0, 13),
            st.integers(0, 32),
            st.integers(0, 25),
            st.integers(0, 60),
            st.integers(0, 61),
            st.sampled_from(["", ".5", ".000", ".123456789012"]),
            st.sampled_from(["", "Z", "+14:00", "-14:00", "+14:01", "+05:30", "-00:00", "+24:00"]),
        )

    @classmethod
    def date(cls) -> st.SearchStrategy[str]:
        """Dates cut from ``date_time``, keeping a ``Z`` zone."""
        return cls.date_time().map(
            lambda text: text.split("T")[0] + text[-1] if text.endswith("Z") else text.split("T")[0]
        )

    @staticmethod
    def decimal(value: Decimal) -> str:
        """The XSD canonical decimal, computed apart from ``XsdLexical``."""
        if value == 0:
            return "0"
        return format(value.normalize(), "f")


@pytest.mark.property
@pytest.mark.parity
class TestAcceptedMeansTheGateCasts:
    """Whatever ``XsdLexical`` accepts, ``xsd:dt(STR(?x))`` accepts in the gates (the store's cast is wider)."""

    SETTINGS = settings(max_examples=300, deadline=None, suppress_health_check=[HealthCheck.too_slow])

    @SETTINGS
    @given(text=Texts.numeric())
    @pytest.mark.parametrize("name", ["integer", "decimal", "double", "float"])
    def test_numbers(self, name: str, text: str) -> None:
        if XsdLexical.valid(text, Gate.XSD + name):
            assert Gate.casts(text, name) is True, (name, text)

    @SETTINGS
    @given(text=st.text(alphabet="truefalsTRUE01 yn", max_size=6))
    def test_boolean(self, text: str) -> None:
        if XsdLexical.valid(text, Gate.XSD + "boolean"):
            assert Gate.casts(text, "boolean") is True, text

    @SETTINGS
    @given(text=st.one_of(Texts.date_time(), st.text(alphabet="0123456789-:TZ.+ ", max_size=30)))
    def test_date_time(self, text: str) -> None:
        if XsdLexical.valid(text, Gate.XSD + "dateTime"):
            assert Gate.casts(text, "dateTime") is True, text

    @SETTINGS
    @given(text=st.one_of(Texts.date(), st.text(alphabet="0123456789-Z:+ ", max_size=16)))
    def test_date(self, text: str) -> None:
        if XsdLexical.valid(text, Gate.XSD + "date"):
            assert Gate.casts(text, "date") is True, text

    @SETTINGS
    @given(text=Texts.numeric())
    @pytest.mark.parametrize("name", ["int", "long", "short", "byte", "nonNegativeInteger", "unsignedInt"])
    def test_derived_integers_are_integers(self, name: str, text: str) -> None:
        if XsdLexical.valid(text, Gate.XSD + name):
            assert Gate.casts(text, "integer") is True, (name, text)

    def test_gated_datatypes_are_the_ones_the_clause_checks(self) -> None:
        clause = " && COALESCE(isLiteral(<t>(STR(?value))), false)"
        gated = [Gate.XSD + n for n in ("integer", "decimal", "float", "double", "boolean", "dateTime")]
        other = [Gate.XSD + n for n in ("string", "date", "int")] + ["http://other/integer"]
        assert {d: XsdLexical.cast_check(d, "<t>") for d in gated + other} == {
            **dict.fromkeys(gated, clause),
            **dict.fromkeys(other, ""),
        }


@pytest.mark.validation
class TestLexicalForms:
    @pytest.mark.parametrize(
        "lexical",
        [
            "2026-11-18",
            "2026-11-18 10:00",
            "2026-11-18T10:00",
            "20261118T100000",
            "2026-02-30T00:00:00",
            "2026-11-18T24:00:01",
        ],
    )
    def test_date_time_refused_where_the_gate_refuses(self, lexical: str) -> None:
        assert (XsdLexical.valid(lexical, Gate.XSD + "dateTime"), Gate.casts(lexical, "dateTime")) == (False, False)

    @pytest.mark.parametrize(
        "lexical",
        [
            "2026-11-18T10:00:00",
            "2026-11-18T10:00:00Z",
            "2024-02-29T00:00:00",
            "2026-11-18T24:00:00",
            "2026-11-18T10:00:00.5+01:00",
        ],
    )
    def test_date_time_accepted_and_cast(self, lexical: str) -> None:
        assert (XsdLexical.valid(lexical, Gate.XSD + "dateTime"), Gate.casts(lexical, "dateTime")) == (True, True)

    @pytest.mark.parametrize(
        ("lexical", "name"),
        [
            (" 12", "integer"),
            ("12 ", "integer"),
            ("TRUE", "boolean"),
            ("1e3", "integer"),
            ("٣", "integer"),
            ("1,5", "decimal"),
        ],
    )
    def test_no_whitespace_collapse_and_ascii_digits_only(self, lexical: str, name: str) -> None:
        assert XsdLexical.valid(lexical, Gate.XSD + name) is False

    @pytest.mark.parametrize(
        ("lexical", "name", "ok"),
        [
            ("2147483647", "int", True),
            ("2147483648", "int", False),
            ("-128", "byte", True),
            ("-129", "byte", False),
            ("-0", "nonNegativeInteger", True),
            ("0", "positiveInteger", False),
            ("1", "positiveInteger", True),
            ("1" + "0" * 5000, "long", False),
            ("1" + "0" * 5000, "integer", True),
        ],
    )
    def test_derived_integer_ranges(self, lexical: str, name: str, ok: bool) -> None:
        assert XsdLexical.valid(lexical, Gate.XSD + name) is ok

    def test_unchecked_datatypes_pass(self) -> None:
        assert (
            XsdLexical.valid("anything", Gate.XSD + "string"),
            XsdLexical.valid("anything", "http://other/type"),
            XsdLexical.checks(Gate.XSD + "string"),
            XsdLexical.checks(Gate.XSD + "dateTime"),
            XsdLexical.checks(Gate.XSD + "date"),
            XsdLexical.checks(Gate.XSD + "long"),
        ) == (True, True, False, True, True, True)


@pytest.mark.property
@pytest.mark.contract
class TestCanonicalForm:
    SETTINGS = settings(max_examples=300, deadline=None, suppress_health_check=[HealthCheck.too_slow])
    NAMES: ClassVar[list[str]] = ["integer", "int", "decimal", "double", "float", "boolean", "dateTime", "string"]

    @SETTINGS
    @given(text=Texts.numeric())
    @pytest.mark.parametrize("name", NAMES)
    def test_idempotent(self, name: str, text: str) -> None:
        once = XsdLexical.canonical(text, Gate.XSD + name)
        assert XsdLexical.canonical(once, Gate.XSD + name) == once

    @SETTINGS
    @given(number=st.integers(-(10**40), 10**40), sign=st.sampled_from(["", "+"]), zeros=st.integers(0, 4))
    def test_integers_are_exact_beyond_2_53(self, number: int, sign: str, zeros: int) -> None:
        text = f"{'-' if number < 0 else sign}{'0' * zeros}{abs(number)}"
        assert XsdLexical.canonical(text, Gate.XSD + "integer") == str(number)

    def test_two_to_the_53_plus_one_is_not_rounded(self) -> None:
        assert XsdLexical.canonical("9007199254740993", Gate.XSD + "integer") == "9007199254740993"

    @pytest.mark.regression
    def test_float_max_holds_when_packing_past_it_raises(self, monkeypatch: pytest.MonkeyPatch) -> None:
        pack = struct.pack

        def strict(fmt: str, *values: Any) -> bytes:
            if fmt == "f" and abs(values[0]) >= 2**128 - 2**103:
                raise OverflowError
            return pack(fmt, *values)

        monkeypatch.setattr(struct, "pack", strict)
        assert XsdLexical.canonical("3.4028235E38", Gate.XSD + "float") == "3.4028235E38"
        assert XsdLexical.canonical("-3.4028235E38", Gate.XSD + "float") == "-3.4028235E38"
        assert XsdLexical.canonical("1e39", Gate.XSD + "float") == "INF"

    @SETTINGS
    @given(value=st.decimals(allow_nan=False, allow_infinity=False, places=12, min_value=-(10**15), max_value=10**15))
    def test_decimals_have_one_canonical_spelling(self, value: Decimal) -> None:
        assert XsdLexical.canonical(format(value, "f"), Gate.XSD + "decimal") == Texts.decimal(value)

    @SETTINGS
    @given(value=st.floats(allow_nan=False))
    def test_doubles_round_trip(self, value: float) -> None:
        canonical = XsdLexical.canonical(repr(value), Gate.XSD + "double")
        assert struct.pack("d", float(canonical.replace("INF", "inf"))) == struct.pack("d", value)

    @SETTINGS
    @given(bits=st.integers(0, 2**32 - 1))
    def test_floats_round_trip_in_32_bits(self, bits: int) -> None:
        value = struct.unpack("f", struct.pack("I", bits))[0]
        if math.isnan(value):
            assert XsdLexical.canonical("NaN", Gate.XSD + "float") == "NaN"
            return
        canonical = XsdLexical.canonical(repr(value), Gate.XSD + "float")
        assert struct.unpack("f", struct.pack("f", float(canonical.replace("INF", "inf"))))[0] == value

    @SETTINGS
    @given(text=Texts.numeric())
    def test_canonical_double_is_valid_and_digest_stable(self, text: str) -> None:
        xsd, ex = Gate.XSD, Gate.EX
        canonical = XsdLexical.canonical(text, xsd + "double")
        if not XsdLexical.valid(text.strip(), xsd + "double"):
            assert canonical == text
            return
        assert XsdLexical.valid(canonical, xsd + "double") is True
        one = f'<{ex}a> <{ex}p> "{text.strip()}"^^<{xsd}double> .\n'
        other = f'<{ex}a> <{ex}p> "{canonical}"^^<{xsd}double> .\n'
        assert GraphCanonicalizer.digest_document(one) == GraphCanonicalizer.digest_document(other)


@pytest.mark.property
@pytest.mark.unit
class TestDigestInvariance:
    @settings(max_examples=100, deadline=None)
    @given(data=st.data())
    def test_blank_node_labels_and_triple_order_do_not_matter(self, data: st.DataObject) -> None:
        size = data.draw(st.integers(1, 6), label="blank nodes")
        edges = data.draw(
            st.lists(
                st.tuples(
                    st.integers(0, size - 1),
                    st.sampled_from(["p", "q"]),
                    st.one_of(
                        st.integers(0, size - 1).map(lambda i: ("b", i)),
                        st.sampled_from(["x", "y", "1"]).map(lambda v: ("l", v)),
                    ),
                ),
                min_size=1,
                max_size=10,
            ),
            label="edges",
        )
        labels = data.draw(st.permutations([f"n{i}" for i in range(size)]), label="labels")
        order = data.draw(st.permutations(list(range(len(edges)))), label="order")
        first = Gate.blank_graph(edges, [f"n{i}" for i in range(size)], list(range(len(edges))))
        one = GraphCanonicalizer.digest(first)
        assert one == GraphCanonicalizer.digest(Gate.blank_graph(edges, labels, order))
        assert one == hashlib.sha256(GraphCanonicalizer.canonical_nquads(first).encode()).hexdigest()
