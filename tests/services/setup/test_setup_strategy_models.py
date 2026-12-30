"""The setup models every strategy returns: what they accept from the wire and how they read it."""

from __future__ import annotations

import datetime as dt
import math
from typing import Any

import pytest
from google.protobuf import json_format, struct_pb2
from hypothesis import given, settings
from hypothesis import strategies as st
from pydantic import ValidationError
from tests.services.registry.backend_peer import BackendPeer

from digitalkin.models.services.registry import RegistrySetupStatus
from digitalkin.models.services.storage import Visibility
from digitalkin.services.setup.setup_strategy import SetupData, SetupVersionData

pytestmark = [pytest.mark.comp_services]


class Wire:
    """Values as the wire hands them to the models."""

    @staticmethod
    def through_a_struct(content: dict[str, Any]) -> dict[str, Any]:
        """Serialize ``content`` as a protobuf Struct, parse it back and convert it as the client does."""
        struct = struct_pb2.Struct()
        struct.update(content)
        return json_format.MessageToDict(struct_pb2.Struct.FromString(struct.SerializeToString()))

    @staticmethod
    def expected(value: Any) -> Any:
        """The documented reading: a whole number below 2**53 in magnitude is an int, any other number a float."""
        if isinstance(value, dict):
            return {key: Wire.expected(item) for key, item in value.items()}
        if isinstance(value, list):
            return [Wire.expected(item) for item in value]
        if isinstance(value, bool) or not isinstance(value, int | float):
            return value
        return int(value) if float(value).is_integer() and abs(value) < 2**53 else float(value)

    @staticmethod
    def version(**fields: Any) -> dict[str, Any]:
        return {
            "id": "setup_versions:v1",
            "setup_id": "setups:s1",
            "version": "1.0.0",
            "content": {},
            "created_at": dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc),
            **fields,
        }

    @staticmethod
    def setup(**fields: Any) -> dict[str, Any]:
        return {
            "id": "setups:s1",
            "name": "n",
            "organization_id": "organizations:o",
            "owner_id": "users:u",
            "module_id": "modules:m",
            "current_setup_version": Wire.version(),
            **fields,
        }


@pytest.mark.property
class TestWholeNumbersOfAContent:
    """A Struct holds every number as a double; the model reads whole ones back as int."""

    @settings(max_examples=150, deadline=None)
    @given(
        content=st.dictionaries(
            st.text(max_size=6),
            st.recursive(
                st.none()
                | st.booleans()
                | st.text(max_size=6)
                | st.floats(allow_nan=False, allow_infinity=False)
                | st.integers(min_value=-(2**53), max_value=2**53)
                | st.sampled_from([2**53, -(2**53), 2**53 - 1, 0.0, -0.0, 1e15, 0.5, 1e300]),
                lambda children: (
                    st.lists(children, max_size=4) | st.dictionaries(st.text(max_size=6), children, max_size=4)
                ),
                max_leaves=15,
            ),
            max_size=5,
        )
    )
    def test_any_document_reads_back_with_its_whole_numbers_as_int_at_every_depth(
        self, content: dict[str, Any]
    ) -> None:
        """Whatever the nesting (a list in a dict in a list), and nothing else of the document changes."""
        read = SetupVersionData(**Wire.version(content=Wire.through_a_struct(content))).content

        assert BackendPeer.typed(read) == BackendPeer.typed(Wire.expected(content))

    @settings(max_examples=100, deadline=None)
    @given(
        number=st.integers(min_value=2**53 + 1, max_value=2**80)
        | st.integers(min_value=-(2**80), max_value=-(2**53) - 1)
    )
    def test_a_number_beyond_2_to_the_53_stays_what_the_double_holds(self, number: int) -> None:
        """From 2**53 a double no longer holds every integer (2**53+1 is stored as 2**53): turning it into an int would invent digits."""
        read = SetupVersionData(
            **Wire.version(content=Wire.through_a_struct({"n": number, "nested": [{"n": number}]}))
        ).content

        held = float(number)
        expected: int | float = int(held) if abs(held) < 2**53 else held
        assert BackendPeer.typed(read) == BackendPeer.typed({"n": expected, "nested": [{"n": expected}]})

    @pytest.mark.parametrize("number", [math.inf, -math.inf, math.nan])
    def test_a_non_finite_number_stays_a_float_and_does_not_fail_the_read(self, number: float) -> None:
        """The validator: "any other number stays a float". Infinity and NaN are not whole, and must not fail the read.

        A Struct cannot carry them through ``MessageToDict``, but ``DefaultSetup`` hands its content to
        the model as written; the whole number next to them is still read as int.
        """
        content = SetupVersionData(**Wire.version(content={"n": number, "deep": [{"n": number}], "whole": 2.0})).content

        assert [type(content["n"]), type(content["deep"][0]["n"]), type(content["whole"])] == [float, float, int]
        assert all(
            value == number or (math.isnan(value) and math.isnan(number))
            for value in (content["n"], content["deep"][0]["n"])
        )

    @pytest.mark.parametrize(
        ("written", "read"),
        [
            (True, True),
            (False, False),
            ("1", "1"),
            ("1.0", "1.0"),
            (None, None),
        ],
    )
    def test_a_value_that_is_not_a_number_is_never_turned_into_one(self, written: object, read: object) -> None:
        content = SetupVersionData(
            **Wire.version(content=Wire.through_a_struct({"v": written, "l": [written]}))
        ).content

        assert BackendPeer.typed(content) == BackendPeer.typed({"v": read, "l": [read]})


@pytest.mark.contract
class TestWireNames:
    """The models validate from the wire names and expose the SDK ones."""

    def test_a_version_validates_from_created_at_and_a_setup_from_organization_id(self) -> None:
        setup = SetupData(**Wire.setup())

        assert setup.organisation_id == "organizations:o"
        assert setup.current_setup_version.creation_date == dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc)
        assert sorted(setup.model_dump()) == [
            "current_setup_version",
            "draft_expires_at",
            "draft_mission_id",
            "draft_setup_version_id",
            "id",
            "module_id",
            "name",
            "organisation_id",
            "owner_id",
            "status",
            "visibility",
        ]
        assert "creation_date" in setup.current_setup_version.model_dump()

    def test_the_sdk_names_validate_too(self) -> None:
        """A dumped model validates back: what ``model_dump`` writes, the model reads."""
        setup = SetupData(**Wire.setup(status="PAUSED", visibility="INTERNAL"))

        assert SetupData(**setup.model_dump()) == setup

    @pytest.mark.parametrize("missing", ["id", "setup_id", "content", "created_at"])
    def test_a_version_missing_a_required_field_is_refused(self, missing: str) -> None:
        fields = Wire.version()
        del fields[missing]

        with pytest.raises(ValidationError, match="creation_date" if missing == "created_at" else missing):
            SetupVersionData(**fields)

    def test_the_optional_fields_of_a_version_default_to_empty_and_none(self) -> None:
        version = SetupVersionData(**Wire.version())

        assert (version.documentation, version.structure) == ("", None)
        assert SetupVersionData(**Wire.version(structure={})).structure == {}


@pytest.mark.edge_case
class TestEnumCoercion:
    """``status`` and ``visibility`` are read by name; what the SDK does not mirror is UNSPECIFIED."""

    @pytest.mark.parametrize(
        ("raw", "expected"),
        [
            ("READY", RegistrySetupStatus.READY),
            ("ready", RegistrySetupStatus.READY),
            ("Configuration_Succeeded", RegistrySetupStatus.CONFIGURATION_SUCCEEDED),
            (RegistrySetupStatus.PAUSED, RegistrySetupStatus.PAUSED),
            ("", RegistrySetupStatus.UNSPECIFIED),
            (None, RegistrySetupStatus.UNSPECIFIED),
            ("A_STATUS_FROM_A_NEWER_BACKEND", RegistrySetupStatus.UNSPECIFIED),
            # A number is never a name: 3 is READY on the wire and must not be guessed.
            (3, RegistrySetupStatus.UNSPECIFIED),
            (42, RegistrySetupStatus.UNSPECIFIED),
        ],
    )
    def test_a_status_is_read_by_name_and_never_fails_the_read(
        self, raw: object, expected: RegistrySetupStatus
    ) -> None:
        assert SetupData(**Wire.setup(status=raw)).status is expected

    @pytest.mark.parametrize(
        ("raw", "expected"),
        [
            ("PRIVATE", Visibility.PRIVATE),
            ("internal", Visibility.INTERNAL),
            ("Public", Visibility.PUBLIC),
            ("VISIBILITY_PUBLIC", Visibility.PUBLIC),
            (Visibility.INTERNAL, Visibility.INTERNAL),
            ("", Visibility.UNSPECIFIED),
            ("ORGANIZATION", Visibility.UNSPECIFIED),
            (9, Visibility.UNSPECIFIED),
        ],
    )
    def test_a_visibility_is_read_by_name_and_an_unmirrored_one_is_unspecified(
        self, raw: object, expected: Visibility
    ) -> None:
        """``SetupData``: "an empty or unmirrored value becomes UNSPECIFIED", as for the status."""
        assert SetupData(**Wire.setup(visibility=raw)).visibility is expected


@pytest.mark.unit
class TestDraftFields:
    """The draft fields are optional on the wire models."""

    def test_setup_validates_with_and_without_the_draft_fields(self) -> None:
        bare = SetupData.model_validate(Wire.setup(current_setup_version=Wire.version()))
        assert (bare.draft_setup_version_id, bare.draft_mission_id, bare.draft_expires_at) == (None, None, None)

        expires = dt.datetime(2026, 1, 1, 1, tzinfo=dt.timezone.utc)
        drafted = SetupData.model_validate(
            Wire.setup(
                current_setup_version=Wire.version(),
                draft_setup_version_id="setup_versions:d1",
                draft_mission_id="m1",
                draft_expires_at=expires,
            )
        )
        assert (drafted.draft_setup_version_id, drafted.draft_mission_id, drafted.draft_expires_at) == (
            "setup_versions:d1",
            "m1",
            expires,
        )

    def test_a_draft_version_has_no_label(self) -> None:
        draft = SetupVersionData.model_validate(Wire.version(version="", draft=True))
        assert (draft.version, draft.draft) == ("", True)
        assert SetupVersionData.model_validate(Wire.version()).draft is False

    @pytest.mark.parametrize("label", ["", None])
    def test_a_published_version_without_a_label_is_refused(self, label: str | None) -> None:
        fields = Wire.version()
        if label is None:
            del fields["version"]
        else:
            fields["version"] = label

        with pytest.raises(ValidationError, match="a published version carries a label"):
            SetupVersionData.model_validate(fields)
