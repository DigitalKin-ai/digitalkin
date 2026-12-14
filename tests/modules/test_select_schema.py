"""``SelectSchema.build``: the trigger-selection form, generated from protocols or from the module's own fields."""

from __future__ import annotations

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from pydantic import Field

from digitalkin.models.module.select_schema import SelectSchema

pytestmark = [pytest.mark.comp_modules]


class _CustomSelect(SelectSchema):
    """Two checkboxes, one field with its own widget, one field that is not a boolean."""

    message: bool = Field(default=True, title="Message", description="Process messages")
    file: bool = Field(default=False, title="File")
    urgent: bool = Field(default=False, json_schema_extra={"ui:widget": "switch"})
    mode: str = Field(default="fast")


class _NoFieldSelect(SelectSchema):
    """A subclass that adds nothing: still the auto-generated form."""


@pytest.mark.contract
class TestGeneratedFromProtocols:
    """Without custom fields the form is one default-on checkbox per registered protocol."""

    @pytest.mark.parametrize("schema", [SelectSchema, _NoFieldSelect])
    def test_one_checkbox_per_protocol_in_registration_order(self, schema: type[SelectSchema]) -> None:
        result = schema.build({"message": "Process messages", "file": "file", "a.b/c": "Odd name"})

        assert result == {
            "json_schema": {
                "type": "object",
                "title": "Trigger Selection",
                "properties": {
                    "message": {
                        "type": "boolean",
                        "title": "message",
                        "description": "Process messages",
                        "default": True,
                    },
                    "file": {"type": "boolean", "title": "file", "description": "file", "default": True},
                    "a.b/c": {"type": "boolean", "title": "a.b/c", "description": "Odd name", "default": True},
                },
            },
            "ui_schema": {
                "message": {"ui:widget": "checkbox"},
                "file": {"ui:widget": "checkbox"},
                "a.b/c": {"ui:widget": "checkbox"},
            },
        }
        assert list(result["json_schema"]["properties"]) == ["message", "file", "a.b/c"]

    @pytest.mark.parametrize("schema", [SelectSchema, _NoFieldSelect])
    def test_no_protocol_means_no_form(self, schema: type[SelectSchema]) -> None:
        assert schema.build({}) is None


@pytest.mark.edge_case
class TestCustomFields:
    """A subclass with fields is the form: protocols are ignored, booleans default to a checkbox."""

    def test_custom_fields_replace_the_protocol_list(self) -> None:
        result = _CustomSelect.build({"ignored_protocol": "x", "message": "overridden description"})

        assert result is not None
        assert result["json_schema"] == {
            "description": "Two checkboxes, one field with its own widget, one field that is not a boolean.",
            "title": "_CustomSelect",
            "type": "object",
            "properties": {
                "message": {"default": True, "description": "Process messages", "title": "Message", "type": "boolean"},
                "file": {"default": False, "title": "File", "type": "boolean"},
                "urgent": {"default": False, "title": "Urgent", "type": "boolean"},
                "mode": {"default": "fast", "title": "Mode", "type": "string"},
            },
        }

    def test_booleans_get_a_checkbox_unless_they_chose_a_widget_and_other_types_get_none(self) -> None:
        result = _CustomSelect.build({})

        assert result is not None
        assert result["ui_schema"] == {
            "message": {"ui:widget": "checkbox"},
            "file": {"ui:widget": "checkbox"},
            "urgent": {"ui:widget": "switch"},
        }
        assert all(not key.startswith("ui:") for prop in result["json_schema"]["properties"].values() for key in prop)

    def test_custom_form_exists_even_without_any_protocol(self) -> None:
        assert _CustomSelect.build({}) == _CustomSelect.build({"message": "x"})


@pytest.mark.property
class TestGeneratedFormProperty:
    """For any set of protocols the generated form lists them all, once, with their descriptions."""

    @settings(deadline=None)
    @given(protocols=st.dictionaries(st.text(min_size=1, max_size=12), st.text(max_size=20), max_size=6))
    def test_json_and_ui_schemas_cover_exactly_the_protocols(self, protocols: dict[str, str]) -> None:
        result = SelectSchema.build(protocols)

        if not protocols:
            assert result is None
            return
        assert result is not None
        properties = result["json_schema"]["properties"]
        assert list(properties) == list(protocols)
        assert list(result["ui_schema"]) == list(protocols)
        assert {name: prop["description"] for name, prop in properties.items()} == protocols
        assert all(prop["default"] is True and prop["type"] == "boolean" for prop in properties.values())
