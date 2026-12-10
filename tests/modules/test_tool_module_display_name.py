"""The mandatory trigger ``display_name`` of a ``ToolModule``, checked when the module class is defined."""

from typing import Literal

import pytest
from pydantic import Field

from digitalkin.models.module.base_types import DataModel, DataTrigger
from digitalkin.models.module.tool_cache import ToolModuleInfo
from digitalkin.models.module.utility import HealthcheckPingInput
from digitalkin.modules.archetype_module import ArchetypeModule
from digitalkin.modules.tool_module import ToolModule

pytestmark = [pytest.mark.comp_modules]


class _LabelledSearch(DataTrigger):
    """Search the documents."""

    display_name = "Search documents"
    protocol: Literal["search"] = "search"
    q: str


class _UnlabelledList(DataTrigger):
    """List the files."""

    protocol: Literal["list_files"] = "list_files"


class _UnlabelledDelete(DataTrigger):
    """Delete a file."""

    protocol: Literal["delete_file"] = "delete_file"
    file_id: str


class _InheritsLabel(_LabelledSearch):
    """A trigger derived from a labelled one: the label is inherited."""

    protocol: Literal["search_again"] = "search_again"  # type: ignore[assignment]


class _MixedInput(DataModel[_LabelledSearch | _UnlabelledList | _UnlabelledDelete]):
    """One labelled trigger first, then two unlabelled ones."""

    root: _LabelledSearch | _UnlabelledList | _UnlabelledDelete = Field(discriminator="protocol")


class _LabelledInput(DataModel[_LabelledSearch | _InheritsLabel]):
    """Only labelled triggers."""

    root: _LabelledSearch | _InheritsLabel = Field(discriminator="protocol")


class _WithUtilityInput(DataModel[_LabelledSearch | HealthcheckPingInput]):
    """Labelled trigger next to an SDK utility protocol."""

    root: _LabelledSearch | HealthcheckPingInput = Field(discriminator="protocol")


class _Tools:
    """Reads a module's tools the way a consumer of its input schema does."""

    @staticmethod
    def of(module_cls: type[ToolModule]) -> list:
        """Tools of a module's input format.

        Returns:
            The tool definitions.
        """
        return ToolModuleInfo.extract_tools_from_schema(module_cls.input_format.model_json_schema())


@pytest.mark.validation
class TestToolModuleDisplayName:
    """A tool module's triggers are what users pick in the UI: each one needs a human label."""

    def test_every_unlabelled_trigger_is_named_and_the_labelled_one_is_not(self) -> None:
        """The labelled trigger comes first in the union: passing it must not validate the rest."""
        with pytest.raises(TypeError) as refusal:

            class _Broken(ToolModule):
                input_format = _MixedInput

        message = str(refusal.value)
        assert message.startswith("_Broken: trigger(s) without display_name: ")
        named = message.split("display_name: ", 1)[1].split(". Declare", 1)[0].split(", ")
        assert sorted(named) == ["delete_file", "list_files"]
        assert message.endswith('Declare it as a plain class variable: display_name = "..." (no type annotation).')

    def test_labels_declared_or_inherited_let_the_module_define(self) -> None:
        class _Labelled(ToolModule):
            input_format = _LabelledInput

        assert _Labelled.input_format is _LabelledInput
        assert {tool.name: tool.display_name for tool in _Tools.of(_Labelled)} == {
            "search": "Search documents",
            "search_again": "Search documents",
        }

    def test_only_the_class_that_declares_an_input_format_is_checked(self) -> None:
        """An abstract layer defines without one; a subclass inheriting a valid one is not checked again."""

        class _Abstract(ToolModule):
            pass

        class _Concrete(_Abstract):
            input_format = _LabelledInput

        class _Reuses(_Concrete):
            pass

        assert _Reuses.input_format is _LabelledInput

        with pytest.raises(TypeError, match=r"^_LateBroken: trigger\(s\) without display_name: "):

            class _LateBroken(_Abstract):
                input_format = _MixedInput

    def test_a_subclass_replacing_a_valid_input_format_by_an_unlabelled_one_is_refused(self) -> None:
        class _Valid(ToolModule):
            input_format = _LabelledInput

        with pytest.raises(TypeError, match=r"^_Override: trigger\(s\) without display_name: "):

            class _Override(_Valid):
                input_format = _MixedInput

    def test_utility_protocols_are_exempt(self) -> None:
        """SDK protocols in the input union are not tools: they need no label."""

        class _WithUtility(ToolModule):
            input_format = _WithUtilityInput

        assert [tool.name for tool in _Tools.of(_WithUtility)] == ["search"]

    def test_archetype_module_is_not_checked(self) -> None:
        """Archetype triggers are not tools and may stay unlabelled."""

        class _Archetype(ArchetypeModule):
            input_format = _MixedInput

        assert _Archetype.input_format is _MixedInput

    def test_an_annotated_display_name_is_a_field_not_a_label(self) -> None:
        """``display_name: str = ...`` becomes a model field the LLM would have to fill: it does not count."""
        with pytest.warns(UserWarning, match="display_name"):

            class _Annotated(DataTrigger):
                display_name: str = "List files"
                protocol: Literal["list_files"] = "list_files"

        class _AnnotatedInput(DataModel[_Annotated]):
            """Annotated label."""

        assert "display_name" in _Annotated.model_json_schema()["properties"]
        with pytest.raises(
            TypeError, match=r'^_Broken: .*list_files\. .*plain class variable: display_name = "\.\.\."'
        ):

            class _Broken(ToolModule):
                input_format = _AnnotatedInput


@pytest.mark.contract
class TestDisplayNamePublication:
    """Where the label travels: on the trigger's schema definition, outside the LLM parameters."""

    def test_label_sits_beside_properties_and_reaches_the_tool_definition_only(self) -> None:
        schema = _MixedInput.model_json_schema()

        assert schema["$defs"]["_LabelledSearch"]["display_name"] == "Search documents"
        assert "display_name" not in schema["$defs"]["_LabelledSearch"]["properties"]
        assert "display_name" not in schema["$defs"]["_UnlabelledList"]
        tools = {tool.name: tool for tool in ToolModuleInfo.extract_tools_from_schema(schema)}
        assert {name: tool.display_name for name, tool in tools.items()} == {
            "search": "Search documents",
            "list_files": None,
            "delete_file": None,
        }
        assert tools["search"].parameters_schema == {
            "type": "object",
            "properties": {"q": {"title": "Q", "type": "string"}},
            "required": ["q"],
        }

    def test_label_is_not_part_of_the_trigger_payload(self) -> None:
        payload = _LabelledSearch(q="x").model_dump(exclude={"created_at"})

        assert payload == {"protocol": "search", "q": "x"}
