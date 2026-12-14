"""``knowledge_files_input``: the setup field of uploaded files, its widget options and its format gate.

The annotated type is used the way a module uses it, on a real ``SetupModel``: schemas come from
``model_json_schema`` / ``get_clean_model`` and refusals from validating submitted form data.
"""

from typing import Any

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from pydantic import Field, ValidationError

from digitalkin.models.module import SetupModel, knowledge_files_input
from digitalkin.models.services.filesystem import FileMetadata, FileType

pytestmark = [pytest.mark.comp_modules]


class _JsonOnlySetup(SetupModel):
    """A module that ingests JSON only; extensions declared in mixed spellings."""

    knowledge_files: knowledge_files_input(extensions=[".json", "JSONLD"]) = Field(  # type: ignore[valid-type]
        default_factory=list,
        title="Knowledge Files",
    )


class _ImagesOnlySetup(SetupModel):
    """A module that ingests images and audio, whatever their extension."""

    knowledge_files: knowledge_files_input(file_types=[FileType.IMAGE, FileType.AUDIO]) = Field(  # type: ignore[valid-type]
        default_factory=list,
    )


class _PngImagesSetup(SetupModel):
    """Both gates declared: the extension and the category."""

    knowledge_files: knowledge_files_input(extensions=[".png"], file_types=[FileType.IMAGE]) = Field(  # type: ignore[valid-type]
        default_factory=list,
    )


class _ArchiveSetup(SetupModel):
    """Six extensions and six categories, declared in no particular order nor spelling."""

    knowledge_files: knowledge_files_input(  # type: ignore[valid-type]
        extensions=["zip", ".tar", "GZ", ".7z", "rar", ".BZ2"],
        file_types=[FileType.VIDEO, FileType.ARCHIVE, FileType.IMAGE, FileType.CODE, FileType.AUDIO, FileType.DOCUMENT],
    ) = Field(default_factory=list)


class _AnySetup(SetupModel):
    """A module that accepts anything."""

    knowledge_files: knowledge_files_input() = Field(default_factory=list)  # type: ignore[valid-type]


class _RuntimeSingleSetup(SetupModel):
    """One file, kept in the runtime setup rather than the config-setup form."""

    attachment: knowledge_files_input(extensions=["pdf"], multiple=False, config=False) = Field(  # type: ignore[valid-type]
        default_factory=list,
    )


@pytest.mark.contract
class TestSchema:
    """What the front-end file widget and the two setup schemas receive."""

    def test_widget_options_carry_the_normalised_sorted_extensions(self) -> None:
        """``accept`` is what the widget filters on: lower case, dotted, sorted, whatever the declaration."""
        prop = _JsonOnlySetup.model_json_schema()["properties"]["knowledge_files"]

        assert prop["ui:widget"] == "file"
        assert prop["ui:options"] == {"multiple": True, "accept": [".json", ".jsonld"]}
        assert prop["config"] is True
        assert prop["title"] == "Knowledge Files"

    @pytest.mark.parametrize("setup", [_AnySetup, _ImagesOnlySetup])
    def test_no_accept_key_without_declared_extensions(self, setup: type[SetupModel]) -> None:
        """A category cannot be expressed as an extension filter: only declared extensions reach ``accept``."""
        prop = setup.model_json_schema()["properties"]["knowledge_files"]

        assert prop["ui:options"] == {"multiple": True}

    def test_single_runtime_field_drops_the_config_flag_and_the_multiple_option(self) -> None:
        prop = _RuntimeSingleSetup.model_json_schema()["properties"]["attachment"]

        assert prop["ui:options"] == {"multiple": False, "accept": [".pdf"]}
        assert "config" not in prop

    async def test_config_flag_decides_which_setup_schema_shows_the_field(self) -> None:
        """A config field is asked at config-setup time only; a runtime one is part of both forms."""
        config_form = await _JsonOnlySetup.get_clean_model(config_fields=True, hidden_fields=False)
        runtime_form = await _JsonOnlySetup.get_clean_model(config_fields=False, hidden_fields=True)
        single_config = await _RuntimeSingleSetup.get_clean_model(config_fields=True, hidden_fields=False)
        single_runtime = await _RuntimeSingleSetup.get_clean_model(config_fields=False, hidden_fields=True)

        assert "knowledge_files" in config_form.model_json_schema()["properties"]
        assert "knowledge_files" not in runtime_form.model_json_schema()["properties"]
        assert "attachment" in single_config.model_json_schema()["properties"]
        assert "attachment" in single_runtime.model_json_schema()["properties"]

    def test_entries_are_stored_in_the_canonical_file_format(self) -> None:
        """What is submitted is what is persisted: ``FileMetadata``, from either id spelling."""
        setup = _JsonOnlySetup(
            knowledge_files=[
                {"id": "files:1", "name": "a.json"},
                {"file_id": "files:2", "name": "b.JSONLD", "file_type": "document", "size_bytes": 2**40},
            ]
        )

        assert all(type(entry) is FileMetadata for entry in setup.knowledge_files)
        assert setup.model_dump(mode="json")["knowledge_files"] == [
            {
                "id": "files:1",
                "name": "a.json",
                "type": "FILE_TYPE_UNSPECIFIED",
                "content_type": "",
                "size_bytes": 0,
                "file_url": "",
            },
            {
                "id": "files:2",
                "name": "b.JSONLD",
                "type": "FILE_TYPE_DOCUMENT",
                "content_type": "",
                "size_bytes": 2**40,
                "file_url": "",
            },
        ]


@pytest.mark.validation
class TestEnforcement:
    """The widget's filter is a hint; the model is the gate."""

    @pytest.mark.parametrize(
        "name",
        ["a.json", "A.JSON", "graph.JsonLd", "report.v2.final.json", ".json", "dir.with.dots/x.jsonld"],
    )
    def test_declared_extension_passes_whatever_its_case_or_the_dots_before_it(self, name: str) -> None:
        setup = _JsonOnlySetup(knowledge_files=[{"id": "files:1", "name": name}])

        assert [entry.name for entry in setup.knowledge_files] == [name]

    @pytest.mark.parametrize("name", ["a.pdf", "a.json.exe", "json.txt", "a.jsonl", "a.xjson", ".env"])
    def test_only_the_last_extension_counts(self, name: str) -> None:
        """A declared extension earlier in the name, or as a prefix or suffix of the real one, is not a match."""
        with pytest.raises(ValidationError) as refusal:
            _JsonOnlySetup(knowledge_files=[{"id": "files:1", "name": name}])

        (error,) = refusal.value.errors()
        assert error["type"] == "value_error"
        assert error["msg"] == (
            f"Value error, '{name}' is not an accepted format; expected one of ['.json', '.jsonld']"
        )

    def test_one_refused_file_refuses_the_submission_and_is_the_one_named(self) -> None:
        """The offending file is the last of three: the first two passing must not validate the list."""
        with pytest.raises(ValidationError, match=r"'c\.csv' is not an accepted format") as refusal:
            _JsonOnlySetup(
                knowledge_files=[
                    {"id": "files:1", "name": "a.json"},
                    {"id": "files:2", "name": "b.jsonld"},
                    {"id": "files:3", "name": "c.csv"},
                ]
            )

        assert "a.json" not in str(refusal.value.errors()[0]["msg"])

    @pytest.mark.parametrize(
        ("file_type", "accepted"),
        [
            ("FILE_TYPE_IMAGE", True),
            ("FILE_TYPE_AUDIO", True),
            ("FILE_TYPE_UNSPECIFIED", True),
            ("FILE_TYPE_DOCUMENT", False),
            ("FILE_TYPE_OTHER", False),
        ],
    )
    def test_category_gate_refuses_resolved_categories_outside_the_declared_ones(
        self, file_type: str, accepted: bool
    ) -> None:
        """A file whose category was never resolved (``UNSPECIFIED``) is not second-guessed."""
        entry = {"id": "files:1", "name": "scan.pdf", "type": file_type}
        if accepted:
            assert _ImagesOnlySetup(knowledge_files=[entry]).knowledge_files[0].type is FileType(file_type)
            return
        with pytest.raises(ValidationError) as refusal:
            _ImagesOnlySetup(knowledge_files=[entry])

        assert refusal.value.errors()[0]["msg"] == (
            f"Value error, 'scan.pdf' is a {FileType(file_type).name} file; expected one of ['AUDIO', 'IMAGE']"
        )

    @pytest.mark.parametrize(
        ("name", "file_type", "refusal"),
        [
            ("logo.png", "FILE_TYPE_IMAGE", None),
            ("logo.png", "FILE_TYPE_UNSPECIFIED", None),
            ("logo.jpg", "FILE_TYPE_IMAGE", "is not an accepted format"),
            ("logo.png", "FILE_TYPE_DOCUMENT", "is a DOCUMENT file"),
            ("logo.jpg", "FILE_TYPE_DOCUMENT", "is not an accepted format"),
        ],
    )
    def test_extension_and_category_must_both_pass(self, name: str, file_type: str, refusal: str | None) -> None:
        entry = {"id": "files:1", "name": name, "type": file_type}
        if refusal is None:
            assert len(_PngImagesSetup(knowledge_files=[entry]).knowledge_files) == 1
            return
        with pytest.raises(ValidationError, match=refusal):
            _PngImagesSetup(knowledge_files=[entry])

    def test_anything_passes_when_nothing_is_declared(self) -> None:
        setup = _AnySetup(
            knowledge_files=[
                {"id": "files:1", "name": "a.exe", "type": "FILE_TYPE_OTHER"},
                {"id": "files:2", "name": "movie.MKV", "type": "FILE_TYPE_VIDEO"},
            ]
        )

        assert [entry.name for entry in setup.knowledge_files] == ["a.exe", "movie.MKV"]

    def test_the_accepted_formats_are_listed_sorted_whatever_the_declaration_order(self) -> None:
        """The widget filter and both refusals are read by people and compared across runs: a set's order is not.

        Six of each: an unsorted listing matches the sorted one by chance once in 720 processes.
        """
        with pytest.raises(ValidationError) as by_extension:
            _ArchiveSetup(knowledge_files=[{"id": "files:1", "name": "setup.exe"}])
        with pytest.raises(ValidationError) as by_category:
            _ArchiveSetup(knowledge_files=[{"id": "files:1", "name": "bundle.zip", "type": "FILE_TYPE_OTHER"}])

        extensions = "['.7z', '.bz2', '.gz', '.rar', '.tar', '.zip']"
        categories = "['ARCHIVE', 'AUDIO', 'CODE', 'DOCUMENT', 'IMAGE', 'VIDEO']"
        assert by_extension.value.errors()[0]["msg"] == (
            f"Value error, 'setup.exe' is not an accepted format; expected one of {extensions}"
        )
        assert by_category.value.errors()[0]["msg"] == (
            f"Value error, 'bundle.zip' is a OTHER file; expected one of {categories}"
        )
        assert _ArchiveSetup.model_json_schema()["properties"]["knowledge_files"]["ui:options"]["accept"] == [
            ".7z",
            ".bz2",
            ".gz",
            ".rar",
            ".tar",
            ".zip",
        ]

    def test_an_entry_without_id_is_refused_before_any_format_check(self) -> None:
        with pytest.raises(ValidationError) as refusal:
            _AnySetup(knowledge_files=[{"name": "a.json"}])

        assert refusal.value.errors()[0]["type"] == "missing"


@pytest.mark.edge_case
class TestPartialSubmissions:
    """A setup form may submit little more than an id: the format is judged once the name is known."""

    @pytest.mark.parametrize(
        "entry", [{"id": "files:1"}, {"id": "files:1", "name": ""}, {"id": "files:1", "name": "README"}]
    )
    def test_a_name_without_extension_is_not_judged_on_extension(self, entry: dict[str, Any]) -> None:
        assert len(_JsonOnlySetup(knowledge_files=[entry]).knowledge_files) == 1
        assert len(_PngImagesSetup(knowledge_files=[entry]).knowledge_files) == 1

    def test_a_nameless_entry_is_still_judged_on_its_resolved_category(self) -> None:
        with pytest.raises(ValidationError, match="'' is a ARCHIVE file"):
            _ImagesOnlySetup(knowledge_files=[{"id": "files:1", "type": "FILE_TYPE_ARCHIVE"}])

    def test_an_empty_selection_is_valid(self) -> None:
        assert _JsonOnlySetup().knowledge_files == []
        assert _JsonOnlySetup(knowledge_files=[]).knowledge_files == []


@pytest.mark.property
class TestExtensionMatchingProperty:
    """For any file name, the gate depends on the text after the last dot only, case folded."""

    stems = st.text(alphabet=st.characters(blacklist_categories=("Cs",), blacklist_characters="\x00"), max_size=24)
    suffixes = st.text(alphabet=st.characters(whitelist_categories=("Ll", "Lu", "Nd")), min_size=1, max_size=8)

    @settings(deadline=None)
    @given(stem=stems, extension=st.sampled_from(["json", "jsonld"]), upper=st.booleans())
    def test_any_stem_with_a_declared_extension_is_accepted(self, stem: str, extension: str, upper: bool) -> None:
        name = f"{stem}.{extension.upper() if upper else extension}"

        assert _JsonOnlySetup(knowledge_files=[{"id": "files:1", "name": name}]).knowledge_files[0].name == name

    @settings(deadline=None)
    @given(stem=stems, extension=suffixes)
    def test_any_other_extension_is_refused(self, stem: str, extension: str) -> None:
        name = f"{stem}.{extension}"
        declared = extension.lower() in {"json", "jsonld"}
        if declared:
            assert len(_JsonOnlySetup(knowledge_files=[{"id": "files:1", "name": name}]).knowledge_files) == 1
            return
        with pytest.raises(ValidationError, match="is not an accepted format"):
            _JsonOnlySetup(knowledge_files=[{"id": "files:1", "name": name}])
