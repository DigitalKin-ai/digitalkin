"""The canonical file models: ``FileType``, ``FileMetadata``, ``FileUploadMetadata``, ``UploadFileData``.

Expected values are written out (wire numbers, wire names, dumped keys) so a change on either side
of the protocol shows up here instead of being compared with itself. How the two filesystem
backends carry these models is in ``test_filesystem_backend_parity.py``.
"""

import tempfile
from pathlib import Path
from typing import Any

import pytest
from agentic_mesh_protocol.filesystem.v1 import filesystem_enums_pb2
from pydantic import ValidationError

from digitalkin.models.services.filesystem import FileMetadata, FileType, FileUploadMetadata
from digitalkin.services.filesystem import DefaultFilesystem, UploadFileData

pytestmark = [pytest.mark.comp_services]


@pytest.mark.validation
class TestFileTypeCoercion:
    """``FileType`` accepts every spelling in circulation and rejects everything else."""

    @pytest.mark.parametrize(
        ("spelling", "member"),
        [
            ("IMAGE", FileType.IMAGE),
            ("image", FileType.IMAGE),
            (" Image ", FileType.IMAGE),
            ("FILE_TYPE_IMAGE", FileType.IMAGE),
            ("file_type_image", FileType.IMAGE),
            ("File_Type_Code", FileType.CODE),
            ("\tother\n", FileType.OTHER),
            ("archive", FileType.ARCHIVE),
            ("", FileType.UNSPECIFIED),
            ("   ", FileType.UNSPECIFIED),
            ("FILE_TYPE_", FileType.UNSPECIFIED),
            ("unspecified", FileType.UNSPECIFIED),
        ],
    )
    def test_a_known_spelling_resolves_to_its_member(self, spelling: str, member: FileType) -> None:
        assert FileType(spelling) is member
        # The same coercion applies where a model field is typed with the enum.
        assert FileMetadata(id="files:1", type=spelling).type is member

    @pytest.mark.parametrize(
        "value",
        ["NOT_A_TYPE", "IMAGES", "IMAG", "FILE_TYPE_FILE_TYPE_IMAGE", "IMAGE/PNG", "image png", 2, None, b"IMAGE"],
    )
    def test_anything_else_is_an_error_not_a_silent_unspecified(self, value: Any) -> None:
        with pytest.raises(ValueError, match="is not a valid FileType"):
            FileType(value)
        with pytest.raises(ValidationError):
            FileMetadata(id="files:1", type=value)


@pytest.mark.contract
class TestFileTypeMirrorsTheProtocol:
    """The SDK enum mirrors the protocol's ``FileType`` by value; both sides are spelled out."""

    def test_the_protocol_enum_has_exactly_these_numbers(self) -> None:
        assert {
            name: value.number for name, value in filesystem_enums_pb2.FileType.DESCRIPTOR.values_by_name.items()
        } == {
            "FILE_TYPE_UNSPECIFIED": 0,
            "DOCUMENT": 1,
            "IMAGE": 2,
            "VIDEO": 3,
            "AUDIO": 4,
            "ARCHIVE": 5,
            "CODE": 6,
            "OTHER": 7,
        }

    def test_the_sdk_enum_has_exactly_these_members_and_wire_names(self) -> None:
        assert {member.name: member.value for member in FileType} == {
            "UNSPECIFIED": "FILE_TYPE_UNSPECIFIED",
            "DOCUMENT": "FILE_TYPE_DOCUMENT",
            "IMAGE": "FILE_TYPE_IMAGE",
            "VIDEO": "FILE_TYPE_VIDEO",
            "AUDIO": "FILE_TYPE_AUDIO",
            "ARCHIVE": "FILE_TYPE_ARCHIVE",
            "CODE": "FILE_TYPE_CODE",
            "OTHER": "FILE_TYPE_OTHER",
        }


@pytest.mark.unit
class TestFileTypeFromContentType:
    """MIME classification: exact types first, then families, parameters and case ignored."""

    @pytest.mark.parametrize(
        ("content_type", "expected"),
        [
            ("application/pdf", FileType.DOCUMENT),
            ("application/pdf; charset=utf-8", FileType.DOCUMENT),
            (" text/plain ; q=1", FileType.DOCUMENT),
            ("text/csv", FileType.DOCUMENT),
            ("text/html", FileType.DOCUMENT),
            ("application/json", FileType.DOCUMENT),
            ("application/xml", FileType.DOCUMENT),
            ("application/vnd.openxmlformats-officedocument.wordprocessingml.document", FileType.DOCUMENT),
            ("application/vnd.openxmlformats-officedocument.spreadsheetml.sheet", FileType.DOCUMENT),
            ("application/vnd.oasis.opendocument.text", FileType.DOCUMENT),
            ("image/png", FileType.IMAGE),
            ("IMAGE/PNG", FileType.IMAGE),
            ("image/jpeg; charset=utf-8", FileType.IMAGE),
            ("image/svg+xml", FileType.IMAGE),
            ("audio/mpeg", FileType.AUDIO),
            ("video/mp4", FileType.VIDEO),
            ("application/zip", FileType.ARCHIVE),
            ("application/gzip", FileType.ARCHIVE),
            ("application/x-tar", FileType.ARCHIVE),
            # Exact code types win over the text/ family they belong to.
            ("text/x-python", FileType.CODE),
            ("TEXT/X-PYTHON; charset=utf-8", FileType.CODE),
            ("text/javascript", FileType.CODE),
            ("application/javascript", FileType.CODE),
            ("application/x-sh", FileType.CODE),
            # Only the part before the first ';' is classified.
            ("application/json;image/png", FileType.DOCUMENT),
            ("application/octet-stream", FileType.OTHER),
            ("application/weird", FileType.OTHER),
            ("multipart/form-data", FileType.OTHER),
            ("image", FileType.OTHER),
            ("", FileType.OTHER),
            (";charset=utf-8", FileType.OTHER),
        ],
    )
    def test_a_mime_type_maps_to_one_category(self, content_type: str, expected: FileType) -> None:
        assert FileType.from_content_type(content_type) is expected


@pytest.mark.contract
class TestCanonicalShape:
    """The serialized file format is fixed, and a filesystem record carries it."""

    def test_a_file_dumps_exactly_the_agreed_keys(self) -> None:
        dumped = FileMetadata(
            id="files:01m1",
            name="rapport.pdf",
            type=FileType.DOCUMENT,
            content_type="application/pdf",
            size_bytes=21923,
            file_url="https://example.test/v1/files/files:01m1",
        ).model_dump(mode="json")

        assert dumped == {
            "id": "files:01m1",
            "name": "rapport.pdf",
            "type": "FILE_TYPE_DOCUMENT",
            "content_type": "application/pdf",
            "size_bytes": 21923,
            "file_url": "https://example.test/v1/files/files:01m1",
        }
        assert FileMetadata.model_validate(dumped).model_dump(mode="json") == dumped

    @pytest.mark.regression
    def test_rows_written_with_the_former_field_names_still_validate(self) -> None:
        parsed = FileMetadata.model_validate({"file_id": "files:9", "name": "a.mp3", "file_type": "audio"})

        assert parsed.model_dump(mode="json") == {
            "id": "files:9",
            "name": "a.mp3",
            "type": "FILE_TYPE_AUDIO",
            "content_type": "",
            "size_bytes": 0,
            "file_url": "",
        }

    @pytest.mark.regression
    def test_the_current_names_win_over_the_former_ones(self) -> None:
        parsed = FileMetadata.model_validate({
            "file_id": "files:old",
            "id": "files:new",
            "file_type": "IMAGE",
            "type": "CODE",
        })

        assert (parsed.id, parsed.type) == ("files:new", FileType.CODE)

    def test_a_file_without_an_id_is_refused(self) -> None:
        with pytest.raises(ValidationError, match="id"):
            FileMetadata.model_validate({"name": "a.txt", "type": "DOCUMENT"})

    async def test_a_record_read_from_a_filesystem_validates_as_the_canonical_file(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(tempfile, "tempdir", str(tmp_path))
        filesystem = DefaultFilesystem("missions:m1", "setups:s1", "setup_versions:sv1")
        records, _uploaded, _failed = await filesystem.upload_files([
            UploadFileData(content=b"decoy", name="decoy.txt", type=FileType.DOCUMENT),
            UploadFileData(content=b"\x89PNG", name="a.png", type=FileType.IMAGE, content_type="image/png"),
        ])

        canonical = FileMetadata.model_validate(records[1].model_dump(mode="json", exclude={"content"}))

        assert canonical.model_dump(mode="json") == {
            "id": records[1].id,
            "name": "a.png",
            "type": "FILE_TYPE_IMAGE",
            "content_type": "image/png",
            "size_bytes": 4,
            "file_url": records[1].file_url,
        }


@pytest.mark.validation
class TestUploadMetadata:
    """The default metadata schema types its reserved keys and adds nothing to the payload."""

    def test_validating_keeps_only_the_keys_the_caller_set(self) -> None:
        validated = FileUploadMetadata.model_validate({"free_key": {"nested": [1, 2]}, "filename": "orig.pdf"})

        assert validated.model_dump(mode="json", exclude_unset=True) == {
            "free_key": {"nested": [1, 2]},
            "filename": "orig.pdf",
        }
        assert FileUploadMetadata.model_validate({}).model_dump(mode="json", exclude_unset=True) == {}

    def test_reserved_keys_are_typed(self) -> None:
        assert FileUploadMetadata.model_validate({"sdk_created": "yes"}).sdk_created is True
        with pytest.raises(ValidationError, match="source_url"):
            FileUploadMetadata.model_validate({"source_url": 123})
        with pytest.raises(ValidationError, match="sdk_created"):
            FileUploadMetadata.model_validate({"sdk_created": "perhaps"})

    def test_an_upload_keeps_a_mapping_or_no_metadata_as_given(self) -> None:
        given = {"sdk_created": True, "free_key": 1}

        assert UploadFileData(content=b"x", name="a.pdf", type="document", metadata=given).metadata == given
        assert UploadFileData(content=b"x", name="a.pdf", type=FileType.DOCUMENT).metadata is None
        assert UploadFileData(content=b"x", name="a.pdf", type="FILE_TYPE_CODE").type is FileType.CODE

    def test_an_upload_given_a_model_keeps_only_the_keys_the_caller_set(self) -> None:
        upload = UploadFileData(
            content=b"x", name="a.pdf", type=FileType.DOCUMENT, metadata=FileUploadMetadata(sdk_created=True)
        )

        assert upload.metadata == {"sdk_created": True}
