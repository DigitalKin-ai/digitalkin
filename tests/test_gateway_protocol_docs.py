"""The ``stream.*`` sentinel namespace: ``docs/gateway_protocol.md`` against the models and the one frame parser.

Contract (``docs/gateway_protocol.md``, "The ``stream.*`` sentinel namespace"): the sentinel table names each
protocol's model and fields; "Gateway-built sentinels carry only the listed fields"; "A module failure frame has no
``root``: ``{code, message, short_description, retryable}``"; "``StreamFrame.classify(dict | Struct)`` is the one
parser every SDK reader uses"; "A code the reader does not know is kept as a string, never dropped"; "A frame
without ``fatal`` is read as non-fatal". ``StreamFrame.classify``: "A sentinel or failure that does not validate (a
code from a newer peer) is logged and built unvalidated (a missing required field set to ``""``), so it is never
mistaken for a domain frame", and domain frames "come back as given".

The parser reads what a peer (the gateway, another SDK version, a module) wrote, so it is fed peer frames, in both
forms it accepts: the ``MessageToDict`` dict and the wire ``Struct``.
"""

from __future__ import annotations

import ast
import re
from pathlib import Path
from typing import Any

import pytest
from google.protobuf import json_format, struct_pb2

from digitalkin.community.agno.models import AgUiStreamInput
from digitalkin.models.grpc_servers.stream_error_codes import StreamErrorCode
from digitalkin.models.module.base_types import DataModel
from digitalkin.models.module.module import ModuleCodeModel
from digitalkin.models.module.utility import (
    EndOfStreamOutput,
    StreamCancelledOutput,
    StreamErrorOutput,
    StreamFrame,
    StreamInitHandshake,
    StreamResumeHandshake,
    StreamStartOutput,
    UtilityProtocol,
)

pytestmark = [pytest.mark.comp_models]


class Docs:
    """Tables and code blocks of the protocol documents."""

    @staticmethod
    def read(name: str) -> str:
        return (Path(__file__).resolve().parents[1] / "docs" / name).read_text(encoding="utf-8")

    @staticmethod
    def table_rows(doc: str, header: str) -> list[list[str]]:
        lines = doc[doc.index(header) :].splitlines()[2:]
        rows = []
        for line in lines:
            if not line.startswith("|"):
                break
            rows.append([cell.strip() for cell in line.strip("|").split("|")])
        return rows

    @staticmethod
    def sentinel_rows() -> dict[str, tuple[str, set[str]]]:
        """``{protocol: (model name, documented fields)}`` of the sentinel table.

        Returns:
            One entry per row.
        """
        rows = Docs.table_rows(Docs.read("gateway_protocol.md"), "| `protocol` | Model | Fields | Meaning |")
        return {
            protocol.strip("`"): (
                model.strip("`"),
                set() if fields == "—" else {f.strip() for f in fields.strip("`").split(",")},
            )
            for protocol, model, fields, _ in rows
        }

    @staticmethod
    def emitted() -> set[str]:
        return {p for p in UtilityProtocol.protocols() if p.startswith("stream.")}


class Frames:
    """Both input forms of one frame, and what ``classify`` made of each."""

    @staticmethod
    def both(frame: dict[str, Any]) -> tuple[Any, Any]:
        wire = struct_pb2.Struct()
        wire.update(frame)
        return StreamFrame.classify(frame), StreamFrame.classify(wire)

    @staticmethod
    def fields(parsed: Any) -> dict[str, Any]:
        """The parsed model's fields without the reader-side ``created_at``, enum codes as their string.

        Returns:
            The comparable field dict.
        """
        dumped = {name: value for name, value in parsed if name != "created_at"}
        return {name: value.value if isinstance(value, StreamErrorCode) else value for name, value in dumped.items()}


@pytest.mark.parity
class TestSentinelTable:
    """The document's tables are the models the SDK emits and parses."""

    def test_sentinel_table_names_each_protocol_with_its_model_and_fields(self) -> None:
        rows = Docs.sentinel_rows()
        models = {sub.__name__: sub for sub in UtilityProtocol.__subclasses__()}

        assert set(rows) == Docs.emitted()
        assert {
            protocol: (
                models[model].model_fields["protocol"].default,
                set(models[model].model_fields) - {"protocol", "created_at"},
            )
            for protocol, (model, _) in rows.items()
        } == {protocol: (protocol, fields) for protocol, (_, fields) in rows.items()}

    def test_parser_maps_each_documented_protocol_to_its_documented_model(self) -> None:
        rows = Docs.sentinel_rows()
        required = {
            "task_id": "t",
            "mission_id": "missions:m",
            "setup_id": "setups:s",
            "code": "NOT_FOUND",
            "message": "m",
        }

        parsed = {
            protocol: [type(result).__name__ for result in Frames.both({"root": {"protocol": protocol, **required}})]
            for protocol in rows
        }

        assert parsed == {protocol: [model, model] for protocol, (model, _) in rows.items()}

    @pytest.mark.parametrize(
        "sentinel",
        [
            StreamStartOutput(task_id="t-1", mission_id="missions:m", setup_id="setups:s", started_at="2026-01-01"),
            EndOfStreamOutput(),
            StreamErrorOutput(code=StreamErrorCode.REDIS_UNAVAILABLE, message="redis unavailable", fatal=True),
            StreamInitHandshake(),
            StreamResumeHandshake(),
        ],
        ids=lambda sentinel: sentinel.protocol,
    )
    def test_gateway_built_sentinel_carries_only_the_listed_fields(self, sentinel: UtilityProtocol) -> None:
        documented = Docs.sentinel_rows()[sentinel.protocol][1]

        wire = json_format.MessageToDict(sentinel.to_struct())

        parsed = StreamFrame.classify(sentinel.to_struct())

        assert set(wire) == {"root"}
        assert set(wire["root"]) == {"protocol", *documented}
        assert (type(parsed), Frames.fields(parsed)) == (type(sentinel), Frames.fields(sentinel))

    def test_documented_stream_error_codes_are_codes_the_sdk_knows(self) -> None:
        doc = Docs.read("gateway_protocol.md")
        line = next(line for line in doc.splitlines() if line.startswith("`stream.error` `code` values come from"))
        documented = re.findall(r"`([A-Z_]{4,})`", line.split(":", 1)[1])

        assert len(documented) >= 7
        assert [code for code in documented if code not in StreamErrorCode.__members__] == []

    def test_failure_frame_fields_are_documented(self) -> None:
        doc = Docs.read("gateway_protocol.md")
        line = next(line for line in doc.splitlines() if "`ModuleCodeModel`" in line)
        fields = re.search(r"`\{([^}]*)\}`", line)

        assert fields is not None
        assert {f.strip() for f in fields.group(1).split(",")} == set(ModuleCodeModel.model_fields)

    def test_agui_sentinel_table_lists_the_emitted_protocols(self) -> None:
        rows = Docs.table_rows(Docs.read("agui_events.md"), "| Protocol | Meaning | Front usage |")

        assert {row[0].strip("`") for row in rows} == Docs.emitted()


@pytest.mark.wire
class TestClassifyPeerFrames:
    """What a peer writes is parsed the same from a dict and from a ``Struct``, and never silently reinterpreted."""

    @pytest.mark.parametrize(
        ("frame", "model", "fields"),
        [
            pytest.param(
                {"root": {"protocol": "stream.error", "code": "QUOTA_EXHAUSTED_V2", "message": "over", "fatal": True}},
                StreamErrorOutput,
                {"protocol": "stream.error", "code": "QUOTA_EXHAUSTED_V2", "message": "over", "fatal": True},
                id="error-code-from-a-newer-peer-kept-as-string",
            ),
            pytest.param(
                {"root": {"protocol": "stream.error", "code": "NOT_FOUND", "message": "gone"}},
                StreamErrorOutput,
                {"protocol": "stream.error", "code": "NOT_FOUND", "message": "gone", "fatal": False},
                id="error-without-fatal-is-a-diagnostic",
            ),
            pytest.param(
                {"root": {"protocol": "stream.error", "code": "NOT_FOUND", "fatal": True}},
                StreamErrorOutput,
                {"protocol": "stream.error", "code": "NOT_FOUND", "message": "", "fatal": True},
                id="error-without-message",
            ),
            pytest.param(
                {"root": {"protocol": "stream.error", "message": "old peer", "fatal": True}},
                StreamErrorOutput,
                {"protocol": "stream.error", "code": "", "message": "old peer", "fatal": True},
                id="error-without-code",
            ),
            pytest.param(
                {
                    "root": {
                        "protocol": "stream.start",
                        "task_id": "t-9",
                        "mission_id": "missions:m",
                        "setup_id": "setups:s",
                        "started_at": "2026-12-01T10:00:00+00:00",
                        "seq": 4,
                    },
                    "annotations": {"from": "newer gateway"},
                },
                StreamStartOutput,
                {
                    "protocol": "stream.start",
                    "task_id": "t-9",
                    "mission_id": "missions:m",
                    "setup_id": "setups:s",
                    "started_at": "2026-12-01T10:00:00+00:00",
                },
                id="start-with-fields-a-newer-gateway-added",
            ),
            pytest.param(
                {"root": {"protocol": "stream.cancelled", "reason": "shutdown", "created_at": "t0"}, "annotations": {}},
                StreamCancelledOutput,
                {"protocol": "stream.cancelled", "reason": "shutdown"},
                id="module-emitted-cancel-with-created-at-and-annotations",
            ),
            pytest.param(
                {"root": {"protocol": "stream.end"}, "code": "MODULE_FAILED"},
                EndOfStreamOutput,
                {"protocol": "stream.end"},
                id="sentinel-root-wins-over-a-sibling-code",
            ),
            pytest.param(
                {"code": "MODULE_FAILED", "message": "OSError: disk full", "retryable": False, "trace": "x"},
                ModuleCodeModel,
                {
                    "code": "MODULE_FAILED",
                    "message": "OSError: disk full",
                    "short_description": None,
                    "retryable": False,
                },
                id="failure-frame-with-an-extra-field",
            ),
            pytest.param(
                {"code": "QUOTA", "short_description": "Module execution failed"},
                ModuleCodeModel,
                {"code": "QUOTA", "message": None, "short_description": "Module execution failed", "retryable": None},
                id="failure-frame-with-a-module-own-code",
            ),
        ],
    )
    def test_sentinel_and_failure_frames(self, frame: dict[str, Any], model: type, fields: dict[str, Any]) -> None:
        from_dict, from_struct = Frames.both(frame)

        assert (type(from_dict), type(from_struct)) == (model, model)
        assert Frames.fields(from_dict) == Frames.fields(from_struct) == fields

    @pytest.mark.parametrize(
        "frame",
        [
            pytest.param({"root": {"protocol": "text_chunk", "text": "stream.end"}}, id="domain-frame"),
            pytest.param({"root": {"protocol": "agui_run_error", "code": "MODULE_FAILED"}}, id="agui-frame-with-code"),
            pytest.param({"code": 5, "message": "numeric code"}, id="failure-with-a-non-string-code"),
            pytest.param({"root": "stream.end"}, id="root-that-is-not-an-object"),
            pytest.param({"root": {"text": "no protocol"}}, id="root-without-protocol"),
            pytest.param({}, id="empty"),
        ],
    )
    def test_any_other_frame_comes_back_as_given(self, frame: dict[str, Any]) -> None:
        wire = struct_pb2.Struct()
        wire.update(frame)

        assert StreamFrame.classify(frame) is frame
        assert StreamFrame.classify(wire) is wire

    @pytest.mark.parametrize(
        ("frame", "text"),
        [
            (
                {"root": {"protocol": "stream.error", "code": "QUOTA_V2", "message": "over", "fatal": True}},
                "[QUOTA_V2] over",
            ),
            (
                {"root": {"protocol": "stream.error", "code": "REDIS_UNAVAILABLE", "fatal": True}},
                "[REDIS_UNAVAILABLE] No successful response received from module",
            ),
            ({"root": {"protocol": "stream.error", "message": "old peer", "fatal": True}}, "old peer"),
            ({"root": {"protocol": "stream.cancelled", "reason": "timeout"}}, "[CANCELLED] timeout"),
            ({"root": {"protocol": "stream.cancelled", "reason": ""}}, "[CANCELLED] cancelled"),
            (
                {"code": "MODULE_FAILED", "message": "boom", "retryable": True},
                "[MODULE_FAILED] boom Retrying may succeed.",
            ),
            (
                {"code": "MODULE_FAILED", "message": "boom", "retryable": False},
                "[MODULE_FAILED] boom Retrying the same call fails again.",
            ),
            (
                {"code": "MODULE_FAILED", "short_description": "Module execution failed"},
                "[MODULE_FAILED] Module execution failed",
            ),
            ({"code": "MODULE_FAILED"}, "[MODULE_FAILED] module failed"),
        ],
    )
    def test_failure_text_an_agent_reads_for_a_peer_frame(self, frame: dict[str, Any], text: str) -> None:
        from_dict, from_struct = Frames.both(frame)

        assert (from_dict.failure_text(), from_struct.failure_text()) == (text, text)


@pytest.mark.contract
class TestConsumerSkeleton:
    """The query the document tells a consumer to send is an input the SDK accepts as written."""

    def test_consumer_skeleton_query_is_a_valid_input(self) -> None:
        doc = Docs.read("gateway_protocol.md")
        section = doc[doc.index("### Consumer-side skeleton (Python)") :]
        start = section.index("```python") + len("```python")
        code = section[start : section.index("```", start)]
        query = next(
            ast.literal_eval(node.args[0])
            for node in ast.walk(ast.parse(code))
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr == "update"
        )
        wire = struct_pb2.Struct()
        wire.update(query)

        parsed = DataModel[AgUiStreamInput].model_validate(json_format.MessageToDict(wire))

        dumped = parsed.model_dump(mode="json", exclude_none=True)["root"]
        assert {key: dumped[key] for key in query["root"]} == query["root"]
