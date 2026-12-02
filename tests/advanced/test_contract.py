"""The gateway wire contract: ``docs/gateway_protocol.md`` against the installed protocol package and the SDK.

Three parties must agree: the document consumers code against, the generated ``agentic_mesh_protocol`` stubs
and the SDK's ``GatewayServicer``. Each test reads at least two of them; none compares a stub with itself.
"""

from __future__ import annotations

import inspect
import re
from pathlib import Path
from typing import Any

import protovalidate
import pytest
from agentic_mesh_protocol.gateway.v1 import (
    gateway_dto_pb2,
    gateway_enums_pb2,
    gateway_messages_pb2,
    gateway_service_pb2,
)
from google.protobuf.descriptor import FieldDescriptor

from digitalkin.grpc_servers.gateway_servicer import GatewayServicer

pytestmark = [pytest.mark.comp_gateway, pytest.mark.contract, pytest.mark.timeout(10)]


class Protocol:
    """The two sources of the wire contract, in comparable form."""

    @staticmethod
    def doc() -> str:
        return (Path(__file__).resolve().parents[2] / "docs" / "gateway_protocol.md").read_text()

    @staticmethod
    def fenced_block(opening: str) -> str:
        """Body of the fenced block of the document that starts with ``opening``.

        Returns:
            The block's text, from ``opening`` to the closing fence.
        """
        doc = Protocol.doc()
        start = doc.index(opening)
        return doc[start : doc.index("```", start)]

    @staticmethod
    def fields(message: Any) -> dict[str, tuple[int, str, str | None]]:
        """``{field: (number, type, oneof)}`` of a generated message.

        Returns:
            The field table read from the message descriptor.
        """
        kinds = {
            FieldDescriptor.TYPE_STRING: "string",
            FieldDescriptor.TYPE_BOOL: "bool",
            FieldDescriptor.TYPE_UINT64: "uint64",
        }
        table = {}
        for field in message.DESCRIPTOR.fields:
            if field.message_type is not None:
                kind = field.message_type.full_name.removeprefix("agentic_mesh_protocol.gateway.v1.")
            elif field.enum_type is not None:
                kind = field.enum_type.name
            else:
                kind = kinds[field.type]
            table[field.name] = (field.number, kind, field.containing_oneof.name if field.containing_oneof else None)
        return table

    @staticmethod
    def violations(message: Any) -> list[tuple[str, str]]:
        """``(field path, rule)`` of every ``buf.validate`` rule the message breaks, as the server reports them.

        Returns:
            The violations, empty for a valid message.
        """
        try:
            protovalidate.validate(message)
        except protovalidate.ValidationError as error:
            return [
                (
                    ".".join(element.field_name for element in (v.proto.field.elements if v.proto.field else ())),
                    v.proto.rule_id,
                )
                for v in error.violations
            ]
        return []


@pytest.mark.contract
@pytest.mark.parity
class TestServiceSurface:
    """The RPCs of the document are the RPCs of the package, and the SDK serves each with the right shape."""

    def test_documented_service_block_is_the_generated_service(self) -> None:
        documented = {
            name: (request, response, bool(client_stream), bool(server_stream))
            for name, client_stream, request, server_stream, response in re.findall(
                r"rpc (\w+)\((stream )?(\w+)\) returns \((stream )?(\w+)\);",
                Protocol.fenced_block("service GatewayService {"),
            )
        }
        service = gateway_service_pb2.DESCRIPTOR.services_by_name["GatewayService"]
        generated = {
            m.name: (m.input_type.name, m.output_type.name, m.client_streaming, m.server_streaming)
            for m in service.methods
        }

        assert documented == generated
        assert generated == {
            "AssociateTask": ("AssociateTaskRequest", "AssociateTaskResponse", False, False),
            "StartStream": ("StartStreamRequest", "StartStreamResponse", False, False),
            "Stream": ("StreamRequest", "StreamResponse", True, True),
            "SendSignal": ("SendSignalRequest", "SendSignalResponse", False, False),
        }

    def test_sdk_servicer_serves_every_rpc_with_the_streaming_shape_of_its_descriptor(self) -> None:
        service = gateway_service_pb2.DESCRIPTOR.services_by_name["GatewayService"]
        handlers = vars(GatewayServicer)

        shapes = {
            method.name: (
                "stream" if inspect.isasyncgenfunction(handlers[method.name]) else "unary",
                inspect.iscoroutinefunction(handlers[method.name]),
            )
            for method in service.methods
        }

        assert shapes == {
            "AssociateTask": ("unary", True),
            "StartStream": ("unary", True),
            "Stream": ("stream", False),
            "SendSignal": ("unary", True),
        }

    def test_package_ships_no_message_or_enum_the_document_does_not_describe(self) -> None:
        doc = Protocol.doc()
        shipped = {
            *gateway_messages_pb2.DESCRIPTOR.message_types_by_name,
            *gateway_dto_pb2.DESCRIPTOR.message_types_by_name,
            *gateway_enums_pb2.DESCRIPTOR.enum_types_by_name,
        }

        assert shipped == {
            "StreamRequest",
            "StreamResponse",
            "CancelSignal",
            "InvalidateSignal",
            "AssociateTaskRequest",
            "AssociateTaskResponse",
            "StartStreamRequest",
            "StartStreamResponse",
            "SendSignalRequest",
            "SendSignalResponse",
            "CacheScope",
        }
        assert sorted(name for name in shipped if f"`{name}`" not in doc and f"{name})" not in doc) == []


@pytest.mark.contract
@pytest.mark.wire
class TestMessageShapes:
    """Field numbers and types are what a consumer compiled against the document sends and reads."""

    def test_stream_frames_match_the_documented_shapes_and_differ_only_by_the_name_of_field_one(self) -> None:
        doc = Protocol.doc()
        request = Protocol.fields(gateway_messages_pb2.StreamRequest)
        response = Protocol.fields(gateway_messages_pb2.StreamResponse)

        assert "{ uint64 from_seq, string task_id, google.protobuf.Struct data }" in doc
        assert "{ uint64 seq, string task_id, google.protobuf.Struct data }" in doc
        assert request == {
            "from_seq": (1, "uint64", None),
            "task_id": (2, "string", None),
            "data": (3, "google.protobuf.Struct", None),
        }
        assert response == {"seq": request["from_seq"], "task_id": request["task_id"], "data": request["data"]}

    def test_unary_messages(self) -> None:
        tables = {
            message.DESCRIPTOR.name: Protocol.fields(message)
            for message in (
                gateway_dto_pb2.StartStreamRequest,
                gateway_dto_pb2.StartStreamResponse,
                gateway_dto_pb2.AssociateTaskRequest,
                gateway_dto_pb2.AssociateTaskResponse,
                gateway_dto_pb2.SendSignalRequest,
                gateway_dto_pb2.SendSignalResponse,
                gateway_messages_pb2.CancelSignal,
                gateway_messages_pb2.InvalidateSignal,
            )
        }

        assert tables == {
            "StartStreamRequest": {
                "task_id": (1, "string", None),
                "setup_id": (2, "string", None),
                "mission_id": (3, "string", None),
            },
            "StartStreamResponse": {"accepted": (1, "bool", None), "task_id": (2, "string", None)},
            "AssociateTaskRequest": {"parent_task_id": (1, "string", None)},
            "AssociateTaskResponse": {"task_id": (1, "string", None), "parent_task_id": (2, "string", None)},
            "SendSignalRequest": {
                "cancel": (1, "CancelSignal", "signal"),
                "invalidate": (2, "InvalidateSignal", "signal"),
            },
            "SendSignalResponse": {"success": (1, "bool", None), "task_id": (2, "string", None)},
            "CancelSignal": {"task_id": (1, "string", None)},
            "InvalidateSignal": {"scope": (1, "CacheScope", None)},
        }

    def test_documented_start_stream_fields_are_the_request_fields(self) -> None:
        doc = Protocol.doc()
        section = doc[doc.index("### `StartStream`") : doc.index("### `Stream`")]
        documented = dict(re.findall(r"^\| `(\w+)` \| `(\w+)` \|", section, flags=re.MULTILINE))

        assert documented == {
            name: kind for name, (_, kind, _) in Protocol.fields(gateway_dto_pb2.StartStreamRequest).items()
        }

    def test_documented_cache_scope_enum_is_the_generated_enum(self) -> None:
        documented = {
            name: int(number)
            for name, number in re.findall(
                r"^\s*(\w+)\s*=\s*(\d+);", Protocol.fenced_block("enum CacheScope {"), re.MULTILINE
            )
        }

        assert documented == {value.name: value.number for value in gateway_enums_pb2.CacheScope.DESCRIPTOR.values}
        assert documented == {
            "CACHE_SCOPE_UNSPECIFIED": 0,
            "ALL": 1,
            "CHANNELS": 2,
            "MODELS": 3,
            "SETUP": 4,
            "TOOLS": 5,
            "SHARED": 6,
        }


@pytest.mark.contract
@pytest.mark.validation
class TestRequestRules:
    """The ``buf.validate`` rules the document states, as the server evaluates them on a unary request."""

    @pytest.mark.parametrize(
        ("fields", "violations"),
        [
            ({"task_id": "9f1c-task_1.a:b", "setup_id": "setups:s", "mission_id": "missions:m"}, []),
            ({}, [("task_id", "required"), ("setup_id", "required"), ("mission_id", "required")]),
            ({"task_id": "t", "setup_id": "x-setups:s", "mission_id": "missions:m"}, [("setup_id", "string.prefix")]),
            ({"task_id": "t", "setup_id": "Setups:s1", "mission_id": "missions:m"}, [("setup_id", "string.prefix")]),
            ({"task_id": "t", "setup_id": "setups:", "mission_id": "missions:m"}, [("setup_id", "string.min_len")]),
            (
                {"task_id": "t", "setup_id": "setups:s", "mission_id": "setups:m12345"},
                [("mission_id", "string.prefix")],
            ),
            (
                {"task_id": "t", "setup_id": "missions:m", "mission_id": "missions:m"},
                [("setup_id", "string.prefix")],
            ),
            (
                {"task_id": "has space", "setup_id": "setups:s", "mission_id": "missions:m"},
                [("task_id", "string.pattern")],
            ),
            (
                {"task_id": "t" * 257, "setup_id": "setups:s", "mission_id": "missions:m"},
                [("task_id", "string.max_len")],
            ),
            ({"task_id": "t" * 256, "setup_id": "setups:s", "mission_id": "missions:m"}, []),
        ],
        ids=[
            "valid",
            "empty",
            "setup-prefix-not-at-start",
            "setup-prefix-wrong-case",
            "setup-prefix-alone",
            "mission-with-setup-prefix",
            "setup-with-mission-prefix",
            "task-id-with-space",
            "task-id-257-chars",
            "task-id-256-chars",
        ],
    )
    def test_start_stream_ids(self, fields: dict[str, str], violations: list[tuple[str, str]]) -> None:
        assert Protocol.violations(gateway_dto_pb2.StartStreamRequest(**fields)) == violations

    @pytest.mark.parametrize(
        ("request_message", "violations"),
        [
            (gateway_dto_pb2.SendSignalRequest(), [("signal", "required")]),
            (
                gateway_dto_pb2.SendSignalRequest(cancel=gateway_messages_pb2.CancelSignal()),
                [("cancel.task_id", "required")],
            ),
            (gateway_dto_pb2.SendSignalRequest(cancel=gateway_messages_pb2.CancelSignal(task_id="t-1")), []),
            (
                gateway_dto_pb2.SendSignalRequest(invalidate=gateway_messages_pb2.InvalidateSignal()),
                [("invalidate.scope", "required")],
            ),
            (
                gateway_dto_pb2.SendSignalRequest(invalidate=gateway_messages_pb2.InvalidateSignal(scope=7)),
                [("invalidate.scope", "enum.defined_only")],
            ),
            (
                gateway_dto_pb2.SendSignalRequest(
                    invalidate=gateway_messages_pb2.InvalidateSignal(scope=gateway_enums_pb2.SHARED)
                ),
                [],
            ),
        ],
        ids=["no-signal", "cancel-without-task", "cancel", "scope-unspecified", "scope-undefined", "scope-shared"],
    )
    def test_send_signal_holds_exactly_one_usable_signal(
        self, request_message: Any, violations: list[tuple[str, str]]
    ) -> None:
        assert Protocol.violations(request_message) == violations

    def test_first_stream_frame_is_not_rejected_by_the_rules(self) -> None:
        # "``Stream`` frames are not rejected that way — a bad frame surfaces in-band as ``stream.error``."
        assert Protocol.violations(gateway_messages_pb2.StreamRequest()) == []
        assert Protocol.violations(gateway_messages_pb2.StreamRequest(from_seq=2**64 - 1)) == []
