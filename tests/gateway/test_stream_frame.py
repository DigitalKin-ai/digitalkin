"""StreamFrame.classify and the stream.* sentinel builders."""

from __future__ import annotations

from typing import Any

import pytest
from google.protobuf import json_format, struct_pb2

from digitalkin.models.grpc_servers.stream_error_codes import StreamErrorCode
from digitalkin.models.module.module import ModuleCodeModel
from digitalkin.models.module.utility import (
    EndOfStreamOutput,
    StreamCancelledOutput,
    StreamErrorOutput,
    StreamFrame,
    StreamHeartbeatOutput,
    StreamInitHandshake,
    StreamResumeHandshake,
    StreamStartOutput,
    UtilityProtocol,
)

SENTINELS: list[tuple[UtilityProtocol, dict[str, Any]]] = [
    (
        StreamStartOutput(task_id="t", mission_id="m", setup_id="s", started_at="2026-01-01T00:00:00+00:00"),
        {
            "protocol": "stream.start",
            "task_id": "t",
            "mission_id": "m",
            "setup_id": "s",
            "started_at": "2026-01-01T00:00:00+00:00",
        },
    ),
    (EndOfStreamOutput(), {"protocol": "stream.end"}),
    (
        StreamErrorOutput(code=StreamErrorCode.NOT_FOUND, message="task not found"),
        {"protocol": "stream.error", "code": "NOT_FOUND", "message": "task not found", "fatal": True},
    ),
    (StreamCancelledOutput(reason="shutdown"), {"protocol": "stream.cancelled", "reason": "shutdown"}),
    (StreamHeartbeatOutput(), {"protocol": "stream.heartbeat"}),
    (StreamInitHandshake(), {"protocol": "stream.init"}),
    (StreamResumeHandshake(), {"protocol": "stream.resume"}),
]


def _struct(data: dict[str, Any]) -> struct_pb2.Struct:
    s = struct_pb2.Struct()
    s.update(data)
    return s


@pytest.mark.parametrize(("model", "wire"), SENTINELS, ids=[m.protocol for m, _ in SENTINELS])
class TestSentinels:
    def test_builder_is_byte_compatible_with_the_hand_written_struct(
        self, model: UtilityProtocol, wire: dict[str, Any]
    ) -> None:
        built = model.to_struct()
        assert built == _struct({"root": wire})
        assert built.SerializeToString(deterministic=True) == _struct({"root": wire}).SerializeToString(
            deterministic=True
        )

    def test_struct_input_round_trips(self, model: UtilityProtocol, wire: dict[str, Any]) -> None:
        parsed = StreamFrame.classify(model.to_struct())
        assert type(parsed) is type(model)
        assert parsed.model_dump(exclude={"created_at"}) == model.model_dump(exclude={"created_at"})

    def test_dict_input_round_trips(self, model: UtilityProtocol, wire: dict[str, Any]) -> None:
        parsed = StreamFrame.classify(json_format.MessageToDict(model.to_struct()))
        assert type(parsed) is type(model)
        assert parsed.model_dump(exclude={"created_at"}) == model.model_dump(exclude={"created_at"})


class TestDomainAndFailureFrames:
    def test_domain_dict_comes_back_unchanged(self) -> None:
        frame = {"root": {"protocol": "agui_text_message_content", "delta": "hi"}}
        assert StreamFrame.classify(frame) is frame

    def test_domain_struct_comes_back_unchanged(self) -> None:
        frame = _struct({"root": {"protocol": "agui_stream"}})
        assert StreamFrame.classify(frame) is frame

    def test_unknown_stream_protocol_is_a_domain_frame(self) -> None:
        frame = {"root": {"protocol": "stream.warn", "message": "x"}}
        assert StreamFrame.classify(frame) is frame

    def test_empty_struct_and_rootless_dict_are_domain_frames(self) -> None:
        empty = struct_pb2.Struct()
        assert StreamFrame.classify(empty) is empty
        bare = {"error": "boom"}
        assert StreamFrame.classify(bare) is bare

    @pytest.mark.parametrize("as_struct", [False, True])
    def test_module_code_frame_is_a_failure(self, as_struct: bool) -> None:
        frame = {"code": "RATE_LIMITED", "message": "slow down", "retryable": True}
        parsed = StreamFrame.classify(_struct(frame) if as_struct else frame)
        assert isinstance(parsed, ModuleCodeModel)
        assert parsed.failure_text() == "[RATE_LIMITED] slow down Retrying may succeed."

    def test_non_string_code_is_not_a_failure(self) -> None:
        frame = _struct({"code": 3})
        assert StreamFrame.classify(frame) is frame

    def test_unknown_error_code_stays_an_error(self) -> None:
        parsed = StreamFrame.classify({"root": {"protocol": "stream.error", "code": "NEW_CODE", "message": "m"}})
        assert isinstance(parsed, StreamErrorOutput)
        assert parsed.fatal is True
        assert parsed.failure_text() == "[NEW_CODE] m"

    def test_sentinel_missing_required_field_stays_a_sentinel(self) -> None:
        parsed = StreamFrame.classify({"root": {"protocol": "stream.start"}})
        assert isinstance(parsed, StreamStartOutput)

    def test_failure_texts(self) -> None:
        assert StreamErrorOutput(code=StreamErrorCode.REDIS_UNAVAILABLE, message="down").failure_text() == (
            "[REDIS_UNAVAILABLE] down"
        )
        assert StreamCancelledOutput(reason="").failure_text() == "[CANCELLED] cancelled"
