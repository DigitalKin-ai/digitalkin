"""``StreamFrame.classify`` and the ``stream.*`` sentinel builders (``models/module/utility.py``).

Contract: ``docs/gateway_protocol.md`` — "The stream.* sentinel namespace". ``classify`` is the one parser
every SDK reader runs on frames built by *peers* (other gateways, older SDKs, third parties), so most of
this file feeds it frames the SDK itself never emits.
"""

from __future__ import annotations

import re
from typing import Any

import pytest
from google.protobuf import json_format, struct_pb2
from hypothesis import given, settings
from hypothesis import strategies as st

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

pytestmark = [pytest.mark.comp_gateway, pytest.mark.timeout(30)]


class _Frames:
    """Frame tables and the two encodings a reader meets: ``MessageToDict`` dict and wire Struct."""

    SENTINELS: tuple[tuple[UtilityProtocol, dict[str, Any]], ...] = (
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
            StreamErrorOutput(code=StreamErrorCode.NOT_FOUND, message="task not found", fatal=True),
            {"protocol": "stream.error", "code": "NOT_FOUND", "message": "task not found", "fatal": True},
        ),
        (StreamCancelledOutput(reason="shutdown"), {"protocol": "stream.cancelled", "reason": "shutdown"}),
        (StreamHeartbeatOutput(), {"protocol": "stream.heartbeat"}),
        (StreamInitHandshake(), {"protocol": "stream.init"}),
        (StreamResumeHandshake(), {"protocol": "stream.resume"}),
    )

    # (frame a peer sent, model it must be read as, its fields without created_at)
    PEER: tuple[tuple[str, dict[str, Any], type, dict[str, Any]], ...] = (
        (
            "newer-peer-adds-fields",
            {"root": {"protocol": "stream.end", "reason": "done", "stats": {"frames": 12}}, "trace": "abc"},
            EndOfStreamOutput,
            {"protocol": "stream.end"},
        ),
        (
            "module-emitted-with-annotations",
            {"annotations": {"role": "system"}, "root": {"reason": "timeout", "protocol": "stream.cancelled"}},
            StreamCancelledOutput,
            {"protocol": "stream.cancelled", "reason": "timeout"},
        ),
        (
            "cancelled-without-reason",
            {"root": {"protocol": "stream.cancelled"}},
            StreamCancelledOutput,
            {"protocol": "stream.cancelled", "reason": "cancelled"},
        ),
        (
            "start-without-any-field",
            {"root": {"protocol": "stream.start"}},
            StreamStartOutput,
            {"protocol": "stream.start", "task_id": "", "mission_id": "", "setup_id": ""},
        ),
        (
            "start-with-one-field-missing-not-first",
            {"root": {"task_id": "t-9", "setup_id": "setups:s", "protocol": "stream.start"}},
            StreamStartOutput,
            {"protocol": "stream.start", "task_id": "t-9", "mission_id": "", "setup_id": "setups:s"},
        ),
        (
            "error-with-a-code-this-sdk-does-not-know",
            {"root": {"fatal": True, "message": "quota", "code": "QUOTA_EXCEEDED", "protocol": "stream.error"}},
            StreamErrorOutput,
            {"protocol": "stream.error", "code": "QUOTA_EXCEEDED", "message": "quota", "fatal": True},
        ),
        (
            "error-with-unknown-code-and-no-message",
            {"root": {"protocol": "stream.error", "code": "QUOTA_EXCEEDED", "fatal": True}},
            StreamErrorOutput,
            {"protocol": "stream.error", "code": "QUOTA_EXCEEDED", "message": "", "fatal": True},
        ),
        (
            "error-with-nothing-but-fatal",
            {"root": {"protocol": "stream.error", "fatal": True}},
            StreamErrorOutput,
            {"protocol": "stream.error", "code": "", "message": "", "fatal": True},
        ),
        (
            "error-without-fatal-is-a-diagnostic",
            {"root": {"protocol": "stream.error", "code": "NOT_FOUND", "message": "m"}},
            StreamErrorOutput,
            {"protocol": "stream.error", "code": StreamErrorCode.NOT_FOUND, "message": "m", "fatal": False},
        ),
        (
            "error-with-fatal-false",
            {"root": {"protocol": "stream.error", "code": "NOT_FOUND", "message": "m", "fatal": False}},
            StreamErrorOutput,
            {"protocol": "stream.error", "code": StreamErrorCode.NOT_FOUND, "message": "m", "fatal": False},
        ),
        (
            "error-with-lowercase-code-is-kept-as-sent",
            {"root": {"protocol": "stream.error", "code": "not_found", "message": "m", "fatal": True}},
            StreamErrorOutput,
            {"protocol": "stream.error", "code": "not_found", "message": "m", "fatal": True},
        ),
        (
            "cancel-siblings-named-like-its-fields-stay-outside",
            {"reason": "from-a-sibling", "protocol": "stream.end", "root": {"protocol": "stream.cancelled"}},
            StreamCancelledOutput,
            {"protocol": "stream.cancelled", "reason": "cancelled"},
        ),
        (
            "error-siblings-named-like-its-fields-stay-outside",
            {
                "code": "SIBLING",
                "message": "sibling",
                "fatal": False,
                "root": {"protocol": "stream.error", "fatal": True},
            },
            StreamErrorOutput,
            {"protocol": "stream.error", "code": "", "message": "", "fatal": True},
        ),
        (
            "start-siblings-named-like-its-fields-stay-outside",
            {
                "task_id": "sibling",
                "mission_id": "sibling",
                "root": {"protocol": "stream.start", "setup_id": "setups:s"},
            },
            StreamStartOutput,
            {"protocol": "stream.start", "task_id": "", "mission_id": "", "setup_id": "setups:s"},
        ),
        (
            "module-failure",
            {"retryable": True, "message": "slow down", "code": "RATE_LIMITED"},
            ModuleCodeModel,
            {"code": "RATE_LIMITED", "message": "slow down", "short_description": None, "retryable": True},
        ),
        (
            "module-failure-with-only-a-code",
            {"code": "MODULE_FAILED"},
            ModuleCodeModel,
            {"code": "MODULE_FAILED", "message": None, "short_description": None, "retryable": None},
        ),
        (
            "module-failure-with-a-malformed-hint",
            {"code": "MODULE_FAILED", "retryable": "perhaps", "detail": {"x": 1}},
            ModuleCodeModel,
            {"code": "MODULE_FAILED", "message": None, "short_description": None, "retryable": "perhaps"},
        ),
    )

    DOMAIN: tuple[tuple[str, dict[str, Any]], ...] = (
        ("module-output", {"root": {"protocol": "agui_text_message_content", "delta": "hi"}}),
        ("never-sent-stream-warn", {"root": {"protocol": "stream.warn", "message": "x"}}),
        ("sentinel-name-in-another-case", {"root": {"protocol": "STREAM.END"}}),
        ("sentinel-name-with-trailing-space", {"root": {"protocol": "stream.end "}}),
        ("sentinel-name-as-prefix", {"root": {"protocol": "stream.end.v2"}}),
        ("protocol-outside-root", {"protocol": "stream.end", "data": 1}),
        ("root-is-a-string", {"root": "stream.end"}),
        ("root-is-a-list", {"root": [{"protocol": "stream.end"}]}),
        ("root-without-protocol", {"root": {"fatal": True, "code": "NOT_FOUND"}}),
        ("protocol-is-a-number", {"root": {"protocol": 7}}),
        ("protocol-is-null", {"root": {"protocol": None}}),
        ("empty", {}),
        ("rootless-without-code", {"error": "boom", "message": "x"}),
        ("code-is-a-number", {"code": 503, "message": "x"}),
        ("code-is-null", {"code": None}),
        ("output-with-a-root-and-a-top-level-code", {"code": "RATE_LIMITED", "root": {"protocol": "tool_result"}}),
        ("sentinel-nested-one-level-too-deep", {"root": {"root": {"protocol": "stream.end"}}}),
    )

    @staticmethod
    def struct(data: dict[str, Any]) -> struct_pb2.Struct:
        out = struct_pb2.Struct()
        out.update(data)
        return out

    @staticmethod
    def fields(parsed: Any) -> dict[str, Any]:
        return parsed.model_dump(exclude={"created_at"}, warnings=False)


@pytest.mark.contract
class TestSentinelBuilders:
    @pytest.mark.parametrize(("model", "wire"), _Frames.SENTINELS, ids=[m.protocol for m, _ in _Frames.SENTINELS])
    def test_to_struct_is_byte_identical_to_the_documented_frame(
        self, model: UtilityProtocol, wire: dict[str, Any]
    ) -> None:
        """Gateway-built sentinels carry only the listed fields under ``root`` — no ``created_at``."""
        built = model.to_struct()

        assert json_format.MessageToDict(built) == {"root": wire}
        assert built.SerializeToString(deterministic=True) == _Frames.struct({"root": wire}).SerializeToString(
            deterministic=True
        )

    def test_the_parser_knows_exactly_the_documented_sentinels_under_their_own_protocol(self) -> None:
        assert {name: model.model_fields["protocol"].default for name, model in StreamFrame._sentinels.items()} == {
            name: name
            for name in (
                "stream.start",
                "stream.end",
                "stream.error",
                "stream.cancelled",
                "stream.heartbeat",
                "stream.init",
                "stream.resume",
            )
        }
        assert set(StreamFrame._sentinels) == {p for p in UtilityProtocol.protocols() if p.startswith("stream.")}
        assert {p for p in UtilityProtocol.protocols() if not p.startswith("stream.")} == {
            "healthcheck_ping",
            "healthcheck_services",
            "healthcheck_status",
        }


@pytest.mark.parity
class TestOwnSentinelsRoundTrip:
    @pytest.mark.parametrize("as_struct", [False, True], ids=["dict", "struct"])
    @pytest.mark.parametrize(("model", "wire"), _Frames.SENTINELS, ids=[m.protocol for m, _ in _Frames.SENTINELS])
    def test_what_the_gateway_builds_is_read_back_as_the_same_model(
        self, model: UtilityProtocol, wire: dict[str, Any], as_struct: bool
    ) -> None:
        frame = model.to_struct()

        parsed = StreamFrame.classify(frame if as_struct else json_format.MessageToDict(frame))

        assert type(parsed) is type(model)
        assert _Frames.fields(parsed) == _Frames.fields(model)


@pytest.mark.wire
class TestPeerFrames:
    """Frames as peers send them: reordered, with unknown or missing fields, in either encoding."""

    @pytest.mark.parametrize("as_struct", [False, True], ids=["dict", "struct"])
    @pytest.mark.parametrize(
        ("frame", "model", "fields"),
        [pytest.param(frame, model, fields, id=name) for name, frame, model, fields in _Frames.PEER],
    )
    def test_a_sentinel_or_failure_is_never_mistaken_for_a_domain_frame(
        self, frame: dict[str, Any], model: type, fields: dict[str, Any], as_struct: bool
    ) -> None:
        parsed = StreamFrame.classify(_Frames.struct(frame) if as_struct else frame)

        assert type(parsed) is model
        read = _Frames.fields(parsed)
        if "started_at" not in fields:
            # A stream.start without timestamp gets the reader's clock, not a peer value.
            read.pop("started_at", None)
        assert read == fields

    @pytest.mark.parametrize("as_struct", [False, True], ids=["dict", "struct"])
    @pytest.mark.parametrize("frame", [pytest.param(frame, id=name) for name, frame in _Frames.DOMAIN])
    def test_a_domain_frame_comes_back_as_the_very_object_given(self, frame: dict[str, Any], as_struct: bool) -> None:
        given_frame = _Frames.struct(frame) if as_struct else frame
        snapshot = _Frames.struct(frame).SerializeToString(deterministic=True)

        assert StreamFrame.classify(given_frame) is given_frame
        assert _Frames.struct(frame).SerializeToString(deterministic=True) == snapshot

    @pytest.mark.parametrize("as_struct", [False, True], ids=["dict", "struct"])
    @pytest.mark.parametrize(
        ("fatal_field", "ends_the_call"),
        [
            pytest.param({}, False, id="absent"),
            pytest.param({"fatal": False}, False, id="false"),
            pytest.param({"fatal": None}, False, id="null"),
            pytest.param({"fatal": True}, True, id="true"),
        ],
    )
    def test_only_fatal_true_ends_a_call(
        self, fatal_field: dict[str, Any], ends_the_call: bool, as_struct: bool
    ) -> None:
        """Readers branch on ``kind.fatal`` (DEV-1108): a diagnostic from an older peer must not end the call."""
        frame = {"root": {"code": "NOT_FOUND", "message": "m", "protocol": "stream.error", **fatal_field}}

        parsed = StreamFrame.classify(_Frames.struct(frame) if as_struct else frame)

        assert isinstance(parsed, StreamErrorOutput)
        assert bool(parsed.fatal) is ends_the_call

    @pytest.mark.parametrize("protocol", [["stream.end"], {"name": "stream.end"}], ids=["list", "object"])
    def test_a_dict_frame_with_an_unhashable_protocol_is_a_domain_frame_like_its_struct_form(
        self, protocol: Any
    ) -> None:
        frame = {"root": {"protocol": protocol}}
        as_struct = _Frames.struct(frame)
        assert StreamFrame.classify(as_struct) is as_struct

        assert StreamFrame.classify(frame) is frame

    @pytest.mark.parametrize(
        "frame",
        [
            {"root": {"protocol": "stream.error", "code": "NOT_FOUND", "message": "m", "fatal": True, "eta": "inf"}},
            {"root": {"protocol": "stream.end", "progress": "nan"}},
            {"code": "RATE_LIMITED", "retry_after": "inf"},
        ],
        ids=["fatal-error-inf", "end-nan", "failure-inf"],
    )
    def test_a_struct_frame_holding_a_non_finite_number_is_still_classified(self, frame: dict[str, Any]) -> None:
        """A protobuf double may be Infinity or NaN: the peer's terminator must not crash the reader."""
        as_struct = _Frames.struct(frame)
        holder = as_struct.fields["root"].struct_value if "root" in frame else as_struct
        for key, value in holder.fields.items():
            if value.string_value in {"inf", "nan"}:
                holder.fields[key].number_value = float(value.string_value)

        parsed = StreamFrame.classify(as_struct)

        assert type(parsed) is (
            StreamFrame._sentinels[frame["root"]["protocol"]] if "root" in frame else ModuleCodeModel
        )

    def test_dict_and_struct_forms_of_one_frame_classify_alike_when_root_is_null(self) -> None:
        frame = {"root": None, "code": "RATE_LIMITED", "message": "slow down"}

        from_dict = StreamFrame.classify(frame)
        from_struct = StreamFrame.classify(_Frames.struct(frame))

        # The docs do not say which reading is right ("a module failure frame has no root"); they must agree.
        assert isinstance(from_dict, ModuleCodeModel) is isinstance(from_struct, ModuleCodeModel)


@pytest.mark.security
class TestLogsCarryNoFrameContent:
    """A peer frame can hold secrets: each ``classify`` log names the frame (kind, code, fields, size), never values."""

    @pytest.mark.parametrize(
        ("case", "marker", "line"),
        [
            (
                "null-root",
                "STREAM-FRAME-NULL-ROOT",
                r"Struct frame with a null root read as a failure: code=RATE_LIMITED bytes=\d+",
            ),
            (
                "non-finite",
                "STREAM-FRAME-NON-FINITE",
                (
                    r"EndOfStreamOutput frame read from its own fields only \(non-finite number\): "
                    r"fields=\['note', 'progress', 'protocol'\] bytes=\d+"
                ),
            ),
            (
                "structured-protocol",
                "STREAM-FRAME-STRUCTURED-PROTOCOL",
                r"Frame with a list or object protocol read as a domain frame: protocol type=list bytes=\d+",
            ),
            (
                "fatal-default",
                "STREAM-ERROR-FATAL-DEFAULT",
                r"stream.error without fatal read as non-fatal: code=NOT_FOUND",
            ),
            (
                "schema",
                "STREAM-FRAME-SCHEMA",
                (
                    r"Malformed StreamErrorOutput frame kept unvalidated: errors=\[\('message', 'string_type'\)\] "
                    r"fields=\['code', 'fatal', 'message', 'protocol'\] bytes=\d+"
                ),
            ),
        ],
        ids=["null-root", "non-finite", "structured-protocol", "fatal-default", "schema"],
    )
    def test_the_log_names_the_frame_and_never_dumps_it(
        self, case: str, marker: str, line: str, caplog: pytest.LogCaptureFixture
    ) -> None:
        secret = "sk-live-frame-secret"
        non_finite = _Frames.struct({"root": {"protocol": "stream.end", "note": secret, "progress": 0.0}})
        non_finite.fields["root"].struct_value.fields["progress"].number_value = float("inf")
        frame = {
            "null-root": _Frames.struct({"root": None, "code": "RATE_LIMITED", "message": secret}),
            "non-finite": non_finite,
            "structured-protocol": {"root": {"protocol": [secret]}},
            "fatal-default": {"root": {"protocol": "stream.error", "code": "NOT_FOUND", "message": secret}},
            "schema": {
                "root": {"protocol": "stream.error", "code": "NOT_FOUND", "message": {"k": secret}, "fatal": True}
            },
        }[case]

        with caplog.at_level("DEBUG"):
            StreamFrame.classify(frame)

        lines = [r.getMessage() for r in caplog.records if r.getMessage().startswith(f"[VALIDATE {marker}] ")]
        assert len(lines) == 1
        assert re.fullmatch(line, lines[0].removeprefix(f"[VALIDATE {marker}] ")), lines[0]
        assert secret not in caplog.text


@pytest.mark.unit
class TestFailureText:
    @pytest.mark.parametrize(
        ("frame", "text"),
        [
            pytest.param(
                {"root": {"protocol": "stream.error", "code": "REDIS_UNAVAILABLE", "message": "down", "fatal": True}},
                "[REDIS_UNAVAILABLE] down",
                id="known-code",
            ),
            pytest.param(
                {"root": {"protocol": "stream.error", "code": "QUOTA_EXCEEDED", "message": "quota", "fatal": True}},
                "[QUOTA_EXCEEDED] quota",
                id="unknown-code-kept",
            ),
            pytest.param(
                {"root": {"protocol": "stream.error", "code": "NOT_FOUND", "message": "", "fatal": True}},
                "[NOT_FOUND] No successful response received from module",
                id="empty-message",
            ),
            pytest.param(
                {"root": {"protocol": "stream.error", "code": "QUOTA_EXCEEDED", "fatal": True}},
                "[QUOTA_EXCEEDED] No successful response received from module",
                id="no-message",
            ),
            pytest.param(
                {"root": {"protocol": "stream.error", "message": "down", "fatal": True}},
                "down",
                id="no-code-no-brackets",
            ),
            pytest.param(
                {"root": {"protocol": "stream.error"}}, "No successful response received from module", id="bare-error"
            ),
            pytest.param(
                {"root": {"protocol": "stream.cancelled", "reason": "shutdown"}}, "[CANCELLED] shutdown", id="cancel"
            ),
            pytest.param(
                {"root": {"protocol": "stream.cancelled", "reason": ""}}, "[CANCELLED] cancelled", id="cancel-empty"
            ),
            pytest.param({"root": {"protocol": "stream.cancelled"}}, "[CANCELLED] cancelled", id="cancel-no-reason"),
            pytest.param(
                {"code": "RATE_LIMITED", "message": "slow down", "retryable": True},
                "[RATE_LIMITED] slow down Retrying may succeed.",
                id="failure-retryable",
            ),
            pytest.param(
                {"code": "INPUT_INVALID", "short_description": "bad input", "retryable": False},
                "[INPUT_INVALID] bad input Retrying the same call fails again.",
                id="failure-not-retryable-falls-back-to-short-description",
            ),
            pytest.param(
                {"code": "MODULE_FAILED", "message": "", "short_description": ""},
                "[MODULE_FAILED] module failed",
                id="failure-without-text-or-hint",
            ),
        ],
    )
    def test_agent_facing_text_of_a_peer_frame(self, frame: dict[str, Any], text: str) -> None:
        for encoded in (frame, _Frames.struct(frame)):
            assert StreamFrame.classify(encoded).failure_text() == text


class _Json:
    """Hypothesis strategies for frames."""

    SCALARS = st.one_of(
        st.none(),
        st.booleans(),
        st.integers(-(2**63), 2**63),
        # Infinity included (a protobuf double may hold it); NaN left out only because it never equals itself.
        st.floats(allow_nan=False),
        st.text(max_size=12),
    )
    VALUES = st.recursive(
        SCALARS,
        lambda inner: st.one_of(st.lists(inner, max_size=3), st.dictionaries(st.text(max_size=6), inner, max_size=3)),
        max_leaves=8,
    )
    SENTINEL_NAMES = st.sampled_from(sorted(StreamFrame._sentinels))
    # Keys next to ``root``: often the very names of sentinel fields, which must stay outside the sentinel.
    SIBLING_KEYS = st.one_of(
        st.sampled_from(["code", "message", "fatal", "reason", "task_id", "mission_id", "setup_id", "annotations"]),
        st.text(max_size=6),
    ).filter(lambda key: key != "root")
    # Any JSON value, a list or an object included.
    NON_SENTINEL_PROTOCOL = VALUES.filter(
        lambda value: not (isinstance(value, str) and value in StreamFrame._sentinels)
    )


@pytest.mark.property
class TestClassifyProperties:
    @settings(max_examples=150, deadline=None)
    @given(
        root=st.dictionaries(st.text(max_size=6).filter(lambda key: key != "protocol"), _Json.VALUES, max_size=4),
        protocol=_Json.NON_SENTINEL_PROTOCOL,
        siblings=st.dictionaries(
            st.text(max_size=6).filter(lambda key: key not in {"root", "code"}), _Json.VALUES, max_size=3
        ),
    )
    def test_any_frame_whose_protocol_is_not_a_sentinel_is_returned_untouched(
        self, root: dict[str, Any], protocol: Any, siblings: dict[str, Any]
    ) -> None:
        frame = {**siblings, "root": {**root, "protocol": protocol}}
        as_struct = _Frames.struct(frame)

        assert StreamFrame.classify(frame) is frame
        assert StreamFrame.classify(as_struct) is as_struct

    @settings(max_examples=150, deadline=None)
    @given(
        name=_Json.SENTINEL_NAMES,
        extra=st.dictionaries(st.text(max_size=6).filter(lambda key: key != "protocol"), _Json.VALUES, max_size=4),
        siblings=st.dictionaries(_Json.SIBLING_KEYS, _Json.VALUES, max_size=3),
    )
    def test_any_frame_carrying_a_sentinel_protocol_is_read_as_that_sentinel_from_its_root_alone(
        self, name: str, extra: dict[str, Any], siblings: dict[str, Any]
    ) -> None:
        """Whatever sits next to ``root`` (``annotations``, a newer peer's fields) never changes the sentinel."""
        root = {**extra, "protocol": name}
        frame = {**siblings, "root": root}

        # Each encoding against itself: a Struct turns ints into doubles, so dict and Struct reads may differ.
        for encode in (dict, _Frames.struct):
            parsed = StreamFrame.classify(encode(frame))
            alone = StreamFrame.classify(encode({"root": root}))
            assert type(parsed) is StreamFrame._sentinels[name]
            assert parsed.protocol == name
            assert _Frames.fields(parsed) | {"started_at": None} == _Frames.fields(alone) | {"started_at": None}

    @settings(max_examples=100, deadline=None)
    @given(
        code=st.text(max_size=12),
        rest=st.dictionaries(
            st.text(max_size=6).filter(lambda key: key not in {"root", "code"}), _Json.VALUES, max_size=4
        ),
    )
    def test_any_rootless_frame_with_a_string_code_is_a_module_failure_keeping_its_code(
        self, code: str, rest: dict[str, Any]
    ) -> None:
        frame = {**rest, "code": code}

        for encoded in (frame, _Frames.struct(frame)):
            parsed = StreamFrame.classify(encoded)
            assert type(parsed) is ModuleCodeModel
            assert parsed.code == code
