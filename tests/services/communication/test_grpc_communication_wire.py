"""Requests ``GrpcCommunication.call_module`` puts on the wire, read by the servers that receive them.

``AssociateTaskRequest`` goes to the backend, ``StartStreamRequest`` to the target, both through real gRPC servers
(``tests/gateway/m2m_harness.py``), so headers are asserted as the peer reads them, not as the client built them.
The stream handed back to the caller is covered by ``tests/gateway/test_m2m_call_module.py``, schema reads by
``tests/gateway/test_grpc_communication_schemas.py``.
"""

from __future__ import annotations

import asyncio
import contextlib
import gc
import logging
import re
from typing import Any

import pytest
from tests.gateway.m2m_harness import Frames, M2MNet

pytestmark = [pytest.mark.comp_gateway, pytest.mark.wire, pytest.mark.grpc, pytest.mark.timeout(15)]

A = Frames.domain("a")
END = Frames.sentinel("stream.end")


@pytest.mark.wire
class TestAssociateTaskRequest:
    async def test_each_call_mints_under_its_ambient_parent_with_a_fresh_idempotency_key(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        async with M2MNet(monkeypatch) as net:
            backend = await net.backend()
            callee = await net.callee([A, END])
            comm = net.comm(backend)

            await net.drain(comm, callee, parent="tasks:parent-1")
            await net.drain(comm, callee, parent="tasks:parent-2")

            assert [parent for parent, _, _ in backend.calls] == ["tasks:parent-1", "tasks:parent-2"]
            keys = [metadata["x-idempotency-key"] for _, metadata, _ in backend.calls]
            assert all(re.fullmatch(r"[0-9a-f]{32}", key) for key in keys)
            assert keys[0] != keys[1]
            # The key is a nonce, never the task id: the backend mints the id.
            assert not {"tasks:parent-1", "tasks:parent-2", "child-1", "child-2"} & set(keys)

    async def test_the_mint_carries_the_m2m_associate_deadline_not_the_client_default(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("CLIENT_TIMEOUT", "30")
        async with M2MNet(monkeypatch, {"DIGITALKIN_M2M_CALL_ASSOCIATE_TIMEOUT_S": "3"}) as net:
            backend = await net.backend()
            callee = await net.callee([A, END])

            await net.drain(net.comm(backend), callee)

            ((_, _, remaining),) = backend.calls
            assert 2.0 < remaining < 3.5


@pytest.mark.wire
class TestStartStreamRequest:
    @staticmethod
    def headers(callee: Any, *names: str) -> list[tuple[str, str]]:
        (_, metadata) = callee.starts[-1]
        return [(key, value) for key, value in metadata if key in names]

    async def test_it_names_the_minted_child_and_the_call_ids_not_the_clients_own(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        async with M2MNet(monkeypatch) as net:
            backend = await net.backend(child="tasks:minted-9")
            callee = await net.callee([A, END])

            await net.drain(net.comm(backend), callee, setup_id="setups:tool", mission_id="missions:running")

            ((request, _),) = callee.starts
            assert (request.task_id, request.setup_id, request.mission_id) == (
                "tasks:minted-9",
                "setups:tool",
                "missions:running",
            )

    async def test_caller_headers_are_forwarded_next_to_the_advertised_dial_back_address(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        async with M2MNet(monkeypatch) as net:
            backend = await net.backend()
            callee = await net.callee([A, END])

            await net.drain(
                net.comm(backend), callee, metadata={"x-trace": "trace-1", "x-tenant": "organizations:acme"}
            )

            assert sorted(self.headers(callee, "x-trace", "x-tenant", "x-client-address")) == [
                ("x-client-address", f"127.0.0.1:{net.port}"),
                ("x-tenant", "organizations:acme"),
                ("x-trace", "trace-1"),
            ]

    async def test_without_caller_headers_the_dial_back_address_is_still_sent(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        async with M2MNet(monkeypatch) as net:
            backend = await net.backend()
            callee = await net.callee([A, END])

            await net.drain(net.comm(backend), callee, metadata=None)
            await net.drain(net.comm(backend), callee, metadata={})

            assert [
                [(key, value) for key, value in metadata if key == "x-client-address"] for _, metadata in callee.starts
            ] == [[("x-client-address", f"127.0.0.1:{net.port}")]] * 2

    @pytest.mark.security
    async def test_a_caller_supplied_dial_back_address_never_reaches_the_target(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """One value only: a target reading the first ``x-client-address`` must not dial a caller-chosen host."""
        async with M2MNet(monkeypatch, {"DIGITALKIN_M2M_CALL_TIMEOUT_S": "2"}) as net:
            backend = await net.backend()
            callee = await net.callee([A, END])
            outputs: list[Any] = []

            # 127.0.0.1:9 refuses the connection at once: a dial-back sent there fails without leaving this host.
            with contextlib.suppress(RuntimeError):
                await net.drain(
                    net.comm(backend),
                    callee,
                    outputs,
                    metadata={"x-client-address": "127.0.0.1:9", "x-trace": "trace-1"},
                )

            assert self.headers(callee, "x-client-address") == [("x-client-address", f"127.0.0.1:{net.port}")]
            assert self.headers(callee, "x-trace") == [("x-trace", "trace-1")]
            assert outputs == [Frames.struct(A), Frames.struct(END)]  # the dial-back landed on the real caller

    @pytest.mark.security
    async def test_a_dial_back_address_under_another_letter_case_never_reaches_the_target_either(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """HTTP/2 header names are case-insensitive. Whether the call fails or goes on, that value is not sent."""
        async with M2MNet(monkeypatch) as net:
            backend = await net.backend()
            callee = await net.callee([A, END])

            outputs = await asyncio.wait_for(
                net.drain(net.comm(backend), callee, metadata={"X-Client-Address": "127.0.0.1:9"}), timeout=5.0
            )

            gc.collect()
            sent = [(name.lower(), value) for _, metadata in callee.starts for name, value in metadata]
            assert ("x-client-address", "127.0.0.1:9") not in sent
            assert self.headers(callee, "x-client-address") == [("x-client-address", f"127.0.0.1:{net.port}")]
            assert outputs == [Frames.struct(A), Frames.struct(END)]
            assert net.is_clean()

    @pytest.mark.edge_case
    async def test_a_header_name_in_upper_case_reaches_the_target_lower_cased(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """HTTP/2 header names are lower case: ``X-Trace`` is sent as ``x-trace``, not refused."""
        async with M2MNet(monkeypatch) as net:
            backend = await net.backend()
            callee = await net.callee([A, END])
            outputs: list[Any] = []

            await asyncio.wait_for(
                net.drain(net.comm(backend), callee, outputs, metadata={"X-Trace": "trace-1"}), timeout=5.0
            )

            gc.collect()
            assert self.headers(callee, "x-trace") == [("x-trace", "trace-1")]
            assert outputs == [Frames.struct(A), Frames.struct(END)]
            assert net.is_clean()

    @pytest.mark.edge_case
    @pytest.mark.security
    @pytest.mark.parametrize(
        ("name", "value", "part"),
        [
            ("bad key", "v", "name"),
            ("x-bad", "line\nbreak", "value"),
            ("x-bad", "caf\u00e9", "value"),
            ("", "v", "name"),
            ("authorization", "Bearer SECRET-TOKEN\n", "value"),
        ],
    )
    async def test_a_header_grpc_cannot_carry_is_dropped_and_logged_by_name_never_by_value(
        self, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture, name: str, value: str, part: str
    ) -> None:
        async with M2MNet(monkeypatch) as net:
            backend = await net.backend()
            callee = await net.callee([A, END])
            outputs: list[Any] = []

            with caplog.at_level(logging.WARNING, logger="digitalkin"):
                await asyncio.wait_for(
                    net.drain(net.comm(backend), callee, outputs, metadata={name: value, "x-ok": "kept"}), timeout=5.0
                )

            gc.collect()
            assert self.headers(callee, "x-ok") == [("x-ok", "kept")]
            assert self.headers(callee, name.lower()) == []
            assert [r.getMessage() for r in caplog.records if "M2M-METADATA-DROPPED" in r.getMessage()] == [
                f"[VALIDATE M2M-METADATA-DROPPED] header {name!r} dropped, gRPC cannot carry its {part} (value not logged)"
            ]
            if part == "value":
                # The value (a token, a key) reaches no log line, whatever its level.
                assert [r.getMessage() for r in caplog.records if value.strip() in r.getMessage()] == []
            assert outputs == [Frames.struct(A), Frames.struct(END)]
            assert net.is_clean()
