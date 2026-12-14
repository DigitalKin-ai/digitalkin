"""Which setting arms which key, against real Redis.

Each SDK writer is run with four *distinct* TTLs (``Knobs``) so a key armed from the wrong
setting, or not armed at all, fails:

| key | writer | TTL |
|---|---|---|
| ``idem:{id}`` | ``RedisIdempotency.claim`` (first claim only) | ``DIGITALKIN_REDIS_IDEM_TTL`` |
| ``cancel:{id}`` | ``GatewayServicer.SendSignal`` | ``..._REDIS_STREAM_INITIAL_TTL`` |
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest

from digitalkin.core.task_manager.redis.proto_streams import ProtoStreamReader
from digitalkin.core.task_manager.redis.redis_idempotency import RedisIdempotency
from digitalkin.models.core.redis import ClaimResult
from digitalkin.models.settings.gateway import get_gateway_settings
from digitalkin.models.settings.module import get_module_settings
from digitalkin.models.settings.redis import get_redis_settings
from tests.integration.redis._sdk_stack import Knobs, SdkStack, Wire

if TYPE_CHECKING:
    from digitalkin.core.task_manager.redis.redis_client import RedisClient

pytestmark = [pytest.mark.integration, pytest.mark.comp_core, pytest.mark.timeout(15)]


@pytest.mark.idempotency
class TestClaimTtl:
    """``idem:{id}`` is armed by the first claim only."""

    async def test_first_claim_arms_idem_ttl_and_a_released_claim_is_gone(
        self, redis_client: RedisClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        Knobs.distinct_ttls(monkeypatch)
        idem = RedisIdempotency(redis_client)

        assert await idem.claim("ttl-a", "inst", "missions:m") is ClaimResult.CLAIMED
        assert Knobs.armed(await redis_client._client.ttl("idem:ttl-a"), Knobs.IDEM)

        await idem.release("ttl-a")
        assert await redis_client._client.ttl("idem:ttl-a") == -2

    @pytest.mark.parametrize(
        ("instance", "expected"),
        [("inst", ClaimResult.RECLAIMED), ("other", ClaimResult.TAKEN)],
    )
    async def test_a_refused_claim_never_extends_the_owners_ttl(
        self, redis_client: RedisClient, monkeypatch: pytest.MonkeyPatch, instance: str, expected: ClaimResult
    ) -> None:
        """A retry storm must not keep a dead task's claim alive: only ``CLAIMED`` writes a TTL."""
        Knobs.distinct_ttls(monkeypatch)
        idem = RedisIdempotency(redis_client)
        await idem.claim("ttl-b", "inst", "missions:m")
        await redis_client.expire("idem:ttl-b", 7)

        for _ in range(3):
            assert await idem.claim("ttl-b", instance, "missions:m") is expected

        assert 0 < await redis_client._client.ttl("idem:ttl-b") <= 7
        assert await redis_client.get("idem:ttl-b") == b"inst|missions:m"


@pytest.mark.lifecycle
class TestReaderWritesNoKey:
    """The gateway reader keeps its position in memory: no key of its own to arm, or to leak."""

    async def test_a_read_mid_stream_and_to_eos_leaves_only_the_stream(
        self, redis_client: RedisClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        Knobs.distinct_ttls(monkeypatch)
        await Wire.seed(redis_client, "read-only", 6)
        stream = ProtoStreamReader("read-only", redis_client).read_structs(count=3)

        seen: list[set[str]] = []
        for _ in range(7):  # stream.start and six outputs
            await anext(stream)
            seen.append(set(await Wire.ttls(redis_client)))
        assert [s async for s in stream] == []

        assert seen == [{"task:read-only:stream"}] * 7


@pytest.mark.security
class TestTombstoneTtl:
    """``cancel:{id}`` always expires, whoever sent the cancel and whether or not the task exists."""

    @pytest.mark.parametrize(("claimed", "success"), [(True, True), (False, False)], ids=["claimed", "unknown-task"])
    async def test_tombstone_is_armed_with_the_initial_stream_ttl(
        self, redis_client: RedisClient, monkeypatch: pytest.MonkeyPatch, claimed: bool, success: bool
    ) -> None:
        Knobs.distinct_ttls(monkeypatch)
        async with SdkStack.running(redis_client) as stack:
            if claimed:
                await RedisIdempotency(redis_client).claim("tomb-ttl", "inst", "missions:m")
            resp = await stack.cancel("tomb-ttl", mission_id="missions:m")
            ttls = await Wire.ttls(redis_client)

        assert (resp.success, resp.task_id) == (success, "tomb-ttl")
        assert Knobs.armed(ttls["cancel:tomb-ttl"], Knobs.INITIAL)
        assert all(ttl > 0 for ttl in ttls.values())

    async def test_a_refused_cancel_neither_rewrites_nor_extends_the_owners_tombstone(
        self, redis_client: RedisClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        Knobs.distinct_ttls(monkeypatch)
        async with SdkStack.running(redis_client) as stack:
            await RedisIdempotency(redis_client).claim("tomb-own", "inst", "missions:owner")
            await redis_client.set("cancel:tomb-own", "missions:owner", ex=9)

            resp = await stack.cancel("tomb-own", mission_id="missions:intruder")

            assert resp.success is False
            assert await redis_client.get("cancel:tomb-own") == b"missions:owner"
            assert 0 < await redis_client._client.ttl("cancel:tomb-own") <= 9


@pytest.mark.contract
class TestDefaultRetentionWindows:
    """The shipped defaults keep the windows the docs describe consistent with each other."""

    def test_defaults_cover_reconnect_heartbeat_and_blocking_read(self) -> None:
        gateway, module, pool = get_gateway_settings(), get_module_settings(), get_redis_settings().pool
        # A finished stream must outlive the window in which the gateway re-dials a rebooting consumer.
        assert gateway.stream.redis_stream_ttl >= gateway.dial_reconnect.window_s
        # A silent task only re-arms its stream on a heartbeat: one must land well inside the sliding TTL
        # and inside both idle guards, or a healthy task is closed.
        assert module.heartbeat_interval_s * 2 < gateway.stream.redis_stream_initial_ttl
        assert module.heartbeat_interval_s < gateway.stream.read_idle_timeout_s
        assert module.heartbeat_interval_s < gateway.dial_back_idle_timeout_s
        # "keep it above the XREAD block time" (RedisPoolSettings.socket_timeout).
        assert pool.socket_timeout * 1000 > gateway.stream.stream_read_block_ms
        # docs/gateway_protocol.md: tombstone 600 s, stream 600 s sliding then 360 s.
        assert (gateway.stream.redis_stream_initial_ttl, gateway.stream.redis_stream_ttl) == (600, 360)
