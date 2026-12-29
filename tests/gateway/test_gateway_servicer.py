"""GatewayServicer: boot, StartStream admission/claim/seed, Stream rejections and the upstream reader.

Contract: ``docs/gateway_protocol.md``. Redis is the SDK ``RedisClient`` over an in-memory server, so
every key, TTL and Lua script asserted here is the one production writes.
"""

from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timedelta, timezone
from typing import TYPE_CHECKING, Any

import pytest
from redis.exceptions import ConnectionError as RedisConnectionError

from digitalkin.core.exceptions import RedisUnreachableError
from digitalkin.core.task_manager.redis.redis_signal import SharedRedisListener
from digitalkin.grpc_servers.gateway_servicer import GatewayServicer
from digitalkin.grpc_servers.stream_session import StreamSession
from digitalkin.models.grpc_servers.m2m import _M2MCallEntry
from digitalkin.models.settings.redis import get_redis_settings
from tests.gateway.gateway_stream_support import (
    BrokenRequestStream,
    FakeServicerContext,
    Harness,
    Raising,
    RequestStream,
)

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    from digitalkin.core.task_manager.redis.redis_client import RedisClient

pytestmark = [pytest.mark.comp_gateway, pytest.mark.timeout(15)]


@pytest.fixture
async def redis() -> AsyncIterator[RedisClient]:
    client = Harness.redis()
    yield client
    await client.close()


# Imported by tests/integration/redis/test_redis_keys_real.py: keep both names.
_FakeRequestIterator = RequestStream


def _make_stream_request(task_id: str = "", from_seq: int = 0, data_dict: dict[str, Any] | None = None) -> Any:
    return Harness.stream_request(task_id, from_seq, data_dict)


class _Ctx:
    """Invocation metadata of a StartStream call."""

    ADDRESS = "10.0.0.5:50080"

    @staticmethod
    def of(address: str | bytes | None = ADDRESS) -> FakeServicerContext:
        # The decisive header is never the first one.
        metadata: list[tuple[str, str | bytes]] = [("user-agent", "grpc-python/1.70"), ("x-setup-id", "setups:alpha")]
        if address is not None:
            metadata.append(("x-client-address", address))
        return FakeServicerContext(metadata)


@pytest.mark.lifecycle
class TestGatewayBoot:
    async def test_start_fails_fast_when_one_pool_cannot_ping_and_masks_the_password(self, redis: RedisClient) -> None:
        """Both pools must answer: the blocking (XREAD) pool being down is enough to refuse to serve."""
        redis.url = "redis://svc:s3cr3t-pw@cache.internal:6379/0"

        redis._blocking_client.ping = Raising(RedisConnectionError("connection refused"))  # type: ignore[method-assign]
        servicer = GatewayServicer(redis_client=redis)

        with pytest.raises(RedisUnreachableError) as exc_info:
            await servicer.start()

        assert str(exc_info.value) == "Redis ping failed at gateway boot (redis://svc:****@cache.internal:6379/0)"
        assert servicer.m2m._sweeper is None

    async def test_start_spawns_the_sweeper_and_stop_cancels_everything_but_the_borrowed_redis(
        self, redis: RedisClient
    ) -> None:
        servicer, dial = Harness.gateway(redis)
        await servicer.start()
        sweeper = servicer.m2m._sweeper
        assert sweeper is not None
        assert not sweeper.done()

        for task_id in ("boot-a", "boot-b"):
            assert (await servicer.StartStream(Harness.start_request(task_id), _Ctx.of())).accepted is True
        await dial.started.wait()
        sessions = [servicer._registry.get("boot-a"), servicer._registry.get("boot-b")]
        dial_tasks = [t for t in asyncio.all_tasks() if t.get_name().startswith("dial_consumer_boot-")]
        assert len(dial_tasks) == 2

        await servicer.stop()

        assert sweeper.done()
        assert servicer.m2m._sweeper is None
        assert all(task.cancelled() for task in dial_tasks)
        assert [session._stop_event.is_set() for session in sessions] == [True, True]
        assert servicer._registry.active_count == 0
        # The RedisClient is borrowed: stop() must leave it usable for its owner.
        assert await redis.ping() is True


@pytest.mark.validation
class TestStartStreamAdmission:
    """A refused StartStream answers ``accepted=false`` and leaves no trace anywhere."""

    @pytest.mark.parametrize(
        ("task_id", "setup_id", "mission_id", "address"),
        [
            pytest.param("bad id!", "setups:alpha", "missions:owner", _Ctx.ADDRESS, id="task_id-charset"),
            pytest.param("t" * 257, "setups:alpha", "missions:owner", _Ctx.ADDRESS, id="task_id-257-chars"),
            pytest.param("adm-1", "setups:has space", "missions:owner", _Ctx.ADDRESS, id="setup_id-only"),
            pytest.param("adm-2", "setups:alpha", "missions:own/er", _Ctx.ADDRESS, id="mission_id-only-last-checked"),
            pytest.param("adm-3", "setups:alpha", "", _Ctx.ADDRESS, id="mission_id-empty"),
            pytest.param("adm-4", "setups:alpha", "missions:owner", None, id="address-header-absent"),
            pytest.param("adm-5", "setups:alpha", "missions:owner", "  \t ", id="address-blank"),
            pytest.param("adm-6", "setups:alpha", "missions:owner", "consumer.internal", id="address-no-port"),
            pytest.param("adm-7", "setups:alpha", "missions:owner", "consumer.internal:0", id="address-port-0"),
            pytest.param("adm-8", "setups:alpha", "missions:owner", "consumer.internal:65536", id="address-port-65536"),
            pytest.param("adm-9", "setups:alpha", "missions:owner", "0.0.0.0:50080", id="address-wildcard-v4"),
            pytest.param("adm-10", "setups:alpha", "missions:owner", "[::]:50080", id="address-wildcard-v6"),
            pytest.param("adm-11", "setups:alpha", "missions:owner", "http://consumer:50080", id="address-with-scheme"),
        ],
    )
    async def test_refusal_claims_nothing_seeds_nothing_and_dials_nobody(
        self, redis: RedisClient, task_id: str, setup_id: str, mission_id: str, address: str | None
    ) -> None:
        servicer, dial = Harness.gateway(redis)

        response = await servicer.StartStream(
            Harness.start_request(task_id, setup_id=setup_id, mission_id=mission_id), _Ctx.of(address)
        )
        await asyncio.sleep(0)

        assert (response.accepted, response.task_id) == (False, task_id)
        assert await Harness.keys(redis) == set()
        assert servicer._registry.active_count == 0
        assert dial.calls == []

    @pytest.mark.parametrize(
        ("task_id", "address", "dialed"),
        [
            pytest.param("t" * 256, "consumer-7.internal:1", "consumer-7.internal:1", id="256-char-id-port-1"),
            pytest.param("run:2026.12_a-b", "10.0.0.5:65535", "10.0.0.5:65535", id="every-id-char-port-65535"),
            pytest.param("adm-bytes", b"  10.0.0.5:50080 \n", "10.0.0.5:50080", id="bytes-header-padded"),
        ],
    )
    async def test_boundary_values_are_admitted_and_the_stripped_address_is_dialed(
        self, redis: RedisClient, task_id: str, address: str | bytes, dialed: str
    ) -> None:
        servicer, dial = Harness.gateway(redis)

        response = await servicer.StartStream(Harness.start_request(task_id), _Ctx.of(address))
        await dial.started.wait()

        assert (response.accepted, response.task_id) == (True, task_id)
        assert dial.calls == [
            {"task_id": task_id, "mission_id": "missions:owner", "setup_id": "setups:alpha", "address": dialed}
        ]


@pytest.mark.contract
class TestStartStreamSeed:
    async def test_accepted_start_claims_seeds_stream_start_and_schedules_one_dial(
        self, redis: RedisClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """One claim, one ``stream.start`` (stored seq 0) under the pre-EOS TTL, one supervised dial-back."""
        monkeypatch.setenv("DIGITALKIN_GATEWAY_STREAM_REDIS_STREAM_INITIAL_TTL", "77")
        monkeypatch.setenv("DIGITALKIN_GATEWAY_STREAM_REDIS_STREAM_TTL", "33")
        monkeypatch.setenv("DIGITALKIN_REDIS_IDEM_TTL", "1234")
        get_redis_settings.cache_clear()
        servicer, dial = Harness.gateway(redis)
        before = datetime.now(tz=timezone.utc)

        response = await servicer.StartStream(
            Harness.start_request("seed-1", setup_id="setups:beta", mission_id="missions:m-42"), _Ctx.of()
        )
        await dial.started.wait()

        assert (response.accepted, response.task_id) == (True, "seed-1")
        assert await Harness.keys(redis) == {"idem:seed-1", "task:seed-1:stream"}
        assert await redis.get("idem:seed-1") == f"{SharedRedisListener.PROCESS_ID}|missions:m-42".encode()
        assert await redis._client.ttl("idem:seed-1") == 1234
        assert await redis._client.ttl("task:seed-1:stream") == 77

        [entry] = await Harness.entries(redis, "seed-1")
        started_at = entry["data"]["root"].pop("started_at")
        assert entry == {
            "seq": "0",
            "data": {
                "root": {
                    "protocol": "stream.start",
                    "task_id": "seed-1",
                    "mission_id": "missions:m-42",
                    "setup_id": "setups:beta",
                }
            },
        }
        stamped = datetime.fromisoformat(started_at)
        assert stamped.utcoffset() == timedelta(0)
        assert before <= stamped <= datetime.now(tz=timezone.utc)

        assert dial.calls == [
            {"task_id": "seed-1", "mission_id": "missions:m-42", "setup_id": "setups:beta", "address": _Ctx.ADDRESS}
        ]
        session = servicer._registry.get("seed-1")
        assert isinstance(session, StreamSession)
        assert session.task_id == "seed-1"
        assert [t.get_name() for t in servicer._registry._monitored_tasks] == ["dial_consumer_seed-1"]

    async def test_fresh_claim_drops_the_stream_a_released_failed_dial_left(self, redis: RedisClient) -> None:
        """A retry must never replay the ``stream.error`` + EOS of the attempt it replaces."""
        await Harness.write_output(redis, "seed-retry", 0, {"root": {"protocol": "stream.start", "task_id": "old"}})
        await Harness.write_output(
            redis, "seed-retry", 1, {"root": {"protocol": "stream.error", "code": "DIAL_BACK_NO_QUERY", "fatal": True}}
        )
        await Harness.write_eos(redis, "seed-retry")
        # A neighbour task's keys must survive the cleanup.
        await Harness.write_output(redis, "seed-retry-2", 1, {"root": {"protocol": "text_chunk", "text": "keep"}})
        servicer, _dial = Harness.gateway(redis)

        response = await servicer.StartStream(Harness.start_request("seed-retry"), _Ctx.of())

        assert response.accepted is True
        entries = await Harness.entries(redis, "seed-retry")
        assert [(e["seq"], e["data"]["root"]["protocol"], e["data"]["root"]["task_id"]) for e in entries] == [
            ("0", "stream.start", "seed-retry")
        ]
        assert len(await Harness.entries(redis, "seed-retry-2")) == 1


@pytest.mark.idempotency
class TestStartStreamClaim:
    """One ``task_id`` maps to exactly one dial; a refused duplicate must not disturb the running task."""

    @staticmethod
    async def _running_task(redis: RedisClient, task_id: str, owner: str) -> None:
        await redis.set(f"idem:{task_id}", owner, ex=500)
        await Harness.write_output(redis, task_id, 0, {"root": {"protocol": "stream.start", "task_id": task_id}})
        await Harness.write_output(redis, task_id, 1, {"root": {"protocol": "text_chunk", "text": "partial"}})

    @pytest.mark.parametrize(
        "owner",
        [
            pytest.param("0123456789abcdef0123456789abcdef|missions:owner", id="another-replica-same-mission"),
            pytest.param(f"{SharedRedisListener.PROCESS_ID}|missions:other", id="this-replica-another-mission"),
            pytest.param(f"{SharedRedisListener.PROCESS_ID}|missions:owner", id="this-replica-session-torn-down"),
        ],
    )
    async def test_claimed_task_is_refused_without_touching_claim_or_stream(
        self, redis: RedisClient, owner: str
    ) -> None:
        await self._running_task(redis, "claim-1", owner)
        servicer, dial = Harness.gateway(redis)

        response = await servicer.StartStream(Harness.start_request("claim-1"), _Ctx.of())
        await asyncio.sleep(0)

        assert (response.accepted, response.task_id) == (False, "claim-1")
        assert await redis.get("idem:claim-1") == owner.encode()
        assert 0 < await redis._client.ttl("idem:claim-1") <= 500
        assert [e["seq"] for e in await Harness.entries(redis, "claim-1")] == ["0", "1"]
        assert servicer._registry.active_count == 0
        assert dial.calls == []

    async def test_duplicate_on_the_same_gateway_keeps_the_output_written_since_the_first(
        self, redis: RedisClient
    ) -> None:
        servicer, dial = Harness.gateway(redis)
        first = await servicer.StartStream(Harness.start_request("claim-dup"), _Ctx.of())
        await Harness.write_output(redis, "claim-dup", 1, {"root": {"protocol": "text_chunk", "text": "partial"}})
        session = servicer._registry.get("claim-dup")

        second = await servicer.StartStream(Harness.start_request("claim-dup"), _Ctx.of("10.9.9.9:1"))
        await dial.started.wait()

        assert (first.accepted, second.accepted, second.task_id) == (True, False, "claim-dup")
        assert [e["seq"] for e in await Harness.entries(redis, "claim-dup")] == ["0", "1"]
        assert servicer._registry.get("claim-dup") is session
        assert [call["address"] for call in dial.calls] == [_Ctx.ADDRESS]

    async def test_a_task_still_streaming_here_is_refused_even_once_its_claim_key_has_expired(
        self, redis: RedisClient
    ) -> None:
        """The claim TTL can run out under a long task: the live session must still guard its stream."""
        servicer, dial = Harness.gateway(redis)
        assert (await servicer.StartStream(Harness.start_request("claim-ttl"), _Ctx.of())).accepted is True
        await Harness.write_output(redis, "claim-ttl", 1, {"root": {"protocol": "text_chunk", "text": "partial"}})
        session = servicer._registry.get("claim-ttl")
        await redis._client.delete("idem:claim-ttl")

        again = await servicer.StartStream(Harness.start_request("claim-ttl"), _Ctx.of("10.9.9.9:1"))
        await dial.started.wait()

        assert (again.accepted, again.task_id) == (False, "claim-ttl")
        # The running task's output is not wiped and re-seeded, and nobody else is dialed.
        assert [e["seq"] for e in await Harness.entries(redis, "claim-ttl")] == ["0", "1"]
        assert servicer._registry.get("claim-ttl") is session
        assert [call["address"] for call in dial.calls] == [_Ctx.ADDRESS]
        assert await redis.get("idem:claim-ttl") is None

    @pytest.mark.concurrency
    async def test_concurrent_duplicates_yield_exactly_one_accept_one_seed_one_dial(self, redis: RedisClient) -> None:
        servicer, dial = Harness.gateway(redis)

        responses = await asyncio.gather(
            *(
                servicer.StartStream(Harness.start_request("claim-race"), _Ctx.of(f"10.0.0.{n}:50080"))
                for n in range(1, 21)
            )
        )
        await dial.started.wait()
        await asyncio.sleep(0)

        assert sorted(r.accepted for r in responses) == [False] * 19 + [True]
        assert [e["data"]["root"]["protocol"] for e in await Harness.entries(redis, "claim-race")] == ["stream.start"]
        assert len(dial.calls) == 1
        assert servicer._registry.active_count == 1

    async def test_capacity_refusal_releases_the_claim_so_the_task_starts_once_a_slot_frees(
        self, redis: RedisClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("DIGITALKIN_GATEWAY_MAX_STREAMS", "2")
        servicer, dial = Harness.gateway(redis)
        for task_id in ("cap-a", "cap-b"):
            assert (await servicer.StartStream(Harness.start_request(task_id), _Ctx.of())).accepted is True

        refused = await servicer.StartStream(Harness.start_request("cap-c"), _Ctx.of())

        assert (refused.accepted, refused.task_id) == (False, "cap-c")
        assert await Harness.keys(redis) == {"idem:cap-a", "task:cap-a:stream", "idem:cap-b", "task:cap-b:stream"}
        assert servicer._registry.get("cap-c") is None
        assert servicer._registry.get("cap-a") is not None

        await servicer._registry.unregister("cap-a")
        retried = await servicer.StartStream(Harness.start_request("cap-c"), _Ctx.of())
        await asyncio.sleep(0)

        assert retried.accepted is True
        assert [call["task_id"] for call in dial.calls] == ["cap-a", "cap-b", "cap-c"]


@pytest.mark.validation
class TestStreamRejections:
    """A Stream that cannot be served ends in-band: ``stream.error(fatal)`` then ``stream.end``, both seq 0."""

    @staticmethod
    def _fatal(code: str, message: str) -> list[tuple[int, dict[str, Any]]]:
        return [
            (0, {"protocol": "stream.error", "code": code, "message": message, "fatal": True}),
            (0, {"protocol": "stream.end"}),
        ]

    async def test_a_call_closed_before_its_first_frame_yields_nothing(self, redis: RedisClient) -> None:
        servicer, _dial = Harness.gateway(redis)

        assert [r async for r in servicer.Stream(RequestStream([]), FakeServicerContext())] == []

    @pytest.mark.parametrize(
        ("task_id", "data"),
        [
            pytest.param("", {}, id="empty"),
            pytest.param("task with space", {}, id="charset"),
            pytest.param("t" * 257, {}, id="257-chars"),
            pytest.param("bad/id", {"root": {"protocol": "stream.init"}}, id="checked-before-the-init-handshake"),
        ],
    )
    async def test_invalid_task_id(
        self, redis: RedisClient, caplog: pytest.LogCaptureFixture, task_id: str, data: dict[str, Any]
    ) -> None:
        servicer, _dial = Harness.gateway(redis)
        request = Harness.stream_request(task_id, from_seq=10**9, data=data)

        with caplog.at_level("WARNING"):
            responses = [r async for r in servicer.Stream(RequestStream([request]), FakeServicerContext())]

        # The id is the caller's: the log cuts it.
        assert caplog.messages == [f"Stream read refused: invalid task id {task_id[:256]!r}"]
        assert Harness.sentinels(responses) == self._fatal("INVALID_ARGUMENT", "invalid task_id")
        assert [r.task_id for r in responses] == [task_id, task_id]

    @pytest.mark.parametrize(
        ("seqs", "ceiling"),
        [
            pytest.param([4], 6, id="last-seq-plus-stream-end"),
            pytest.param([None, 4], 7, id="seq-less-entry-takes-a-label"),
            pytest.param([None, None], None, id="no-seq-to-measure-from"),
            pytest.param([], None, id="empty-stream"),
        ],
    )
    def test_label_ceiling_is_the_last_seq_plus_the_seq_less_entries_after_it_plus_stream_end(
        self, seqs: list[int | None], ceiling: int | None
    ) -> None:
        """Newest first, behind the eos marker: a frame is labelled stored seq + 1, a seq-less entry the next one."""
        tail = [("0-1", {b"eos": b"true"})] if seqs else []
        tail += [("0-1", {b"pb": b"x"} if seq is None else {b"pb": b"x", b"seq": str(seq).encode()}) for seq in seqs]

        assert GatewayServicer._label_ceiling(tail) == ceiling

    @pytest.mark.parametrize("from_seq", [6, 7])
    async def test_from_seq_is_refused_only_above_the_streams_real_last_label(
        self, redis: RedisClient, from_seq: int
    ) -> None:
        """Stored seq 0..4: labels 1..5 and ``stream.end`` at 6. The bound is the stream, not a configured multiple."""
        for seq in range(5):
            await Harness.write_output(redis, "seq-limit", seq, {"root": {"protocol": "text_chunk", "text": str(seq)}})
        await Harness.write_eos(redis, "seq-limit")
        before = await Harness.entries(redis, "seq-limit")
        servicer, _dial = Harness.gateway(redis)

        responses = [
            r
            async for r in servicer.Stream(
                RequestStream([Harness.stream_request("seq-limit", from_seq=from_seq)]), FakeServicerContext()
            )
        ]

        if from_seq == 6:
            assert Harness.sentinels(responses) == [(7, {"protocol": "stream.end"})]
        else:
            assert Harness.sentinels(responses) == self._fatal("INVALID_ARGUMENT", "seq out of range")
        assert await Harness.entries(redis, "seq-limit") == before

    async def test_a_cursor_far_above_any_configured_multiple_is_served_when_the_stream_is_that_long(
        self, redis: RedisClient
    ) -> None:
        """A long run's real cursor (here 20 001) is not capped at ``maxlen * 10``."""
        await Harness.write_output(redis, "long", 20_000, {"root": {"protocol": "text_chunk", "text": "last"}})
        await Harness.write_eos(redis, "long")
        servicer, _dial = Harness.gateway(redis)

        responses = [
            r
            async for r in servicer.Stream(
                RequestStream([Harness.stream_request("long", from_seq=20_001)]), FakeServicerContext()
            )
        ]

        assert Harness.sentinels(responses) == [(20_002, {"protocol": "stream.end"})]

    async def test_a_cursor_on_an_unknown_task_is_not_found_not_out_of_range(self, redis: RedisClient) -> None:
        servicer, _dial = Harness.gateway(redis)

        responses = [
            r
            async for r in servicer.Stream(
                RequestStream([Harness.stream_request("nobody", from_seq=10**9)]), FakeServicerContext()
            )
        ]

        assert Harness.sentinels(responses) == self._fatal("NOT_FOUND", "task not found")

    async def test_unknown_task_is_not_found_and_reads_no_other_tasks_stream(self, redis: RedisClient) -> None:
        await Harness.write_output(redis, "known-task", 1, {"root": {"protocol": "text_chunk", "text": "not yours"}})
        await Harness.write_eos(redis, "known-task")
        servicer, _dial = Harness.gateway(redis)

        responses = [
            r async for r in servicer.Stream(RequestStream([Harness.stream_request("known")]), FakeServicerContext())
        ]

        assert Harness.sentinels(responses) == self._fatal("NOT_FOUND", "task not found")
        assert [r.task_id for r in responses] == ["known", "known"]

    async def test_stream_init_for_a_call_this_gateway_never_made_is_refused_not_replayed(
        self, redis: RedisClient
    ) -> None:
        """``stream.init`` marks a dial-back-receive: without a matching outbound call it must not read Redis."""
        await Harness.write_output(redis, "m2m-unknown", 1, {"root": {"protocol": "text_chunk", "text": "private"}})
        await Harness.write_eos(redis, "m2m-unknown")
        servicer, _dial = Harness.gateway(redis)
        first = Harness.stream_request("m2m-unknown", data={"root": {"protocol": "stream.init"}})

        responses = [r async for r in servicer.Stream(RequestStream([first]), FakeServicerContext())]

        assert Harness.sentinels(responses) == self._fatal("DIAL_BACK_INTERNAL", "unknown outbound task_id")

    async def test_stream_init_for_an_outbound_call_is_served_by_the_m2m_registry_not_by_redis(
        self, redis: RedisClient
    ) -> None:
        """The peer's frames land on the caller's queue, in order, and the only reply is the cached query."""
        await Harness.write_output(redis, "m2m-out", 1, {"root": {"protocol": "text_chunk", "text": "redis copy"}})
        await Harness.write_eos(redis, "m2m-out")
        servicer, _dial = Harness.gateway(redis)
        queue: asyncio.Queue[Any] = asyncio.Queue()
        query = Harness.struct({"root": {"protocol": "agui_stream", "big": 2**53 + 1, "ratio": 0.1}})
        servicer.m2m.register(
            _M2MCallEntry(task_id="m2m-out", query=query, output_queue=queue, expires_at=1e12, target_key="peer:1")
        )
        pushed = [
            {"root": {"protocol": "stream.start", "task_id": "m2m-out"}},
            {"root": {"protocol": "text_chunk", "text": "from peer"}},
            {"root": {"protocol": "stream.end"}},
            {"root": {"protocol": "text_chunk", "text": "after the end"}},
        ]
        requests = RequestStream(
            [Harness.stream_request("m2m-out", data={"root": {"protocol": "stream.init"}})]
            + [Harness.stream_request("m2m-out", from_seq=n, data=frame) for n, frame in enumerate(pushed, 1)],
            hold_open=True,
        )

        responses = [r async for r in servicer.Stream(requests, FakeServicerContext())]

        assert [(r.seq, r.task_id, r.data) for r in responses] == [(0, "m2m-out", query)]
        received = []
        while not queue.empty():
            received.append(queue.get_nowait())
        # Nothing after stream.end is forwarded; ``None`` closes the caller's queue.
        assert received == [*(Harness.struct(frame) for frame in pushed[:3]), None]

    async def test_a_query_frame_for_a_task_with_an_outbound_call_is_not_taken_for_a_dial_back(
        self, redis: RedisClient
    ) -> None:
        """Only ``stream.init`` selects the dial-back-receive path; the same task_id with a query is a pull."""
        await Harness.write_output(redis, "m2m-pull", 1, {"root": {"protocol": "text_chunk", "text": "redis copy"}})
        await Harness.write_eos(redis, "m2m-pull")
        servicer, _dial = Harness.gateway(redis)
        queue: asyncio.Queue[Any] = asyncio.Queue()
        servicer.m2m.register(
            _M2MCallEntry(
                task_id="m2m-pull", query=Harness.struct({}), output_queue=queue, expires_at=1e12, target_key="peer:1"
            )
        )
        first = Harness.stream_request("m2m-pull", data={"root": {"protocol": "agui_stream"}})

        responses = [r async for r in servicer.Stream(RequestStream([first]), FakeServicerContext())]

        # Labelled by stored seq + 1: the frame stored at seq 1 is wire seq 2.
        assert Harness.sentinels(responses) == [
            (2, {"protocol": "text_chunk", "text": "redis copy"}),
            (3, {"protocol": "stream.end"}),
        ]
        assert queue.empty()


@pytest.mark.lifecycle
class TestStreamEndReleasesTheSession:
    """A ``Stream`` served from a live session hands its slot back and stops the session when it ends."""

    async def test_the_slot_is_free_for_another_task_and_the_session_stopped_once_the_reader_got_stream_end(
        self, redis: RedisClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("DIGITALKIN_GATEWAY_MAX_STREAMS", "1")
        servicer, dial = Harness.gateway(redis)
        assert (await servicer.StartStream(Harness.start_request("slot-a"), _Ctx.of())).accepted is True
        session = servicer._registry.get("slot-a")
        await Harness.write_output(redis, "slot-a", 1, {"root": {"protocol": "text_chunk", "text": "answer"}})
        await Harness.write_eos(redis, "slot-a")
        # While slot-a streams the gateway is full.
        full = await servicer.StartStream(Harness.start_request("slot-b"), _Ctx.of())

        responses = [
            r async for r in servicer.Stream(RequestStream([Harness.stream_request("slot-a")]), FakeServicerContext())
        ]
        after = await servicer.StartStream(Harness.start_request("slot-b"), _Ctx.of())
        await asyncio.sleep(0)

        assert [root["protocol"] for _seq, root in Harness.sentinels(responses)] == [
            "stream.start",
            "text_chunk",
            "stream.end",
        ]
        assert (full.accepted, after.accepted) == (False, True)
        assert servicer._registry.get("slot-a") is None
        assert session is not None
        assert session._stop_event.is_set() is True
        assert [call["task_id"] for call in dial.calls] == ["slot-a", "slot-b"]


@pytest.mark.security
class TestClientUpstreamFrames:
    """What a client sends on ``Stream`` is never output: it is logged by size and keys, then dropped."""

    async def test_client_frames_never_reach_the_output_stream_and_never_delay_its_end(
        self, redis: RedisClient
    ) -> None:
        """The request stream stays open (no half-close): the replay must still end and reap its reader."""
        servicer, _dial = Harness.gateway(redis)
        assert (await servicer.StartStream(Harness.start_request("up-1"), _Ctx.of())).accepted is True
        await Harness.write_output(redis, "up-1", 1, {"root": {"protocol": "text_chunk", "text": "answer"}})
        await Harness.write_eos(redis, "up-1")
        before = await Harness.entries(redis, "up-1")
        forged = {"root": {"protocol": "stream.error", "code": "NOT_FOUND", "message": "forged", "fatal": True}}
        requests = RequestStream(
            [
                Harness.stream_request("up-1", data={"root": {"protocol": "agui_stream", "q": "hello"}}),
                Harness.stream_request("up-1", data=forged),
                Harness.stream_request("another-task", from_seq=5, data={"root": {"protocol": "stream.end"}}),
            ],
            hold_open=True,
        )

        responses = [r async for r in servicer.Stream(requests, FakeServicerContext())]

        assert [(seq, root["protocol"]) for seq, root in Harness.sentinels(responses)] == [
            (1, "stream.start"),
            (2, "text_chunk"),
            (3, "stream.end"),
        ]
        assert await Harness.entries(redis, "up-1") == before
        assert await Harness.keys(redis) == {"idem:up-1", "task:up-1:stream"}
        assert [t for t in asyncio.all_tasks() if t.get_name() == "peer_upstream_up-1" and not t.done()] == []

    async def test_a_client_that_abandons_the_call_mid_replay_leaves_no_reader_behind(self, redis: RedisClient) -> None:
        servicer, _dial = Harness.gateway(redis)
        assert (await servicer.StartStream(Harness.start_request("up-gone"), _Ctx.of())).accepted is True
        requests = RequestStream([Harness.stream_request("up-gone")], hold_open=True)
        call = servicer.Stream(requests, FakeServicerContext())

        first = await anext(call)
        reader = next(t for t in asyncio.all_tasks() if t.get_name() == "peer_upstream_up-gone")
        await call.aclose()

        assert Harness.sentinels([first])[0][1]["protocol"] == "stream.start"
        assert reader.done()

    async def test_dropped_input_is_shown_at_debug_without_its_secrets(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        secret = Harness.stream_request("up-log", data={"api_key": "sk-live-51Hxyz", "note": {"pin": "4921"}})
        empty = Harness.stream_request("up-log")

        with caplog.at_level(logging.DEBUG, logger="digitalkin"):
            await GatewayServicer._read_peer_upstream(
                RequestStream([empty, secret]), "up-log", StreamSession(task_id="up-log")
            )

        dropped = [r for r in caplog.records if "message" in r.getMessage() and "ignored" in r.getMessage()]
        (line,) = [r.getMessage() for r in dropped]
        assert line.startswith("Follow-up message of the client ignored: {")
        assert "note" in line
        assert '"api_key": <redacted>' in line
        assert dropped[0].task_id == "up-log"
        assert "sk-live-51Hxyz" not in caplog.text
        assert dropped[0].levelno == logging.DEBUG

    async def test_the_first_frame_of_a_live_task_is_shown_at_debug_without_its_secrets(
        self, redis: RedisClient, caplog: pytest.LogCaptureFixture
    ) -> None:
        servicer, _dial = Harness.gateway(redis)
        assert (await servicer.StartStream(Harness.start_request("up-first"), _Ctx.of())).accepted is True
        await Harness.write_eos(redis, "up-first")
        first = Harness.stream_request(
            "up-first", data={"root": {"protocol": "agui_stream", "token": "sk-live-51Hxyz"}, "pin": "pin-7731-xq"}
        )

        with caplog.at_level(logging.DEBUG, logger="digitalkin"):
            responses = [r async for r in servicer.Stream(RequestStream([first]), FakeServicerContext())]

        assert [root["protocol"] for _seq, root in Harness.sentinels(responses)] == ["stream.start", "stream.end"]
        dropped = [r for r in caplog.records if "message" in r.getMessage() and "ignored" in r.getMessage()]
        (line,) = [r.getMessage() for r in dropped]
        assert line.startswith("Data of the client's first message ignored: {")
        assert '"token": <redacted>' in line
        assert dropped[0].levelno == logging.DEBUG
        assert dropped[0].task_id == "up-first"
        assert "sk-live-51Hxyz" not in caplog.text

    async def test_reader_stops_at_the_first_frame_after_the_session_is_stopped(self) -> None:
        session = StreamSession(task_id="up-stop")
        session.stop()
        requests = RequestStream([Harness.stream_request("up-stop", data={"n": n}) for n in range(3)])

        await GatewayServicer._read_peer_upstream(requests, "up-stop", session)

        assert requests.consumed == 1

    async def test_a_client_transport_error_ends_the_reader_without_raising(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        broken = BrokenRequestStream(ConnectionResetError("peer reset"))

        with caplog.at_level(logging.ERROR, logger="digitalkin"):
            await GatewayServicer._read_peer_upstream(broken, "up-broken", StreamSession(task_id="up-broken"))

        [record] = [r for r in caplog.records if r.getMessage() == "Failed to read the client's messages"]
        assert record.task_id == "up-broken"
        assert record.exc_info is not None
        assert record.exc_info[0] is ConnectionResetError
