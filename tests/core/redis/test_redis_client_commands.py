"""Every command wrapper of the production ``RedisClient``, executed against fakeredis.

The object under test is ``RedisClient`` itself (only the socket is faked): argument mapping
(``max_id``/``min_id``, ``numkeys``, ``maxlen`` + approximate trimming, ``ex``), return values, and
the split between the default pool and the blocking pool (``xread`` only).
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import pytest

pytest.importorskip("fakeredis")

import fakeredis
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from tests.core.redis.redis_harness import RedisHarness

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator

    from digitalkin.core.task_manager.redis.redis_client import RedisClient

pytestmark = [pytest.mark.comp_core, pytest.mark.timeout(15)]


@pytest.fixture
async def client() -> AsyncGenerator[RedisClient, None]:
    c = RedisHarness.client()
    yield c
    await c.close()


@pytest.mark.unit
class TestPoolSplit:
    """Blocking reads own a pool: ``xread`` never borrows from the pool that carries ``xadd``."""

    async def test_xread_uses_the_blocking_pool_and_nothing_else_does(self) -> None:
        default_server, blocking_server = fakeredis.FakeServer(), fakeredis.FakeServer()
        client = RedisHarness.client(default_server, blocking_server)
        try:
            written = await client.xadd("stream", {"pool": "default"})
            behind_blocking = await client._blocking_client.xadd("stream", {"pool": "blocking"})

            assert await client.xread({"stream": "0-0"}, count=10, block=10) == [
                [b"stream", [(behind_blocking, {b"pool": b"blocking"})]]
            ]
            assert await client.xrevrange("stream") == [(written, {b"pool": b"default"})]
            assert await client.xlen("stream") == 1
        finally:
            await client.close()

    async def test_every_non_blocking_command_stays_on_the_default_pool(self) -> None:
        default_server, blocking_server = fakeredis.FakeServer(), fakeredis.FakeServer()
        client = RedisHarness.client(default_server, blocking_server)
        try:
            await client.set("string", "v", ex=60)
            await client.hset("hash", {"f": "v"})
            await client.xadd("stream", {"f": "v"}, maxlen=10)
            await client.zadd("zset", {"m": 1.0})
            await client.sadd("set", "m")
            await client.decr("counter")
            await client.eval("return redis.call('SET', KEYS[1], ARGV[1])", ["lua"], ["v"])
            await client.expire("hash", 60)
            pipe = client.pipeline()
            pipe.set("piped", "v")
            await pipe.execute()

            assert sorted(await client._client.keys("*")) == [
                b"counter",
                b"hash",
                b"lua",
                b"piped",
                b"set",
                b"stream",
                b"string",
                b"zset",
            ]
            assert await client._blocking_client.keys("*") == []
            assert await client.exists("string", "hash", "stream", "zset", "set", "counter", "lua", "piped") == 8
            assert await client.get("string") == b"v"
            assert await client.hgetall("hash") == {b"f": b"v"}
            assert await client.zrangebyscore("zset") == [b"m"]
            assert await client.smembers("set") == {b"m"}
            assert await client.delete("string", "hash") == 2
            assert await client.zrem("zset", "m") == 1
            assert await client.srem("set", "m") == 1
            assert await client.ping() is True
        finally:
            await client.close()

    async def test_pubsub_is_bound_to_the_default_pool(self) -> None:
        default_server, blocking_server = fakeredis.FakeServer(), fakeredis.FakeServer()
        client = RedisHarness.client(default_server, blocking_server)
        ps = client.pubsub()
        try:
            await ps.subscribe("ch")
            assert (await ps.get_message(timeout=1))["type"] == "subscribe"

            assert await client._blocking_client.publish("ch", b"wrong pool") == 0
            assert await client.publish("ch", b"right pool") == 1
            assert (await ps.get_message(timeout=1))["data"] == b"right pool"
        finally:
            await ps.aclose()
            await client.close()


@pytest.mark.unit
class TestStreamCommands:
    """XADD / XREAD / XLEN / XREVRANGE argument mapping."""

    async def test_xread_returns_only_entries_after_the_given_id_in_order(self, client: RedisClient) -> None:
        ids = [await client.xadd("s", {"pb": bytes([0, i, 255]), "seq": str(i)}) for i in range(5)]
        await client.xadd("other", {"seq": "99"})

        result = await client.xread({"s": ids[1]}, count=10, block=10)

        assert result == [[b"s", [(ids[i], {b"pb": bytes([0, i, 255]), b"seq": str(i).encode()}) for i in (2, 3, 4)]]]

    async def test_xread_count_caps_each_call_and_the_default_is_fifty(self, client: RedisClient) -> None:
        ids = [await client.xadd("s", {"i": str(i)}) for i in range(60)]

        capped = await client.xread({"s": "0-0"}, count=2, block=10)
        default = await client.xread({"s": "0-0"}, block=10)

        assert [entry_id for entry_id, _ in capped[0][1]] == ids[:2]
        assert [entry_id for entry_id, _ in default[0][1]] == ids[:50]

    async def test_xread_with_nothing_new_returns_empty_after_the_block(self, client: RedisClient) -> None:
        last = await client.xadd("s", {"i": "0"})

        assert not await client.xread({"s": last}, count=10, block=20)
        assert not await client.xread({"missing": "0-0"}, count=10, block=20)

    async def test_xadd_ids_are_bytes_and_strictly_increasing(self, client: RedisClient) -> None:
        ids = [await client.xadd("s", {"i": str(i)}) for i in range(20)]

        assert all(isinstance(entry_id, bytes) for entry_id in ids)
        keys = [tuple(int(part) for part in entry_id.split(b"-")) for entry_id in ids]
        assert keys == sorted(set(keys))

    async def test_xadd_without_maxlen_never_trims(self, client: RedisClient) -> None:
        for i in range(300):
            await client.xadd("s", {"i": str(i)})

        assert await client.xlen("s") == 300

    async def test_xadd_maxlen_trims_the_oldest_and_keeps_the_newest(self, client: RedisClient) -> None:
        for i in range(500):
            await client.xadd("s", {"i": str(i)}, maxlen=50)

        length = await client.xlen("s")
        newest = await client.xrevrange("s", count=1)
        oldest = (await client.xread({"s": "0-0"}, count=1, block=10))[0][1][0][1]

        # `~ MAXLEN` trims whole macro nodes: bounded above, never below the cap.
        assert 50 <= length <= 150
        assert newest[0][1] == {b"i": b"499"}
        assert int(oldest[b"i"]) == 500 - length

    async def test_xadd_maxlen_asks_for_approximate_trimming(
        self, client: RedisClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        sent: list[dict[str, Any]] = []
        real_xadd = client._client.xadd

        async def recording_xadd(name: str, fields: dict[str, Any], **kwargs: Any) -> bytes:
            sent.append(kwargs)
            return await real_xadd(name, fields, **kwargs)

        monkeypatch.setattr(client._client, "xadd", recording_xadd)

        await client.xadd("s", {"i": "0"})
        await client.xadd("s", {"i": "1"}, maxlen=7)

        assert sent == [{}, {"maxlen": 7, "approximate": True}]

    async def test_xrevrange_is_newest_first_with_inclusive_bounds(self, client: RedisClient) -> None:
        ids = [await client.xadd("s", {"i": str(i)}) for i in range(5)]

        assert [e for e, _ in await client.xrevrange("s")] == ids[::-1]
        assert [e for e, _ in await client.xrevrange("s", count=2)] == [ids[4], ids[3]]
        assert await client.xrevrange("s", max_id=ids[3].decode(), min_id=ids[1].decode()) == [
            (ids[3], {b"i": b"3"}),
            (ids[2], {b"i": b"2"}),
            (ids[1], {b"i": b"1"}),
        ]
        assert await client.xrevrange("s", max_id=ids[1].decode(), min_id=ids[3].decode()) == []
        assert await client.xrevrange("missing") == []
        assert await client.xlen("missing") == 0


@pytest.mark.unit
class TestKeyAndScriptCommands:
    """SET/GET/DELETE/EXISTS/EXPIRE/DECR/EVAL."""

    async def test_set_ex_is_a_ttl_in_seconds_and_a_plain_set_clears_it(self, client: RedisClient) -> None:
        assert await client.set("k", "text", ex=90) is True
        assert await client.get("k") == b"text"
        assert 88 < await client._client.ttl("k") <= 90
        assert 88_000 < await client._client.pttl("k") <= 90_000

        await client.set("k", b"\x00bin\xff")

        assert await client.get("k") == b"\x00bin\xff"
        assert await client._client.ttl("k") == -1
        assert await client.get("absent") is None

    async def test_delete_and_exists_count_only_the_keys_that_exist(self, client: RedisClient) -> None:
        await client.set("a", "1")
        await client.set("b", "2")
        await client.set("c", "3")

        assert await client.exists("a", "missing", "b", "a") == 3
        assert await client.delete("a", "missing", "c") == 2
        assert await client.exists("a", "b", "c") == 1
        assert await client.get("b") == b"2"
        assert await client.delete("a") == 0

    async def test_expire_reports_whether_the_key_was_there(self, client: RedisClient) -> None:
        await client.hset("h", {"f": "v"})

        assert await client.expire("h", 45) is True
        assert await client.expire("absent", 45) is False
        assert 43 < await client._client.ttl("h") <= 45
        assert await client._client.ttl("absent") == -2

    async def test_decr_returns_the_new_value(self, client: RedisClient) -> None:
        await client.set("n", "10")

        assert [await client.decr("n"), await client.decr("n"), await client.decr("fresh")] == [9, 8, -1]

    @pytest.mark.parametrize(
        ("keys", "args", "expected"),
        [
            pytest.param(["k1", "k2"], ["a1", "a2", "a3"], [2, 3, b"k2", b"a1", b"a3"], id="two-keys-three-args"),
            pytest.param(["k1"], ["a1"], [1, 1, b"k1", b"a1", b"a1"], id="one-each"),
            pytest.param([], ["a1", "a2"], [0, 2, b"-", b"a1", b"a2"], id="no-keys"),
            pytest.param(["k1", "k2", "k3"], [], [3, 0, b"k3", b"-", b"-"], id="no-args"),
        ],
    )
    async def test_eval_splits_keys_from_args(
        self, client: RedisClient, keys: list[str], args: list[str], expected: list[Any]
    ) -> None:
        script = "return {#KEYS, #ARGV, KEYS[#KEYS] or '-', ARGV[1] or '-', ARGV[#ARGV] or '-'}"

        assert await client.eval(script, keys, args) == expected

    async def test_eval_runs_against_the_same_keyspace(self, client: RedisClient) -> None:
        await client.hset("h", {"status": "pending"})
        script = (
            "if redis.call('HGET', KEYS[1], ARGV[1]) == ARGV[2] then "
            "redis.call('HSET', KEYS[1], ARGV[1], ARGV[3]) return 1 end return 0"
        )

        assert await client.eval(script, ["h"], ["status", "pending", "running"]) == 1
        assert await client.eval(script, ["h"], ["status", "pending", "done"]) == 0
        assert await client.hgetall("h") == {b"status": b"running"}


@pytest.mark.unit
class TestCollectionCommands:
    """HASH / SORTED SET / SET wrappers: return counts and exact contents."""

    async def test_hset_counts_added_fields_only_and_hgetall_returns_bytes(self, client: RedisClient) -> None:
        assert await client.hset("h", {"a": "1", "b": b"\x00\x01"}) == 2
        assert await client.hset("h", {"a": "updated", "c": "3"}) == 1
        assert await client.hgetall("h") == {b"a": b"updated", b"b": b"\x00\x01", b"c": b"3"}
        assert await client.hgetall("absent") == {}

    async def test_zrangebyscore_is_inclusive_ordered_by_score_and_open_by_default(self, client: RedisClient) -> None:
        assert await client.zadd("z", {"late": 30.0, "early": 10.0, "mid": 20.0, "far": 40.5}) == 4
        assert await client.zadd("z", {"mid": 20.0, "new": 25.0}) == 1

        assert await client.zrangebyscore("z") == [b"early", b"mid", b"new", b"late", b"far"]
        assert await client.zrangebyscore("z", 20.0, 30.0) == [b"mid", b"new", b"late"]
        assert await client.zrangebyscore("z", "-inf", 10) == [b"early"]
        assert await client.zrangebyscore("z", 30.5, "+inf") == [b"far"]
        assert await client.zrangebyscore("z", 31, 40) == []
        assert await client.zrangebyscore("absent") == []

    async def test_zrem_counts_removed_members(self, client: RedisClient) -> None:
        await client.zadd("z", {"a": 1.0, "b": 2.0, "c": 3.0})

        assert await client.zrem("z", "a", "ghost", "c") == 2
        assert await client.zrangebyscore("z") == [b"b"]

    async def test_set_commands_count_changes_not_arguments(self, client: RedisClient) -> None:
        assert await client.sadd("s", "a", "b", "a") == 2
        assert await client.sadd("s", "b", "c") == 1
        assert await client.srem("s", "a", "ghost") == 1
        assert await client.smembers("s") == {b"b", b"c"}
        assert await client.smembers("absent") == set()


@pytest.mark.unit
class TestPublishAndPipeline:
    """PUBLISH receiver count and pipeline ordering."""

    async def test_publish_returns_the_number_of_receivers(self, client: RedisClient) -> None:
        first, second = client.pubsub(), client.pubsub()
        try:
            assert await client.publish("ch", "nobody") == 0
            await first.subscribe("ch")
            await second.psubscribe("c*")
            await first.get_message(timeout=1)
            await second.get_message(timeout=1)

            assert await client.publish("ch", "text") == 2
            assert await client.publish("other", b"bytes") == 0
            assert (await first.get_message(timeout=1))["data"] == b"text"
            assert (await second.get_message(timeout=1))["channel"] == b"ch"
        finally:
            await first.aclose()
            await second.aclose()

    async def test_pipeline_runs_queued_commands_in_order_in_one_execute(self, client: RedisClient) -> None:
        pipe = client.pipeline()
        pipe.set("p", "1")
        pipe.decr("p")
        pipe.xadd("ps", {"seq": "1"})
        pipe.expire("ps", 30)
        pipe.get("p")

        assert await client.get("p") is None, "nothing is sent before execute()"
        results = await pipe.execute()

        assert [results[0], results[1], results[3], results[4]] == [True, 0, True, b"0"]
        assert await client.xrevrange("ps") == [(results[2], {b"seq": b"1"})]
        assert 28 < await client._client.ttl("ps") <= 30


@pytest.mark.property
class TestRoundTripProperties:
    """Binary safety of the wrappers over arbitrary keys and payloads."""

    @settings(max_examples=40, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture])
    @given(
        key=st.text(min_size=1, max_size=40),
        value=st.binary(max_size=300),
        fields=st.dictionaries(st.text(min_size=1, max_size=12), st.binary(max_size=60), min_size=1, max_size=6),
    )
    async def test_string_and_hash_values_come_back_byte_for_byte(
        self, key: str, value: bytes, fields: dict[str, bytes]
    ) -> None:
        client = RedisHarness.client()
        try:
            await client.set(key, value)
            assert await client.hset(f"h:{key}", dict(fields)) == len(fields)

            assert await client.get(key) == value
            assert await client.hgetall(f"h:{key}") == {name.encode(): data for name, data in fields.items()}
        finally:
            await client.close()

    @settings(max_examples=30, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture])
    @given(payloads=st.lists(st.binary(max_size=80), min_size=1, max_size=15), data=st.data())
    async def test_reading_from_any_entry_returns_exactly_the_suffix(
        self, payloads: list[bytes], data: st.DataObject
    ) -> None:
        client = RedisHarness.client()
        try:
            ids = [await client.xadd("s", {"pb": payload}) for payload in payloads]
            start = data.draw(st.integers(min_value=-1, max_value=len(ids) - 1))
            cursor = "0-0" if start < 0 else ids[start]

            result = await client.xread({"s": cursor}, count=50, block=5)

            tail = [(ids[i], {b"pb": payloads[i]}) for i in range(start + 1, len(ids))]
            assert (result or []) == ([[b"s", tail]] if tail else [])
        finally:
            await client.close()
