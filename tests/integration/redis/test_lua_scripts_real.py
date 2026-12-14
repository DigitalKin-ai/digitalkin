"""The SDK's Lua scripts, run by the production callers against real Redis.

fakeredis[lua] diverges most from real Redis on Lua semantics (``false`` for a missing GET,
``SET ... 'EX'``, integer vs bulk replies, ``string.find`` in plain mode), so the scripts are
exercised here through the classes that own them, never as inline copies:

- ``RedisIdempotency.claim`` — atomic GET/SET claim (``CLAIMED`` / ``RECLAIMED`` / ``TAKEN``);
- ``GatewayServicer.SendSignal`` — owner check + tombstone + publish in one eval.

(The third script, ``StartStream``'s compare-and-delete of a foreign tombstone, is covered in
``test_redis_keys_real.py``.)
"""

from __future__ import annotations

import asyncio
import json
import time
from typing import TYPE_CHECKING, Any

import pytest
from typing_extensions import Self

from digitalkin.core.task_manager.redis.redis_client import RedisClient
from digitalkin.core.task_manager.redis.redis_idempotency import RedisIdempotency
from digitalkin.models.core.redis import ClaimResult
from tests.integration.redis._sdk_stack import SdkStack

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

pytestmark = [pytest.mark.integration, pytest.mark.comp_core, pytest.mark.timeout(20)]


@pytest.mark.idempotency
class TestClaimScript:
    """Docstring contract of ``RedisIdempotency.claim``."""

    async def test_claim_sequence_across_owners_missions_and_release(self, redis_client: RedisClient) -> None:
        idem = RedisIdempotency(redis_client)
        steps: list[tuple[str, str, ClaimResult]] = [
            ("inst_1", "missions:m", ClaimResult.CLAIMED),
            ("inst_1", "missions:m", ClaimResult.RECLAIMED),
            # The owner is the pair: the same replica under another mission does not own the task,
            ("inst_1", "missions:other", ClaimResult.TAKEN),
            # nor does an instance id that merely extends, or is a prefix of, the owner's.
            ("inst_12", "missions:m", ClaimResult.TAKEN),
            ("inst_", "missions:m", ClaimResult.TAKEN),
            ("inst_2", "missions:m", ClaimResult.TAKEN),
            ("inst_1", "missions:m", ClaimResult.RECLAIMED),
        ]

        assert [await idem.claim("task_a", inst, mission) for inst, mission, _ in steps] == [r for _, _, r in steps]
        assert await redis_client.get("idem:task_a") == b"inst_1|missions:m"

        await idem.release("task_a")
        assert await idem.claim("task_a", "inst_2", "missions:m") is ClaimResult.CLAIMED
        assert await redis_client.get("idem:task_a") == b"inst_2|missions:m"

    async def test_a_claim_on_one_task_says_nothing_about_a_task_whose_id_extends_it(
        self, redis_client: RedisClient
    ) -> None:
        idem = RedisIdempotency(redis_client)
        assert await idem.claim("task", "inst_1", "missions:m") is ClaimResult.CLAIMED

        assert await idem.claim("task:1", "inst_2", "missions:m") is ClaimResult.CLAIMED
        await idem.release("task")

        assert await redis_client.get("idem:task:1") == b"inst_2|missions:m"

    @pytest.mark.concurrency
    async def test_concurrent_replicas_never_both_win(self, redis_client: RedisClient) -> None:
        """Forty replicas, each on its own connection, claim the same task at once: exactly one executes."""
        replicas = [RedisClient(redis_client.url) for _ in range(8)]
        try:
            results = await asyncio.gather(*[
                RedisIdempotency(replicas[i % 8]).claim("contended", f"replica_{i}", "missions:m") for i in range(40)
            ])
        finally:
            for replica in replicas:
                await replica.close()

        winners = [i for i, result in enumerate(results) if result is ClaimResult.CLAIMED]
        assert len(winners) == 1
        assert results.count(ClaimResult.TAKEN) == 39
        assert await redis_client.get("idem:contended") == f"replica_{winners[0]}|missions:m".encode()

    async def test_the_script_replies_a_redis_integer(self, redis_client: RedisClient) -> None:
        """The enum is built from the reply: real Redis must hand back the integer the script returns."""
        script_reply: list[Any] = []
        original = redis_client.eval

        async def _spy(script: str, keys: list[str], args: list[str]) -> Any:
            script_reply.append(await original(script, keys, args))
            return script_reply[-1]

        redis_client.eval = _spy  # type: ignore[method-assign]
        try:
            idem = RedisIdempotency(redis_client)
            await idem.claim("typed", "a", "missions:m")
            await idem.claim("typed", "a", "missions:m")
            await idem.claim("typed", "b", "missions:m")
        finally:
            redis_client.eval = original  # type: ignore[method-assign]

        assert script_reply == [ClaimResult.CLAIMED.value, ClaimResult.RECLAIMED.value, ClaimResult.TAKEN.value]
        assert all(type(reply) is int for reply in script_reply)

    async def test_a_nil_reply_counts_as_taken_so_the_task_never_runs_twice(
        self, redis_client: RedisClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A proxy in front of Redis may answer nil: the claim must fail closed (``claim`` docs)."""
        original = redis_client.eval

        async def _nil(script: str, keys: list[str], args: list[str]) -> Any:
            await original(script, keys, args)  # the claim really lands; only the reply is lost
            return None

        monkeypatch.setattr(redis_client, "eval", _nil)
        outcome = await RedisIdempotency(redis_client).claim("nil-reply", "a", "missions:m")

        assert outcome is ClaimResult.TAKEN


class _Tap:
    """A raw subscriber on every ``signal_ch:*`` channel — what any replica's listener would receive."""

    def __init__(self, redis_client: RedisClient) -> None:
        self._pubsub = redis_client.pubsub()

    async def __aenter__(self) -> Self:
        await self._pubsub.psubscribe("signal_ch:*")
        await self._pubsub.get_message(timeout=1.0)
        return self

    async def __aexit__(self, *_: object) -> None:
        await self._pubsub.aclose()

    async def drain(self) -> list[tuple[str, dict[str, Any]]]:
        """Every message published so far, as ``(channel, payload)``."""
        out: list[tuple[str, dict[str, Any]]] = []
        while (msg := await self._pubsub.get_message(ignore_subscribe_messages=True, timeout=0.3)) is not None:
            out.append((msg["channel"].decode(), json.loads(msg["data"])))
        return out


@pytest.fixture
async def stack(redis_client: RedisClient) -> AsyncIterator[SdkStack]:
    async with SdkStack.running(redis_client) as running:
        yield running


@pytest.mark.security
class TestSendSignalScript:
    """``docs/gateway_protocol.md``: a cancel is tied to the caller's ``x-mission-id``.

    It is refused when another mission owns the task and accepted unchecked without the
    header; the tombstone is still written for a task with no claim yet (``success=false``).
    """

    @pytest.mark.parametrize(
        ("owner", "caller", "success", "tombstone"),
        [
            ("proc|missions:owner", "missions:owner", True, b"missions:owner"),
            ("proc|missions:owner", "missions:intruder", False, None),
            ("proc|missions:owner", "", True, b""),
            # Equality, not a prefix or substring match, in either direction.
            ("proc|missions:owner", "missions:own", False, None),
            ("proc|missions:owner", "missions:owner2", False, None),
            ("proc|missions:owner", "owner", False, None),
            # The mission is everything after the FIRST separator.
            ("proc|missions:a|b", "missions:a|b", True, b"missions:a|b"),
            ("proc|missions:a|b", "b", False, None),
            # A claim written without a mission part cannot be checked: let through.
            ("legacy-owner", "missions:anyone", True, b"missions:anyone"),
            # No claim yet: tombstone and publish still happen, the answer is success=false.
            (None, "missions:early", False, b"missions:early"),
            (None, "", False, b""),
        ],
    )
    async def test_ownership_table(
        self,
        redis_client: RedisClient,
        stack: SdkStack,
        owner: str | None,
        caller: str,
        success: bool,
        tombstone: bytes | None,
    ) -> None:
        if owner is not None:
            await redis_client.set("idem:owned", owner, ex=60)
        # A neighbour task of the caller's own mission: its channel and keys must stay silent.
        await redis_client.set("idem:owned2", f"proc|{caller}", ex=60)
        before_ns = time.time_ns()

        async with _Tap(redis_client) as tap:
            resp = await stack.cancel("owned", mission_id=caller)
            published = await tap.drain()

        assert (resp.success, resp.task_id) == (success, "owned")
        assert await redis_client.get("cancel:owned") == tombstone
        assert await redis_client.exists("cancel:owned2") == 0
        if tombstone is None:
            assert published == []
        else:
            ((channel, payload),) = published
            assert channel == "signal_ch:owned"
            assert {k: v for k, v in payload.items() if k != "published_at_ns"} == {
                "action": "cancel",
                "task_id": "owned",
            }
            assert before_ns <= payload["published_at_ns"] <= time.time_ns()

    @pytest.mark.parametrize("task_id", ["", "bad id", "a/b", "x" * 257, "task\nid"])
    async def test_an_invalid_task_id_never_reaches_the_script(
        self, redis_client: RedisClient, stack: SdkStack, task_id: str
    ) -> None:
        async with _Tap(redis_client) as tap:
            resp = await stack.cancel(task_id, mission_id="missions:m")
            published = await tap.drain()

        assert resp.success is False
        assert published == []
        assert [k async for k in redis_client._client.scan_iter(match="*")] == []
