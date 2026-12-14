"""The idempotency claim as it crosses the wire: one Lua EVAL out, one Redis reply in.

The script under test is the one ``RedisIdempotency.claim`` really sends (captured at the
``RedisClient.eval`` boundary and executed by fakeredis' Lua), never a copy kept in the test.
Contract (``redis_idempotency.py``): "The GET/SET is a single Lua eval so concurrent callers can
never both win. The script returns the ``ClaimResult`` integer value (0/1/2) — a Redis integer
reply"; "An unexpected nil reply is treated as TAKEN so we never double-execute".
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import pytest

pytest.importorskip("fakeredis")

from digitalkin.core.task_manager.redis.redis_idempotency import RedisIdempotency
from digitalkin.models.core.redis import ClaimResult
from digitalkin.models.settings.redis import get_redis_settings
from tests.core.redis.redis_harness import RedisHarness

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator

    from digitalkin.core.task_manager.redis.redis_client import RedisClient

pytestmark = [pytest.mark.comp_core, pytest.mark.timeout(15)]


class EvalTap:
    """Records every EVAL the guard sends and lets a test substitute the server's reply."""

    def __init__(self, client: RedisClient, monkeypatch: pytest.MonkeyPatch, replies: list[Any] | None = None) -> None:
        self.calls: list[tuple[str, list[str], list[str]]] = []
        self._replies = replies
        self._real_eval = client.eval
        monkeypatch.setattr(client, "eval", self._eval)

    async def _eval(self, script: str, keys: list[str], args: list[str]) -> Any:
        self.calls.append((script, list(keys), list(args)))
        if self._replies is not None:
            return self._replies.pop(0)
        return await self._real_eval(script, keys, args)


@pytest.fixture
async def client() -> AsyncGenerator[RedisClient, None]:
    c = RedisHarness.client()
    yield c
    await c.close()


@pytest.mark.idempotency
class TestClaimScriptRequest:
    """What the guard sends: a single atomic EVAL on the one declared key."""

    async def test_claim_is_one_eval_on_the_declared_key_and_nothing_else(
        self, client: RedisClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("DIGITALKIN_REDIS_IDEM_TTL", "777")
        get_redis_settings.cache_clear()
        commands: list[Any] = []
        real_execute = client._client.execute_command

        async def recording_execute(*args: Any, **kwargs: Any) -> Any:
            commands.append(args[0])
            return await real_execute(*args, **kwargs)

        monkeypatch.setattr(client._client, "execute_command", recording_execute)
        tap = EvalTap(client, monkeypatch)

        assert await RedisIdempotency(client).claim("task:with:colons", "inst_a", "missions:m") is ClaimResult.CLAIMED

        assert commands == ["EVAL"], "a GET followed by a SET from Python would let two callers both win"
        assert [(keys, args) for _, keys, args in tap.calls] == [
            (["idem:task:with:colons"], ["inst_a|missions:m", "777"])
        ]

    async def test_the_sent_script_only_touches_its_keys_argument(
        self, client: RedisClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        tap = EvalTap(client, monkeypatch)
        await RedisIdempotency(client).claim("t1", "inst_a", "missions:m")
        script = tap.calls[0][0]
        monkeypatch.undo()

        # Replayed verbatim on another key: the script must not carry a hard-coded key name.
        assert await client.eval(script, ["elsewhere"], ["owner-x", "30"]) == ClaimResult.CLAIMED.value
        assert sorted(await client._client.keys("*")) == [b"elsewhere", b"idem:t1"]
        assert await client.get("elsewhere") == b"owner-x"
        assert 28 < await client._client.ttl("elsewhere") <= 30, (
            "ARGV[2] arrives as a string and must be applied as seconds"
        )

    async def test_the_same_script_text_is_sent_for_every_branch(
        self, client: RedisClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        tap = EvalTap(client, monkeypatch)
        guard = RedisIdempotency(client)

        await guard.claim("t1", "inst_a", "missions:m")
        await guard.claim("t1", "inst_a", "missions:m")
        await guard.claim("t1", "inst_b", "missions:m")

        assert len({script for script, _, _ in tap.calls}) == 1, "one cached script, the branch is decided inside Redis"


@pytest.mark.wire
class TestClaimScriptReply:
    """What comes back: the raw Redis reply of each branch, and how odd replies are decoded."""

    async def test_each_branch_replies_with_the_pinned_integer(
        self, client: RedisClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        tap = EvalTap(client, monkeypatch)
        await RedisIdempotency(client).claim("t1", "inst_a", "missions:m")
        script = tap.calls[0][0]
        monkeypatch.undo()

        replies = [
            await client.eval(script, ["idem:t9"], ["inst_a|missions:m", "60"]),
            await client.eval(script, ["idem:t9"], ["inst_a|missions:m", "60"]),
            await client.eval(script, ["idem:t9"], ["inst_b|missions:m", "60"]),
        ]

        # Replicas of different SDK versions share these keys: the integers are a wire constant.
        assert replies == [1, 2, 0]
        assert [type(r) for r in replies] == [int, int, int]
        assert [ClaimResult(r) for r in replies] == [ClaimResult.CLAIMED, ClaimResult.RECLAIMED, ClaimResult.TAKEN]

    @pytest.mark.parametrize(
        ("reply", "outcome"),
        [
            pytest.param(1, ClaimResult.CLAIMED, id="int-1"),
            pytest.param(2, ClaimResult.RECLAIMED, id="int-2"),
            pytest.param(0, ClaimResult.TAKEN, id="int-0-is-not-nil"),
            pytest.param(b"1", ClaimResult.CLAIMED, id="bytes-1"),
            pytest.param(b"2", ClaimResult.RECLAIMED, id="bytes-2"),
            pytest.param(b"0", ClaimResult.TAKEN, id="bytes-0"),
            pytest.param("2", ClaimResult.RECLAIMED, id="str-2"),
            pytest.param(None, ClaimResult.TAKEN, id="nil-never-double-executes"),
        ],
    )
    async def test_reply_decoding(
        self, client: RedisClient, monkeypatch: pytest.MonkeyPatch, reply: Any, outcome: ClaimResult
    ) -> None:
        EvalTap(client, monkeypatch, replies=[reply])

        assert await RedisIdempotency(client).claim("t1", "inst_a", "missions:m") is outcome

    @pytest.mark.parametrize("reply", [3, b"9", -1])
    async def test_an_out_of_range_reply_is_never_read_as_a_win(
        self, client: RedisClient, monkeypatch: pytest.MonkeyPatch, reply: Any
    ) -> None:
        EvalTap(client, monkeypatch, replies=[reply])

        try:
            outcome = await RedisIdempotency(client).claim("t1", "inst_a", "missions:m")
        except ValueError:
            return
        assert outcome is ClaimResult.TAKEN
