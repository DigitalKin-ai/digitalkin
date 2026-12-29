"""RedisOutbox: the durable copy of the writes no answer confirmed.

Contract (``redis_outbox.py``): one hash per service, ``outbox:{service}``, keyed by the write's
idempotency key; a refused write moves to ``outbox:dead:{service}`` with its refusal; both carry
``DIGITALKIN_REDIS_OUTBOX_TTL``; a Redis failure never raises into the write it backs.
"""

from __future__ import annotations

import json
import logging
from typing import TYPE_CHECKING

import pytest

pytest.importorskip("fakeredis")

import fakeredis

from digitalkin.core.task_manager.redis.redis_outbox import RedisOutbox
from digitalkin.models.settings.redis import get_redis_settings
from tests.core.redis.redis_harness import RedisHarness

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator

    from digitalkin.core.task_manager.redis.redis_client import RedisClient

pytestmark = [pytest.mark.comp_core, pytest.mark.timeout(15)]


@pytest.fixture
def server() -> fakeredis.FakeServer:
    return fakeredis.FakeServer()


@pytest.fixture
async def client(server: fakeredis.FakeServer) -> AsyncGenerator[RedisClient, None]:
    c = RedisHarness.client(server)
    yield c
    await c.close()


@pytest.mark.contract
class TestOutbox:
    async def test_a_kept_write_is_read_back_under_its_key_with_the_ttl(
        self, client: RedisClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("DIGITALKIN_REDIS_OUTBOX_TTL", "120")
        get_redis_settings.cache_clear()
        outbox = RedisOutbox(client)

        assert await outbox.keep("cost", "k1", '{"n": 1}') is True
        assert await outbox.keep("cost", "k2", '{"n": 2}') is True
        assert await outbox.keep("cost", "k1", '{"n": 1}') is True

        assert await outbox.entries("cost") == {"k1": '{"n": 1}', "k2": '{"n": 2}'}
        assert await outbox.entries("storage") == {}
        assert 0 < await client._client.ttl("outbox:cost") <= 120

    async def test_a_released_write_is_gone_and_the_others_stay(self, client: RedisClient) -> None:
        outbox = RedisOutbox(client)
        await outbox.keep("cost", "k1", "one")
        await outbox.keep("cost", "k2", "two")

        await outbox.release("cost", "k1")
        await outbox.release("cost", "never-kept")

        assert await outbox.entries("cost") == {"k2": "two"}

    async def test_a_buried_write_leaves_the_outbox_for_the_dead_letters_with_its_refusal(
        self, client: RedisClient, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        monkeypatch.setenv("DIGITALKIN_REDIS_OUTBOX_TTL", "300")
        get_redis_settings.cache_clear()
        outbox = RedisOutbox(client)
        await outbox.keep("cost", "k1", "one")

        with caplog.at_level(logging.DEBUG, logger="digitalkin"):
            await outbox.bury("cost", "k1", "one", "[UNAUTHENTICATED] Invalid or inactive task")

        # The strategy that gives the write up logs the loss: here, only where the write went.
        assert [(r.levelno, r.getMessage()) for r in caplog.records] == [
            (logging.DEBUG, "The cost write k1 will not be sent again, kept in outbox:dead:cost")
        ]

        assert await outbox.entries("cost") == {}
        dead = await client.hgetall("outbox:dead:cost")
        assert list(dead) == [b"k1"]
        letter = json.loads(dead[b"k1"])
        assert (letter["entry"], letter["reason"]) == ("one", "[UNAUTHENTICATED] Invalid or inactive task")
        assert 0 < await client._client.ttl("outbox:dead:cost") <= 300

    async def test_redis_down_never_raises_and_the_keep_says_it_did_not_hold_the_write(
        self, client: RedisClient, server: fakeredis.FakeServer, caplog: pytest.LogCaptureFixture
    ) -> None:
        outbox = RedisOutbox(client)
        server.connected = False

        with caplog.at_level(logging.WARNING, logger="digitalkin"):
            assert await outbox.keep("cost", "k1", "one") is False
            await outbox.release("cost", "k1")
            await outbox.bury("cost", "k1", "one", "refused")
            assert await outbox.entries("cost") == {}

        kept = [r for r in caplog.records if r.getMessage().startswith("Unconfirmed cost write k1 not stored in Redis")]
        assert len(kept) == 1
        # True for a refused write and for an entry nobody could read.
        assert [r.getMessage() for r in caplog.records if "outbox:dead:cost" in r.getMessage()][0].startswith(
            "Abandoned cost write k1 not moved to outbox:dead:cost, it may be sent again at the next start: "
        )

    async def test_a_write_redis_refuses_is_told_without_the_entry_it_holds(
        self, client: RedisClient, caplog: pytest.LogCaptureFixture
    ) -> None:
        """redis-py puts the start of the refused command, the entry included, in the text of its error."""
        await client._client.set("outbox:cost", "not a hash")
        await client._client.set("outbox:dead:cost", "not a hash")
        outbox = RedisOutbox(client)

        with caplog.at_level(logging.INFO, logger="digitalkin"):
            assert await outbox.keep("cost", "k1", "PATIENT-NAME") is False
            await outbox.bury("cost", "k1", "PATIENT-NAME", "refused")

        assert "PATIENT-NAME" not in caplog.text
        refusal = "ResponseError: WRONGTYPE Operation against a key holding the wrong kind of value"
        assert caplog.messages == [
            f"Unconfirmed cost write k1 not stored in Redis: {refusal}",
            "Abandoned cost write k1 not moved to outbox:dead:cost, it may be sent again at the next start: " + refusal,
        ]
