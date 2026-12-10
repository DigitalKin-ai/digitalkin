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
        self, client: RedisClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("DIGITALKIN_REDIS_OUTBOX_TTL", "300")
        get_redis_settings.cache_clear()
        outbox = RedisOutbox(client)
        await outbox.keep("cost", "k1", "one")

        await outbox.bury("cost", "k1", "one", "[UNAUTHENTICATED] Invalid or inactive task")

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

        assert any("[VALIDATE OUTBOX-UNAVAILABLE] cost write key=k1" in r.getMessage() for r in caplog.records)
