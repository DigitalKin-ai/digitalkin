"""``RedisIdempotency`` claim semantics: the real guard, the real Lua script, fakeredis socket.

Contract (``redis_idempotency.py``): the owner is the pair ``{instance_id}|{mission_id}``. ``CLAIMED``
for the first claimer, ``RECLAIMED`` only for that same pair, ``TAKEN`` for anyone else; a refused
claim changes nothing; ``release`` drops the claim of that task only. Paired with the real-Redis
check in ``tests/integration/redis/test_managers_real.py::TestRedisIdempotencyReal``.
TTL behaviour lives in ``test_redis_ttl.py``, the script's wire shape in ``test_redis_lua_scripts.py``.
"""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING, Any

import pytest

pytest.importorskip("fakeredis")

from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from digitalkin.core.task_manager.redis.redis_idempotency import RedisIdempotency
from digitalkin.models.core.redis import ClaimResult
from tests.core.redis.redis_harness import RedisHarness

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator

    from digitalkin.core.task_manager.redis.redis_client import RedisClient

pytestmark = [pytest.mark.comp_core, pytest.mark.idempotency, pytest.mark.timeout(15)]


@pytest.fixture
async def client() -> AsyncGenerator[RedisClient, None]:
    c = RedisHarness.client()
    yield c
    await c.close()


@pytest.mark.idempotency
class TestClaimOutcomes:
    """CLAIMED / RECLAIMED / TAKEN and what each leaves in Redis."""

    @pytest.mark.parametrize(
        ("second", "outcome"),
        [
            pytest.param(("inst_a", "missions:owner"), ClaimResult.RECLAIMED, id="same-instance-same-mission"),
            pytest.param(("inst_b", "missions:owner"), ClaimResult.TAKEN, id="other-replica-same-mission"),
            pytest.param(("inst_a", "missions:other"), ClaimResult.TAKEN, id="same-replica-other-mission"),
            pytest.param(("inst_b", "missions:other"), ClaimResult.TAKEN, id="foreign-replica-and-mission"),
            pytest.param(("inst_a", "missions:owner2"), ClaimResult.TAKEN, id="mission-with-owner-as-prefix"),
            pytest.param(("inst_", "amissions:owner"), ClaimResult.TAKEN, id="same-concatenation-different-split"),
            pytest.param(("INST_A", "missions:owner"), ClaimResult.TAKEN, id="case-differs"),
        ],
    )
    async def test_second_claim_is_judged_against_the_stored_owner(
        self, client: RedisClient, second: tuple[str, str], outcome: ClaimResult
    ) -> None:
        guard = RedisIdempotency(client)

        assert await guard.claim("task-1", "inst_a", "missions:owner") is ClaimResult.CLAIMED
        assert await guard.claim("task-1", *second) is outcome
        assert await client.get("idem:task-1") == b"inst_a|missions:owner", (
            "a refused or repeated claim never rewrites the owner"
        )

    async def test_claims_are_per_task_even_when_one_id_prefixes_another(self, client: RedisClient) -> None:
        guard = RedisIdempotency(client)

        results = [
            await guard.claim("t1", "inst_a", "missions:m"),
            await guard.claim("t10", "inst_b", "missions:n"),
            await guard.claim("t1", "inst_b", "missions:n"),
            await guard.claim("t10", "inst_b", "missions:n"),
            await guard.claim("t", "inst_c", "missions:m"),
            await guard.claim("t1", "inst_a", "missions:m"),
        ]

        assert results == [
            ClaimResult.CLAIMED,
            ClaimResult.CLAIMED,
            ClaimResult.TAKEN,
            ClaimResult.RECLAIMED,
            ClaimResult.CLAIMED,
            ClaimResult.RECLAIMED,
        ]
        assert {key: await client.get(key) for key in sorted(await client._client.keys("*"))} == {
            b"idem:t": b"inst_c|missions:m",
            b"idem:t1": b"inst_a|missions:m",
            b"idem:t10": b"inst_b|missions:n",
        }

    async def test_a_pre_existing_foreign_claim_is_taken_not_adopted(self, client: RedisClient) -> None:
        # A claim left by another replica (or another SDK version): any value that is not this owner's.
        await client.set("idem:task-1", "replica-9|missions:theirs", ex=600)
        guard = RedisIdempotency(client)

        assert await guard.claim("task-1", "inst_a", "missions:mine") is ClaimResult.TAKEN
        assert await client.get("idem:task-1") == b"replica-9|missions:theirs"

    async def test_an_expired_claim_can_be_claimed_by_someone_else(self, client: RedisClient) -> None:
        guard = RedisIdempotency(client)
        await guard.claim("task-1", "inst_a", "missions:m")
        await client._client.pexpire("idem:task-1", 1)
        await asyncio.sleep(0.03)

        assert await guard.claim("task-1", "inst_b", "missions:n") is ClaimResult.CLAIMED
        assert await client.get("idem:task-1") == b"inst_b|missions:n"


@pytest.mark.lifecycle
class TestRelease:
    """``release`` drops exactly one task's claim so a retry can start at once."""

    async def test_release_frees_only_that_task(self, client: RedisClient) -> None:
        guard = RedisIdempotency(client)
        for task_id in ("t1", "t10", "t2"):
            await guard.claim(task_id, "inst_a", "missions:m")

        await guard.release("t1")

        assert sorted(await client._client.keys("*")) == [b"idem:t10", b"idem:t2"]
        assert await guard.claim("t10", "inst_b", "missions:m") is ClaimResult.TAKEN
        assert await guard.claim("t1", "inst_b", "missions:n") is ClaimResult.CLAIMED
        assert await client.get("idem:t1") == b"inst_b|missions:n"

    async def test_the_releasing_owner_starts_over_with_claimed_not_reclaimed(self, client: RedisClient) -> None:
        guard = RedisIdempotency(client)
        await guard.claim("t1", "inst_a", "missions:m")
        await guard.release("t1")

        assert await guard.claim("t1", "inst_a", "missions:m") is ClaimResult.CLAIMED
        assert await guard.claim("t1", "inst_a", "missions:m") is ClaimResult.RECLAIMED

    async def test_release_of_an_unknown_task_is_a_no_op(self, client: RedisClient) -> None:
        guard = RedisIdempotency(client)
        await guard.claim("t1", "inst_a", "missions:m")

        await guard.release("never-claimed")
        await guard.release("never-claimed")

        assert await client._client.keys("*") == [b"idem:t1"]


@pytest.fixture
def networked(client: RedisClient, monkeypatch: pytest.MonkeyPatch) -> RedisClient:
    """The client with a yield before every round trip, as a socket has.

    fakeredis answers each command without yielding, so a GET-then-SET claim would never interleave
    and these races would pass on a non-atomic guard.

    Returns:
        The same client.
    """
    real_execute = client._client.execute_command

    async def execute_command(*args: Any, **kwargs: Any) -> Any:
        await asyncio.sleep(0)
        return await real_execute(*args, **kwargs)

    monkeypatch.setattr(client._client, "execute_command", execute_command)
    return client


@pytest.mark.concurrency
class TestConcurrentClaims:
    """Concurrent callers can never both win, even when every round trip yields to the others."""

    async def test_exactly_one_of_many_replicas_wins_and_is_the_recorded_owner(self, networked: RedisClient) -> None:
        client = networked
        guards = [RedisIdempotency(client) for _ in range(25)]

        results = await asyncio.gather(
            *(g.claim("task-1", f"inst_{i}", f"missions:{i % 3}") for i, g in enumerate(guards))
        )

        winners = [i for i, r in enumerate(results) if r is ClaimResult.CLAIMED]
        assert len(winners) == 1
        assert [r for i, r in enumerate(results) if i != winners[0]] == [ClaimResult.TAKEN] * 24
        assert await client.get("idem:task-1") == f"inst_{winners[0]}|missions:{winners[0] % 3}".encode()

    async def test_one_replica_retrying_concurrently_claims_once(self, networked: RedisClient) -> None:
        guard = RedisIdempotency(networked)

        results = await asyncio.gather(*(guard.claim("task-1", "inst_a", "missions:m") for _ in range(10)))

        assert sorted(r.name for r in results) == ["CLAIMED"] + ["RECLAIMED"] * 9

    async def test_release_racing_with_claims_never_yields_two_owners_at_once(self, networked: RedisClient) -> None:
        client = networked
        guard = RedisIdempotency(client)
        await guard.claim("task-1", "inst_a", "missions:m")

        results = await asyncio.gather(
            guard.claim("task-1", "inst_b", "missions:n"),
            guard.release("task-1"),
            guard.claim("task-1", "inst_c", "missions:o"),
            guard.claim("task-1", "inst_b", "missions:n"),
        )

        claims = [r for r in results if r is not None]
        assert claims.count(ClaimResult.CLAIMED) <= 1
        owner = await client.get("idem:task-1")
        if ClaimResult.CLAIMED in claims:
            assert owner in {b"inst_b|missions:n", b"inst_c|missions:o"}
        else:
            assert owner is None


@pytest.mark.property
class TestClaimModel:
    """Any interleaving of claims and releases matches a one-owner-per-task model."""

    @settings(max_examples=60, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture])
    @given(
        ops=st.lists(
            st.tuples(
                st.sampled_from(["claim", "claim", "claim", "release"]),
                st.sampled_from(["t", "t1", "t:1"]),
                st.sampled_from(["inst_a", "inst_b", "inst"]),
                st.sampled_from(["missions:m", "missions:n", "_a|missions:m", ""]),
            ),
            min_size=1,
            max_size=25,
        )
    )
    async def test_outcomes_follow_the_owner_model(self, ops: list[tuple[str, str, str, str]]) -> None:
        client = RedisHarness.client()
        guard = RedisIdempotency(client)
        owners: dict[str, tuple[str, str]] = {}
        try:
            for op, task_id, instance_id, mission_id in ops:
                if op == "release":
                    await guard.release(task_id)
                    owners.pop(task_id, None)
                    continue
                expected = (
                    ClaimResult.CLAIMED
                    if task_id not in owners
                    else ClaimResult.RECLAIMED
                    if owners[task_id] == (instance_id, mission_id)
                    else ClaimResult.TAKEN
                )
                owners.setdefault(task_id, (instance_id, mission_id))
                assert await guard.claim(task_id, instance_id, mission_id) is expected

            assert {k.decode(): await client.get(k) for k in await client._client.keys("*")} == {
                f"idem:{task_id}": f"{instance}|{mission}".encode() for task_id, (instance, mission) in owners.items()
            }
        finally:
            await client.close()
