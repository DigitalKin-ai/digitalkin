"""GrpcClientWrapper channel cache: sharing, ref counting, eviction and stub caching.

The channels are real ``grpc.aio`` channels (lazy: nothing listens on the dialed ports), so
"closed" is read from the channel's own connectivity state instead of a mock's call count.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import grpc
import grpc.aio
import pytest

from digitalkin.core.resilience.bulkhead import Bulkhead
from digitalkin.grpc_servers.utils.circuit_breaker import CircuitBreaker
from digitalkin.grpc_servers.utils.grpc_client_wrapper import GrpcClientWrapper
from digitalkin.models.grpc_servers.models import ClientConfig, ClientCredentials, GrpcCompression
from digitalkin.models.settings.utils.channel import ControlFlow, SecurityMode

if TYPE_CHECKING:
    from collections.abc import AsyncIterator
    from pathlib import Path

pytestmark = [pytest.mark.comp_grpc_server, pytest.mark.grpc, pytest.mark.timeout(15)]


class _Cache:
    """Read-only view of the wrapper's class-level cache, plus config builders."""

    @staticmethod
    def config(host: str = "127.0.0.1", port: int = 50051, **overrides: Any) -> ClientConfig:
        return ClientConfig(**{
            "host": host,
            "port": port,
            "mode": ControlFlow.ASYNC,
            "security": SecurityMode.INSECURE,
            "compression": GrpcCompression.GZIP,
            **overrides,
        })

    @staticmethod
    def closed(channel: grpc.aio.Channel) -> bool:
        return channel.get_state() == grpc.ChannelConnectivity.SHUTDOWN

    @staticmethod
    def refs() -> dict[str, int]:
        return dict(GrpcClientWrapper._ref_counts)

    @staticmethod
    def wrapper(config: ClientConfig, service_name: str = "UnknownService") -> GrpcClientWrapper:
        instance = GrpcClientWrapper()
        instance.service_name = service_name
        instance._init_channel(config)
        return instance


class _StubA:
    def __init__(self, channel: object) -> None:
        self.channel = channel


class _StubB(_StubA):
    pass


@pytest.fixture(autouse=True)
async def _clean_cache() -> AsyncIterator[None]:
    """Close whatever a test left cached; the caches and the breaker/bulkhead registries are process-wide."""
    await GrpcClientWrapper.close_all_cached_channels()
    Bulkhead.clear_all()
    yield
    await GrpcClientWrapper.close_all_cached_channels()
    Bulkhead.clear_all()


@pytest.mark.unit
class TestChannelSharing:
    """One channel per ``address:security:compression``; anything else in the config is not part of the key."""

    async def test_same_target_shares_one_channel_and_counts_each_holder(self) -> None:
        first, second, third = (_Cache.wrapper(_Cache.config()) for _ in range(3))

        assert first._channel is second._channel is third._channel
        assert _Cache.refs() == {"127.0.0.1:50051:insecure:gzip": 3}

    @pytest.mark.parametrize(
        ("other", "other_key"),
        [
            ({"host": "127.0.0.2"}, "127.0.0.2:50051:insecure:gzip"),
            ({"port": 50052}, "127.0.0.1:50052:insecure:gzip"),
            ({"compression": GrpcCompression.NONE}, "127.0.0.1:50051:insecure:none"),
            ({"compression": GrpcCompression.DEFLATE}, "127.0.0.1:50051:insecure:deflate"),
        ],
        ids=["host", "port", "no_compression", "deflate"],
    )
    async def test_a_target_differing_in_one_key_part_gets_its_own_channel(
        self, other: dict[str, Any], other_key: str
    ) -> None:
        base, different = _Cache.wrapper(_Cache.config()), _Cache.wrapper(_Cache.config(**other))

        assert base._channel is not different._channel
        assert _Cache.refs() == {"127.0.0.1:50051:insecure:gzip": 1, other_key: 1}
        assert GrpcClientWrapper.channel_cache_key(_Cache.config(**other)) == other_key

    async def test_channel_options_alone_do_not_split_the_channel(self) -> None:
        """Options are not in the key: the first holder's channel serves a later config with other options."""
        first = _Cache.wrapper(_Cache.config(channel_options=[("grpc.keepalive_time_ms", 1000)]))
        second = _Cache.wrapper(_Cache.config(channel_options=[("grpc.keepalive_time_ms", 9000)]))

        assert first._channel is second._channel

    @pytest.mark.security
    @pytest.mark.parametrize(
        ("client_files", "mutual"),
        [((), False), (("cert",), False), (("key",), False), (("cert", "key"), True)],
        ids=["tls", "cert_without_key", "key_without_cert", "mtls"],
    )
    async def test_secure_config_dials_tls_and_presents_a_client_pair_only_when_complete(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, client_files: tuple[str, ...], mutual: bool
    ) -> None:
        paths = {name: tmp_path / f"{name}.pem" for name in ("root", "cert", "key")}
        for name, path in paths.items():
            path.write_bytes(f"-----{name}-----".encode())
        seen: dict[str, Any] = {}
        real_credentials = grpc.ssl_channel_credentials

        def _record(**kwargs: Any) -> grpc.ChannelCredentials:
            seen.update(kwargs)
            return real_credentials()

        monkeypatch.setattr(grpc, "ssl_channel_credentials", _record)
        config = _Cache.config(
            security=SecurityMode.SECURE,
            credentials=ClientCredentials(
                root_cert_path=paths["root"],
                client_cert_path=paths["cert"] if "cert" in client_files else None,
                client_key_path=paths["key"] if "key" in client_files else None,
            ),
        )

        _Cache.wrapper(config)

        assert seen == {
            "root_certificates": b"-----root-----",
            "certificate_chain": b"-----cert-----" if mutual else None,
            "private_key": b"-----key-----" if mutual else None,
        }
        assert _Cache.refs() == {"127.0.0.1:50051:secure:gzip": 1}


@pytest.mark.lifecycle
class TestRefCounting:
    """A shared channel closes with its last holder, and takes that holder's breaker and bulkhead with it."""

    async def test_channel_survives_until_the_last_holder_closes(self) -> None:
        holders = [_Cache.wrapper(_Cache.config()) for _ in range(3)]
        channel = holders[0]._channel

        await holders[1].close_channel()
        await holders[0].close_channel()

        assert not _Cache.closed(channel)
        assert _Cache.refs() == {"127.0.0.1:50051:insecure:gzip": 1}
        assert holders[0]._channel is None

        await holders[2].close()

        assert _Cache.closed(channel)
        assert _Cache.refs() == {}
        assert GrpcClientWrapper._channel_cache == {}

    async def test_closing_twice_releases_one_ref_only(self) -> None:
        """A double close on one holder must not steal the ref of another."""
        careless, other = _Cache.wrapper(_Cache.config()), _Cache.wrapper(_Cache.config())

        await careless.close_channel()
        await careless.close_channel()

        assert _Cache.refs() == {"127.0.0.1:50051:insecure:gzip": 1}
        assert not _Cache.closed(other._channel)

    async def test_closing_one_target_leaves_the_other_open(self) -> None:
        kept, dropped = _Cache.wrapper(_Cache.config(port=50051)), _Cache.wrapper(_Cache.config(port=50052))
        kept_channel, dropped_channel = kept._channel, dropped._channel

        await dropped.close_channel()

        assert (_Cache.closed(kept_channel), _Cache.closed(dropped_channel)) == (False, True)
        assert _Cache.refs() == {"127.0.0.1:50051:insecure:gzip": 1}

    async def test_a_reopened_target_gets_a_new_channel(self) -> None:
        first = _Cache.wrapper(_Cache.config())
        old = first._channel
        await first.close_channel()

        again = _Cache.wrapper(_Cache.config())

        assert again._channel is not old
        assert not _Cache.closed(again._channel)
        assert _Cache.refs() == {"127.0.0.1:50051:insecure:gzip": 1}

    async def test_breaker_and_bulkhead_go_with_the_last_holder_only(self) -> None:
        early, last = (_Cache.wrapper(_Cache.config(), "StorageService") for _ in range(2))
        breaker, bulkhead = CircuitBreaker.get_or_create("StorageService"), Bulkhead.for_service("StorageService")
        other_breaker = CircuitBreaker.get_or_create("SetupService")

        await early.close_channel()
        assert CircuitBreaker.get_or_create("StorageService") is breaker
        assert Bulkhead.for_service("StorageService") is bulkhead

        await last.close_channel()

        assert CircuitBreaker.get_or_create("StorageService") is not breaker
        assert Bulkhead.for_service("StorageService") is not bulkhead
        assert CircuitBreaker.get_or_create("SetupService") is other_breaker

    async def test_breaker_and_bulkhead_stay_while_another_target_still_serves_the_service(self) -> None:
        here = _Cache.wrapper(_Cache.config(port=50051), "StorageService")
        there = _Cache.wrapper(_Cache.config(port=50052), "StorageService")
        breaker, bulkhead = CircuitBreaker.get_or_create("StorageService"), Bulkhead.for_service("StorageService")

        await here.close_channel()

        assert not _Cache.closed(there._channel)
        assert CircuitBreaker.get_or_create("StorageService") is breaker
        assert Bulkhead.for_service("StorageService") is bulkhead

    async def test_a_channel_outside_the_cache_is_closed_directly(self) -> None:
        wrapper = GrpcClientWrapper()
        wrapper._channel = grpc.aio.insecure_channel("127.0.0.1:50059")
        channel = wrapper._channel
        cached = _Cache.wrapper(_Cache.config(port=50059))

        await wrapper.close_channel()

        assert _Cache.closed(channel)
        assert wrapper._channel is None
        assert not _Cache.closed(cached._channel)
        assert _Cache.refs() == {"127.0.0.1:50059:insecure:gzip": 1}

    async def test_close_all_closes_every_channel_and_drops_the_breakers(self) -> None:
        wrappers = [_Cache.wrapper(_Cache.config(port=port)) for port in (50051, 50051, 50052)]
        channels = {w._channel for w in wrappers}
        wrappers[0]._get_or_create_stub(_StubA)
        breaker = CircuitBreaker.get_or_create("StorageService")

        await GrpcClientWrapper.close_all_cached_channels()

        assert len(channels) == 2
        assert all(_Cache.closed(channel) for channel in channels)
        assert _Cache.refs() == {}
        assert GrpcClientWrapper._channel_cache == {}
        assert GrpcClientWrapper._stub_cache == {}
        assert CircuitBreaker.get_or_create("StorageService") is not breaker


@pytest.mark.unit
class TestStubCache:
    """One stub per (channel key, stub class); it lives as long as the cached channel."""

    async def test_stub_is_shared_per_class_and_bound_to_the_shared_channel(self) -> None:
        first, second = _Cache.wrapper(_Cache.config()), _Cache.wrapper(_Cache.config())

        stub_a = first._get_or_create_stub(_StubA)

        assert second._get_or_create_stub(_StubA) is stub_a
        assert stub_a.channel is first._channel
        stub_b = first._get_or_create_stub(_StubB)
        assert type(stub_b) is _StubB
        assert stub_b is not stub_a

    async def test_same_stub_class_on_another_target_is_another_stub(self) -> None:
        here, there = _Cache.wrapper(_Cache.config(port=50051)), _Cache.wrapper(_Cache.config(port=50052))

        stub_here, stub_there = here._get_or_create_stub(_StubA), there._get_or_create_stub(_StubA)

        assert stub_here is not stub_there
        assert (stub_here.channel, stub_there.channel) == (here._channel, there._channel)

    async def test_closing_a_target_drops_its_stubs_and_keeps_the_others(self) -> None:
        here, there = _Cache.wrapper(_Cache.config(port=50051)), _Cache.wrapper(_Cache.config(port=50052))
        here._get_or_create_stub(_StubA)
        stub_there = there._get_or_create_stub(_StubA)

        await here.close_channel()

        assert list(GrpcClientWrapper._stub_cache) == [("127.0.0.1:50052:insecure:gzip", _StubA)]
        assert there._get_or_create_stub(_StubA) is stub_there
        reopened = _Cache.wrapper(_Cache.config(port=50051))
        assert reopened._get_or_create_stub(_StubA).channel is reopened._channel

    async def test_a_stub_survives_while_another_holder_keeps_the_channel(self) -> None:
        first, second = _Cache.wrapper(_Cache.config()), _Cache.wrapper(_Cache.config())
        stub = first._get_or_create_stub(_StubA)

        await first.close_channel()

        assert second._get_or_create_stub(_StubA) is stub

    async def test_uncached_channel_gets_a_fresh_stub_each_time(self) -> None:
        wrapper = GrpcClientWrapper()
        wrapper._channel = grpc.aio.insecure_channel("127.0.0.1:50059")
        try:
            first, second = wrapper._get_or_create_stub(_StubA), wrapper._get_or_create_stub(_StubA)
        finally:
            await wrapper.close_channel()

        assert first is not second
        assert first.channel is second.channel
        assert GrpcClientWrapper._stub_cache == {}


@pytest.mark.regression
class TestEviction:
    """Evicting a key swaps the cache entry without closing a channel others still hold."""

    async def test_holders_keep_the_evicted_channel_until_their_last_release(self) -> None:
        config = _Cache.config()
        key = GrpcClientWrapper.channel_cache_key(config)
        holder_a, holder_b = _Cache.wrapper(config), _Cache.wrapper(config)
        old = holder_a._channel
        holder_a._get_or_create_stub(_StubA)

        await GrpcClientWrapper.evict_cached_channel(key)

        assert not _Cache.closed(old)
        assert GrpcClientWrapper._stub_cache == {}
        newcomer = _Cache.wrapper(config)
        new = newcomer._channel
        assert new is not old
        assert _Cache.refs() == {key: 1}

        await holder_a.close_channel()
        assert not _Cache.closed(old)
        assert _Cache.refs() == {key: 1}

        await holder_b.close_channel()
        assert _Cache.closed(old)
        assert not _Cache.closed(new)
        assert _Cache.refs() == {key: 1}
        assert GrpcClientWrapper._evicted_refs == {}

    async def test_release_reports_the_last_ref_per_channel_identity(self) -> None:
        config = _Cache.config()
        key = GrpcClientWrapper.channel_cache_key(config)
        old = _Cache.wrapper(config)._channel
        _Cache.wrapper(config)
        await GrpcClientWrapper.evict_cached_channel(key)
        new = _Cache.wrapper(config)._channel

        released = [
            await GrpcClientWrapper.release_cached_channel(key, old),
            await GrpcClientWrapper.release_cached_channel(key, old),
            await GrpcClientWrapper.release_cached_channel(key, new),
        ]

        assert released == [False, True, True]
        assert _Cache.closed(old)
        assert _Cache.closed(new)
        assert _Cache.refs() == {}

    async def test_evicting_a_key_nobody_holds_or_an_unknown_key(self) -> None:
        config = _Cache.config()
        key = GrpcClientWrapper.channel_cache_key(config)
        wrapper = _Cache.wrapper(config)
        channel = wrapper._channel
        other = _Cache.wrapper(_Cache.config(port=50052))

        await GrpcClientWrapper.evict_cached_channel("10.0.0.9:1:insecure:gzip")
        assert _Cache.refs() == {key: 1, "127.0.0.1:50052:insecure:gzip": 1}

        await GrpcClientWrapper.evict_cached_channel(key)
        await GrpcClientWrapper.evict_cached_channel(key)

        assert GrpcClientWrapper._evicted_refs == {channel: 1}
        assert not _Cache.closed(channel)
        assert not _Cache.closed(other._channel)
        await wrapper.close_channel()
        assert _Cache.closed(channel)

    async def test_close_all_also_closes_evicted_channels_still_held(self) -> None:
        config = _Cache.config()
        old = _Cache.wrapper(config)._channel
        await GrpcClientWrapper.evict_cached_channel(GrpcClientWrapper.channel_cache_key(config))
        new = _Cache.wrapper(config)._channel

        await GrpcClientWrapper.close_all_cached_channels()

        assert _Cache.closed(old)
        assert _Cache.closed(new)
        assert GrpcClientWrapper._evicted_refs == {}
