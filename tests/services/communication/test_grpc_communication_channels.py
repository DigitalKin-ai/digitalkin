"""``GrpcCommunication`` channel refs: one per pooled target, one per dial, shared across clients.

Only ``grpc.aio.insecure_channel`` / ``secure_channel`` are replaced (the network boundary); the ref counting, the
cache and the eviction are the real ``GrpcClientWrapper`` ones.
"""

from collections.abc import Iterator
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import grpc
import pytest
from agentic_mesh_protocol.gateway.v1 import gateway_service_pb2_grpc

from digitalkin.grpc_servers.utils.grpc_client_wrapper import GrpcClientWrapper
from digitalkin.models.grpc_servers.models import ClientConfig, ClientCredentials
from digitalkin.models.settings.utils.channel import ControlFlow, GrpcCompression, SecurityMode
from digitalkin.services.communication.exceptions import InvalidConsumerAddressError
from digitalkin.services.communication.grpc_communication import GrpcCommunication

pytestmark = [pytest.mark.comp_gateway]


class Rig:
    @staticmethod
    def comm() -> GrpcCommunication:
        config = ClientConfig(host="localhost", port=1, mode=ControlFlow.ASYNC, security=SecurityMode.INSECURE)
        return GrpcCommunication("missions:m", "setups:s", "setup_versions:v", config)

    @staticmethod
    def key(comm: GrpcCommunication, host: str, port: int) -> str:
        return GrpcClientWrapper.channel_cache_key(comm._channel_config(host, port))


@pytest.fixture
def channels() -> Iterator[MagicMock]:
    with patch("digitalkin.grpc_servers.utils.grpc_client_wrapper.grpc.aio.insecure_channel") as factory:
        factory.side_effect = lambda *_a, **_k: MagicMock(close=AsyncMock())
        yield factory


@pytest.mark.lifecycle
class TestPooledTargets:
    async def test_a_target_is_acquired_once_however_often_it_is_used(self, channels: MagicMock) -> None:
        comm = Rig.comm()
        key = Rig.key(comm, "mod", 50051)
        for _ in range(3):
            comm._create_stub("mod", 50051)
        channel = GrpcClientWrapper._channel_cache[key]

        assert GrpcClientWrapper._ref_counts[key] == 1
        assert channels.call_count == 1
        await comm.close_all_channels()
        assert key not in GrpcClientWrapper._ref_counts
        channel.close.assert_awaited_once()

    async def test_targets_differing_only_by_port_hold_separate_channels(self, channels: MagicMock) -> None:
        comm = Rig.comm()
        comm._create_stub("mod", 50051)
        comm._create_stub("mod", 50052)
        comm._create_stub("mod", 50051)
        first = GrpcClientWrapper._channel_cache[Rig.key(comm, "mod", 50051)]
        second = GrpcClientWrapper._channel_cache[Rig.key(comm, "mod", 50052)]

        assert first is not second
        assert [GrpcClientWrapper._ref_counts[Rig.key(comm, "mod", port)] for port in (50051, 50052)] == [1, 1]
        await comm.close_all_channels()
        first.close.assert_awaited_once()
        second.close.assert_awaited_once()

    async def test_a_channel_shared_by_two_clients_closes_with_the_last_one(self, channels: MagicMock) -> None:
        first, second = Rig.comm(), Rig.comm()
        key = Rig.key(first, "mod", 50051)
        first._create_stub("mod", 50051)
        second._create_stub("mod", 50051)
        channel = GrpcClientWrapper._channel_cache[key]
        assert (channels.call_count, GrpcClientWrapper._ref_counts[key]) == (1, 2)

        await first.close_all_channels()
        await first.close_all_channels()  # a second close gives back nothing more

        channel.close.assert_not_awaited()
        assert GrpcClientWrapper._ref_counts[key] == 1
        await second.close_all_channels()
        channel.close.assert_awaited_once()
        assert key not in GrpcClientWrapper._channel_cache

    @pytest.mark.regression
    async def test_a_pooled_channel_evicted_under_the_client_is_reacquired_and_both_are_released(
        self, channels: MagicMock
    ) -> None:
        comm = Rig.comm()
        key = Rig.key(comm, "mod", 50051)
        comm._create_stub("mod", 50051)
        old_channel = GrpcClientWrapper._channel_cache[key]
        await GrpcClientWrapper.evict_cached_channel(key)

        comm._create_stub("mod", 50051)
        new_channel = GrpcClientWrapper._channel_cache[key]
        assert new_channel is not old_channel
        await comm.close_all_channels()

        old_channel.close.assert_awaited_once()
        new_channel.close.assert_awaited_once()
        assert not GrpcClientWrapper._evicted_refs
        assert key not in GrpcClientWrapper._ref_counts

    async def test_close_gives_back_the_backend_channel_and_every_pooled_target(self, channels: MagicMock) -> None:
        """Two clients share the backend channel: each ``close`` gives back one ref, the last one closes it."""
        backend = ClientConfig(
            host="backend", port=50050, security=SecurityMode.INSECURE, compression=GrpcCompression.NONE
        )
        config = ClientConfig(
            host="localhost", port=1, security=SecurityMode.INSECURE, compression=GrpcCompression.NONE
        )
        first = GrpcCommunication("missions:m", "setups:s", "setup_versions:v", config, gateway_backend_config=backend)
        second = GrpcCommunication("missions:m", "setups:s", "setup_versions:v", config, gateway_backend_config=backend)
        first._create_stub("mod", 50051)
        first._create_stub("mod", 50052)
        backend_channel = GrpcClientWrapper._channel_cache["backend:50050:insecure:none"]
        pooled = [GrpcClientWrapper._channel_cache[f"mod:{port}:insecure:none"] for port in (50051, 50052)]
        assert GrpcClientWrapper._ref_counts == {
            "backend:50050:insecure:none": 2,
            "mod:50051:insecure:none": 1,
            "mod:50052:insecure:none": 1,
        }

        await first.close()

        assert GrpcClientWrapper._ref_counts == {"backend:50050:insecure:none": 1}
        assert [channel.close.await_count for channel in pooled] == [1, 1]
        backend_channel.close.assert_not_awaited()
        await second.close()
        assert (GrpcClientWrapper._ref_counts, GrpcClientWrapper._channel_cache) == ({}, {})
        backend_channel.close.assert_awaited_once()


@pytest.mark.contract
class TestTargetTransport:
    """A target or a consumer is dialed with this client's own transport settings, not the process defaults."""

    async def test_compression_and_channel_options_are_those_of_the_client(self, channels: MagicMock) -> None:
        options = [("grpc.max_receive_message_length", 123_456), ("grpc.primary_user_agent", "probe/1")]
        comm = GrpcCommunication(
            "missions:m",
            "setups:s",
            "setup_versions:v",
            ClientConfig(
                host="localhost",
                port=1,
                security=SecurityMode.INSECURE,
                compression=GrpcCompression.GZIP,
                channel_options=options,
            ),
        )

        comm._create_stub("mod", 50051)
        _, release = comm.dial_consumer_stream("gw:50052")

        assert [call.args for call in channels.call_args_list] == [("mod:50051",), ("gw:50052",)]
        for call in channels.call_args_list:
            assert call.kwargs["options"][:2] == options
            assert call.kwargs["compression"] is grpc.Compression.Gzip
        assert GrpcClientWrapper._ref_counts == {"mod:50051:insecure:gzip": 1, "gw:50052:insecure:gzip": 1}
        await release()
        await comm.close_all_channels()

    @pytest.mark.security
    async def test_a_tls_client_never_dials_a_target_or_a_consumer_in_clear_text(
        self, channels: MagicMock, tmp_path: Path
    ) -> None:
        root = tmp_path / "root.pem"
        root.write_bytes(b"root-certificate-of-this-client")
        tls = object()
        with (
            patch("digitalkin.grpc_servers.utils.grpc_client_wrapper.grpc.aio.secure_channel") as secure,
            patch(
                "digitalkin.grpc_servers.utils.grpc_client_wrapper.grpc.ssl_channel_credentials", return_value=tls
            ) as credentials,
        ):
            secure.side_effect = lambda *_a, **_k: MagicMock(close=AsyncMock())
            comm = GrpcCommunication(
                "missions:m",
                "setups:s",
                "setup_versions:v",
                ClientConfig(
                    host="localhost",
                    port=1,
                    security=SecurityMode.SECURE,
                    credentials=ClientCredentials(root_cert_path=root),
                    compression=GrpcCompression.NONE,
                ),
            )
            comm._create_stub("mod", 50051)
            _, release = comm.dial_consumer_stream("gw:50052")

        assert channels.call_count == 0
        assert [call.args for call in secure.call_args_list] == [("mod:50051", tls), ("gw:50052", tls)]
        assert [call.kwargs for call in credentials.call_args_list] == [
            {"root_certificates": b"root-certificate-of-this-client", "certificate_chain": None, "private_key": None}
        ] * 2
        assert GrpcClientWrapper._ref_counts == {"mod:50051:secure:none": 1, "gw:50052:secure:none": 1}
        await release()
        await comm.close_all_channels()


@pytest.mark.lifecycle
class TestConsumerDials:
    async def test_each_dial_takes_and_gives_back_its_own_ref(self, channels: MagicMock) -> None:
        comm = Rig.comm()
        key = Rig.key(comm, "gw", 50052)
        comm._create_stub("gw", 50052)
        _, release_a = comm.dial_consumer_stream("gw:50052")
        _, release_b = comm.dial_consumer_stream("gw:50052")
        channel = GrpcClientWrapper._channel_cache[key]
        assert GrpcClientWrapper._ref_counts[key] == 3

        await release_a()
        await release_b()
        assert GrpcClientWrapper._ref_counts[key] == 1
        channel.close.assert_not_awaited()
        await comm.close_all_channels()
        assert key not in GrpcClientWrapper._ref_counts
        channel.close.assert_awaited_once()

    async def test_the_stub_of_a_dial_speaks_gateway_service_on_the_channel_of_that_dial(
        self, channels: MagicMock
    ) -> None:
        comm = Rig.comm()
        comm._create_stub("mod", 50051)  # the client's current channel is a module target, not a consumer
        module_channel = GrpcClientWrapper._channel_cache[Rig.key(comm, "mod", 50051)]
        first_stub, release_first = comm.dial_consumer_stream("gw:50052")
        second_stub, release_second = comm.dial_consumer_stream("other:50053")
        again_stub, release_again = comm.dial_consumer_stream("gw:50052")
        first = GrpcClientWrapper._channel_cache[Rig.key(comm, "gw", 50052)]
        second = GrpcClientWrapper._channel_cache[Rig.key(comm, "other", 50053)]

        assert all(
            isinstance(stub, gateway_service_pb2_grpc.GatewayServiceStub)
            for stub in (first_stub, second_stub, again_stub)
        )
        # A stub registers its streaming method on the channel it is built on.
        for channel in (first, second):
            assert [call.args[0] for call in channel.stream_stream.call_args_list] == [
                "/agentic_mesh_protocol.gateway.v1.GatewayService/Stream"
            ]
        assert module_channel.stream_stream.call_args_list == []
        assert first_stub is not second_stub
        assert again_stub is first_stub  # same consumer, same channel: the stub is reused
        for release in (release_first, release_second, release_again):
            await release()
        await comm.close_all_channels()

    async def test_a_release_gives_back_the_ref_of_its_own_dial_whatever_was_dialed_since(
        self, channels: MagicMock
    ) -> None:
        comm = Rig.comm()
        _, release_first = comm.dial_consumer_stream("gw:50052")
        first = GrpcClientWrapper._channel_cache[Rig.key(comm, "gw", 50052)]
        _, release_second = comm.dial_consumer_stream("other:50053")
        second = GrpcClientWrapper._channel_cache[Rig.key(comm, "other", 50053)]
        comm._create_stub("mod", 50051)  # the client's current channel is now a third one

        await release_first()

        assert GrpcClientWrapper._ref_counts == {Rig.key(comm, "other", 50053): 1, Rig.key(comm, "mod", 50051): 1}
        assert Rig.key(comm, "gw", 50052) not in GrpcClientWrapper._channel_cache
        first.close.assert_awaited_once()
        second.close.assert_not_awaited()
        await release_second()
        second.close.assert_awaited_once()
        assert GrpcClientWrapper._ref_counts == {Rig.key(comm, "mod", 50051): 1}
        await comm.close_all_channels()

    @pytest.mark.regression
    async def test_evicting_mid_dial_keeps_the_old_dial_open_and_gives_the_next_a_fresh_channel(
        self, channels: MagicMock
    ) -> None:
        comm = Rig.comm()
        key = Rig.key(comm, "gw", 50052)
        _, release_bystander = comm.dial_consumer_stream("gw:50053")
        bystander = GrpcClientWrapper._channel_cache[Rig.key(comm, "gw", 50053)]
        _, release_old = comm.dial_consumer_stream("gw:50052")
        old_channel = GrpcClientWrapper._channel_cache[key]

        await comm.evict_consumer_channel("gw:50052")
        _, release_new = comm.dial_consumer_stream("gw:50052")
        new_channel = GrpcClientWrapper._channel_cache[key]
        assert new_channel is not old_channel
        old_channel.close.assert_not_awaited()
        assert GrpcClientWrapper._channel_cache[Rig.key(comm, "gw", 50053)] is bystander  # port-only neighbour kept

        await release_old()
        old_channel.close.assert_awaited_once()
        assert GrpcClientWrapper._ref_counts[key] == 1
        await release_new()
        new_channel.close.assert_awaited_once()
        bystander.close.assert_not_awaited()
        await release_bystander()


@pytest.mark.validation
class TestConsumerAddress:
    @pytest.mark.parametrize(
        "address",
        ["", "gw", "gw:", ":50052", "gw:0", "gw:65536", "gw:port", "0.0.0.0:50052", "[::]:50052", "http://gw:50052"],
    )
    async def test_an_undialable_address_is_refused_before_any_channel_is_opened(
        self, channels: MagicMock, address: str
    ) -> None:
        comm = Rig.comm()
        _, release = comm.dial_consumer_stream("gw:50052")

        with pytest.raises(InvalidConsumerAddressError, match=r"^address "):
            comm.dial_consumer_stream(address)

        assert channels.call_count == 1
        assert GrpcClientWrapper._ref_counts == {Rig.key(comm, "gw", 50052): 1}
        await release()

    @pytest.mark.parametrize("address", ["", "gw", "gw:", "gw:port", "other:50052", "gw:50053"])
    async def test_evicting_an_address_that_is_malformed_or_not_cached_leaves_the_cache_alone(
        self, channels: MagicMock, address: str
    ) -> None:
        comm = Rig.comm()
        key = Rig.key(comm, "gw", 50052)
        _, release = comm.dial_consumer_stream("gw:50052")
        channel = GrpcClientWrapper._channel_cache[key]

        await comm.evict_consumer_channel(address)

        assert GrpcClientWrapper._channel_cache == {key: channel}
        assert GrpcClientWrapper._ref_counts == {key: 1}
        await release()
        channel.close.assert_awaited_once()
