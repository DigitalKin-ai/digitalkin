"""``GatewayValidator`` (IDs, dial-back address, Redis URL masking) and ``dial_consumer_stream``'s own check.

The StartStream side of the address check (refusal before any Redis write) is in
``test_gateway_servicer.py::TestStartStreamAdmission``.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import pytest
from agentic_mesh_protocol.gateway.v1 import gateway_messages_pb2

from digitalkin.grpc_servers.utils.validators import GatewayValidator
from digitalkin.models.grpc_servers.models import ClientConfig
from digitalkin.services.communication.exceptions import InvalidConsumerAddressError
from digitalkin.services.communication.grpc_communication import GrpcCommunication
from tests.gateway.gateway_stream_support import FakeServicerContext, Harness, RequestStream

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    from digitalkin.core.task_manager.redis.redis_client import RedisClient

pytestmark = [pytest.mark.comp_gateway, pytest.mark.timeout(15)]


@pytest.fixture
async def redis() -> AsyncIterator[RedisClient]:
    client = Harness.redis()
    yield client
    await client.close()


@pytest.mark.validation
class TestValidateAddress:
    @pytest.mark.parametrize(
        "address",
        [
            "127.0.0.1:50057",
            "localhost:50057",
            "host.docker.internal:8001",
            "ada-server_2:50051",
            "10.0.0.1:1",
            "example.com:65535",
            "h:00080",
            "0.0.0.1:50057",
            "a" * 253 + ":1",
        ],
    )
    def test_routable_host_and_port_in_range_are_accepted(self, address: str) -> None:
        assert GatewayValidator.validate_address(address, "x-client-address") is None

    @pytest.mark.parametrize(
        ("address", "error"),
        [
            ("", "x-client-address is required"),
            (None, "x-client-address is required"),
            (50057, "x-client-address is required"),
            (b"localhost:50057", "x-client-address is required"),
            ("localhost", "x-client-address must be host:port"),
            ("localhost:", "x-client-address must be host:port"),
            (":50057", "x-client-address must be host:port"),
            ("localhost:abc", "x-client-address must be host:port"),
            ("localhost:-1", "x-client-address must be host:port"),
            ("localhost:80.0", "x-client-address must be host:port"),
            ("localhost:123456", "x-client-address must be host:port"),
            ("localhost:80:81", "x-client-address must be host:port"),
            ("local host:80", "x-client-address must be host:port"),
            (" localhost:80", "x-client-address must be host:port"),
            ("localhost: 80", "x-client-address must be host:port"),
            ("http://localhost:80", "x-client-address must be host:port"),
            ("user@localhost:80", "x-client-address must be host:port"),
            ("localhost:80/path", "x-client-address must be host:port"),
            ("höst:80", "x-client-address must be host:port"),
            ("a" * 254 + ":1", "x-client-address must be host:port"),
            ("[::]:50057", "x-client-address must be host:port"),
            (":::50057", "x-client-address must be host:port"),
            ("localhost:0", "x-client-address port out of range"),
            ("localhost:65536", "x-client-address port out of range"),
            ("localhost:99999", "x-client-address port out of range"),
            ("0.0.0.0:50057", "x-client-address cannot be a wildcard bind address"),
        ],
    )
    def test_anything_else_is_refused_with_its_reason(self, address: Any, error: str) -> None:
        assert GatewayValidator.validate_address(address, "x-client-address") == error

    def test_the_reason_names_the_field_it_was_asked_about(self) -> None:
        assert GatewayValidator.validate_address("0.0.0.0:1", "address") == "address cannot be a wildcard bind address"
        assert GatewayValidator.validate_address("nope", "peer") == "peer must be host:port"


@pytest.mark.validation
class TestValidateId:
    @pytest.mark.parametrize(
        "value",
        ["a", "setups:my_setup", "modules:01kjcsma75vee1m0rdny90tvqg", "Run-2026.12_07:x", "t" * 256, "...", "-", "0"],
    )
    def test_ids_of_the_documented_alphabet_up_to_256_chars_are_accepted(self, value: str) -> None:
        assert GatewayValidator.validate_id(value, "task_id") is None

    @pytest.mark.parametrize(
        ("value", "error"),
        [
            ("", "task_id is required"),
            (None, "task_id is required"),
            (42, "task_id is required"),
            ("t" * 257, "task_id contains invalid characters"),
            ("task 1", "task_id contains invalid characters"),
            ("task/1", "task_id contains invalid characters"),
            ("task\t1", "task_id contains invalid characters"),
            ("\ntask-1", "task_id contains invalid characters"),
            ("task\n1", "task_id contains invalid characters"),
            ("täsk", "task_id contains invalid characters"),
            ("task*", "task_id contains invalid characters"),
            ("task{1}", "task_id contains invalid characters"),
            ("task\x001", "task_id contains invalid characters"),
            ("task|missions:other", "task_id contains invalid characters"),
        ],
    )
    def test_anything_else_is_refused_with_its_reason(self, value: Any, error: str) -> None:
        assert GatewayValidator.validate_id(value, "task_id") == error


@pytest.mark.security
class TestTrailingNewline:
    """A value ending in a line feed is not of the documented alphabet: it reaches Redis key names and logs."""

    @pytest.mark.parametrize(
        ("validate", "value"),
        [
            pytest.param(GatewayValidator.validate_id, "task-1\n", id="id"),
            pytest.param(GatewayValidator.validate_id, "t" * 256 + "\n", id="id-256-chars-plus-newline"),
            pytest.param(GatewayValidator.validate_address, "localhost:50057\n", id="address"),
        ],
    )
    def test_validator_refuses_a_trailing_newline(self, validate: Any, value: str) -> None:
        assert validate(value, "field") is not None

    async def test_stream_refuses_a_task_id_ending_in_a_newline(self, redis: RedisClient) -> None:
        await Harness.write_output(redis, "task-1\n", 1, {"root": {"protocol": "text_chunk", "text": "x"}})
        await Harness.write_eos(redis, "task-1\n")
        servicer, _dial = Harness.gateway(redis)
        first = gateway_messages_pb2.StreamRequest(task_id="task-1\n")

        responses = [r async for r in servicer.Stream(RequestStream([first]), FakeServicerContext())]

        assert Harness.sentinels(responses) == [
            (0, {"protocol": "stream.error", "code": "INVALID_ARGUMENT", "message": "invalid task_id", "fatal": True}),
            (0, {"protocol": "stream.end"}),
        ]


@pytest.mark.security
class TestMaskRedisUrl:
    @pytest.mark.parametrize(
        ("url", "masked"),
        [
            ("redis://svc:s3cr3t@cache.internal:6379/0", "redis://svc:****@cache.internal:6379/0"),
            ("redis://:s3cr3t@cache.internal:6379", "redis://:****@cache.internal:6379"),
            ("rediss://svc:pa:ss/w?rd%40@cache.internal:6380/2", "rediss://svc:****@cache.internal:6380/2"),
            ("redis://cache.internal:6379/0", "redis://cache.internal:6379/0"),
            ("redis://svc@cache.internal:6379/0", "redis://svc@cache.internal:6379/0"),
            ("unix://:s3cr3t@/var/run/redis.sock", "unix://:****@/var/run/redis.sock"),
        ],
        ids=["user-and-password", "password-only", "password-with-url-chars", "no-credentials", "user-only", "unix"],
    )
    def test_only_the_password_is_replaced(self, url: str, masked: str) -> None:
        assert GatewayValidator.mask_redis_url(url) == masked

    def test_a_password_containing_an_at_sign_is_masked_whole(self) -> None:
        """redis-py splits the userinfo at the last ``@``, so this URL connects with password ``p@ss:w0rd``."""
        masked = GatewayValidator.mask_redis_url("redis://svc:p@ss:w0rd@cache.internal:6379/0")

        assert masked == "redis://svc:****@cache.internal:6379/0"

    def test_a_username_containing_an_at_sign_does_not_leave_the_password_in_clear(self) -> None:
        """Redis ACL users may be named like an email: redis-py reads user ``ops@example.com``, password ``hunter2pw``."""
        masked = GatewayValidator.mask_redis_url("redis://ops@example.com:hunter2pw@cache.internal:6379/0")

        assert "hunter2pw" not in masked
        assert masked == "redis://ops@example.com:****@cache.internal:6379/0"


@pytest.mark.regression
class TestDialConsumerStreamValidation:
    """Defence in depth: ``dial_consumer_stream`` re-validates the address StartStream already checked."""

    @staticmethod
    def _communication() -> GrpcCommunication:
        return GrpcCommunication(
            mission_id="missions:m1",
            setup_id="setups:s1",
            setup_version_id="setups:s1",
            client_config=ClientConfig(host="backend.internal", port=1),
        )

    @pytest.mark.parametrize(
        ("address", "error"),
        [
            ("", "address is required"),
            ("localhost", "address must be host:port"),
            ("localhost:", "address must be host:port"),
            (":50057", "address must be host:port"),
            ("localhost:abc", "address must be host:port"),
            ("[::]:50057", "address must be host:port"),
            ("localhost:0", "address port out of range"),
            ("localhost:65536", "address port out of range"),
            ("0.0.0.0:50057", "address cannot be a wildcard bind address"),
        ],
    )
    def test_an_invalid_address_raises_with_the_reason_and_opens_no_channel(self, address: str, error: str) -> None:
        communication = self._communication()

        with pytest.raises(InvalidConsumerAddressError) as exc_info:
            communication.dial_consumer_stream(address)

        assert str(exc_info.value) == error
        assert communication._channel is None

    async def test_a_valid_address_yields_a_gateway_stub_on_a_channel_to_that_consumer(self) -> None:
        communication = self._communication()

        stub, release = communication.dial_consumer_stream("consumer-7.internal:50080")
        try:
            assert communication._channel_cache_key is not None
            assert "consumer-7.internal" in communication._channel_cache_key
            assert "50080" in communication._channel_cache_key
            assert "backend.internal" not in communication._channel_cache_key
            assert callable(stub.Stream)
        finally:
            await release()
