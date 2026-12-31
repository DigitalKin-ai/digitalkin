"""What an operator reads in the log while a backend flaps: breaker transitions and failed calls.

Contract: ``CircuitBreaker`` announces each transition of its documented machine (CLOSED → OPEN → HALF_OPEN →
CLOSED) with the service it protects; ``exec_grpc_query`` warns on every retry, logs the final failure once — ERROR
when the service failed, WARNING when it refused the request, DEBUG for ``NOT_FOUND``, which callers use as a
lookup miss — and never writes a request payload or
its metadata to the log.

The records are those of real calls: a ``GrpcClientWrapper`` on a real channel to a ``grpc.aio`` peer that
answers the injected statuses. Only the breaker clock is moved by hand.
"""

from __future__ import annotations

import asyncio
import logging
from typing import TYPE_CHECKING

import grpc
import pytest

from digitalkin.grpc_servers.exceptions import ServerError
from tests.advanced.cross_cutting_support import FaultServer, ManualClock, Waiter

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Iterator

pytestmark = [pytest.mark.comp_grpc_server, pytest.mark.timeout(30)]


@pytest.fixture(autouse=True)
def _propagate_dk_logger() -> Iterator[None]:
    """The SDK logger does not propagate: open it so ``caplog`` sees its records."""
    dk_logger = logging.getLogger("digitalkin")
    old_propagate, old_level = dk_logger.propagate, dk_logger.level
    dk_logger.propagate = True
    dk_logger.setLevel(logging.DEBUG)
    yield
    dk_logger.propagate = old_propagate
    dk_logger.setLevel(old_level)


@pytest.fixture
def clock(monkeypatch: pytest.MonkeyPatch) -> ManualClock:
    return ManualClock(monkeypatch)


@pytest.fixture
async def fault(monkeypatch: pytest.MonkeyPatch, clock: ManualClock) -> AsyncIterator[FaultServer]:
    env = {
        "CLIENT_MAX_RETRIES": "2",
        "CLIENT_BACKOFF_BASE_MS": "1",
        "CLIENT_TIMEOUT": "5",
        "CLIENT_CIRCUIT_BREAKER_FAIL_MAX": "3",
        "CLIENT_CIRCUIT_BREAKER_RESET_TIMEOUT": "30",
    }
    async with FaultServer.open(monkeypatch, env) as opened:
        yield opened


class Journal:
    """The captured records an operator would grep, as ``(level, message)``."""

    @staticmethod
    def lines(caplog: pytest.LogCaptureFixture, *needles: str) -> list[tuple[str, str]]:
        return [
            (record.levelname, record.getMessage())
            for record in caplog.records
            if any(needle in record.getMessage() for needle in needles)
        ]

    @staticmethod
    async def failed(fault: FaultServer, request: bytes, *statuses: grpc.StatusCode) -> ServerError:
        """One call the peer answers with ``statuses``, one per attempt.

        Returns:
            The error the caller received.
        """
        fault.outcomes[request] = list(statuses)
        with pytest.raises(ServerError) as raised:
            await fault.call(request)
        return raised.value


@pytest.mark.lifecycle
class TestBreakerTransitionLog:
    """An outage and its recovery leave one line per transition, in order, naming the service."""

    async def test_outage_failed_probe_and_recovery_are_each_announced_once(
        self, fault: FaultServer, clock: ManualClock, caplog: pytest.LogCaptureFixture
    ) -> None:
        with caplog.at_level(logging.INFO, logger="digitalkin"):
            for index in range(3):
                await Journal.failed(fault, b"down-%d" % index, grpc.StatusCode.UNKNOWN)
            for index in range(4):
                with pytest.raises(ServerError, match="Circuit open"):
                    await fault.call(b"fail-fast-%d" % index)
            clock.advance(31)
            await Journal.failed(fault, b"probe-1", grpc.StatusCode.UNKNOWN)
            with pytest.raises(ServerError, match="Circuit open"):
                await fault.call(b"fail-fast-again")
            clock.advance(31)
            assert await fault.call(b"probe-2") == b"reply:probe-2"
            assert await fault.call(b"after") == b"reply:after"

        circuit = "Circuit of FaultInjectedService"
        refused = "calls are refused for at least 30 s"
        assert Journal.lines(caplog, "Circuit of") == [
            ("WARNING", f"{circuit} opened after 3 failures in a row: {refused}"),
            ("INFO", f"{circuit} half-open: the next call tests the service"),
            ("WARNING", f"{circuit} open again, its test call failed: {refused}"),
            ("INFO", f"{circuit} half-open: the next call tests the service"),
            ("INFO", f"{circuit} closed: the service answers again"),
        ]
        not_sent = Journal.lines(caplog, "not sent")
        # A call kept back is a failure for the run that made it: visible at the default level, once per method and run
        # until the service answers. The capture holds info and above.
        assert [level for level, _ in not_sent] == ["WARNING"]
        assert all(line.startswith("gRPC call FaultInjectedService.Call not sent: ") for _, line in not_sent)

    async def test_failures_interrupted_by_an_answer_announce_nothing(
        self, fault: FaultServer, caplog: pytest.LogCaptureFixture
    ) -> None:
        with caplog.at_level(logging.DEBUG, logger="digitalkin"):
            for index in range(4):
                await Journal.failed(fault, b"down-a-%d" % index, grpc.StatusCode.UNKNOWN)
                await Journal.failed(fault, b"down-b-%d" % index, grpc.StatusCode.UNKNOWN)
                await Journal.failed(fault, b"miss-%d" % index, grpc.StatusCode.NOT_FOUND)

        assert Journal.lines(caplog, "Circuit of") == []

    async def test_calls_in_flight_when_the_circuit_opens_do_not_announce_a_second_opening(
        self, fault: FaultServer, caplog: pytest.LogCaptureFixture
    ) -> None:
        names = [b"in-flight-%d" % index for index in range(5)]
        for name in names:
            fault.gates[name] = asyncio.Event()
            fault.outcomes[name] = [grpc.StatusCode.UNKNOWN]

        with caplog.at_level(logging.DEBUG, logger="digitalkin"):
            calls = [asyncio.create_task(fault.call(name)) for name in names]
            await Waiter.until(lambda: fault.in_flight == 5, what="five calls to be in flight at the peer")
            for name in names:
                fault.gates[name].set()
            outcomes = await asyncio.gather(*calls, return_exceptions=True)

        assert [type(outcome) for outcome in outcomes] == [ServerError] * 5
        # The two calls admitted before the opening fail in the old epoch: each is logged as ignored, none reopens.
        circuit = "Circuit of FaultInjectedService"
        assert Journal.lines(caplog, "Circuit of") == [
            ("WARNING", f"{circuit} opened after 3 failures in a row: calls are refused for at least 30 s"),
            ("DEBUG", f"{circuit}: late failure ignored, the call predates its current state"),
            ("DEBUG", f"{circuit}: late failure ignored, the call predates its current state"),
        ]


@pytest.mark.contract
class TestCallFailureLog:
    """One failed call: a warning per retry, then a single line with the final status."""

    async def test_retried_call_warns_per_attempt_then_logs_the_final_status_once(
        self, fault: FaultServer, caplog: pytest.LogCaptureFixture
    ) -> None:
        with caplog.at_level(logging.INFO, logger="digitalkin"):
            await Journal.failed(
                fault,
                b"flap",
                grpc.StatusCode.UNAVAILABLE,
                grpc.StatusCode.DEADLINE_EXCEEDED,
                grpc.StatusCode.INTERNAL,
            )

        target = "FaultInjectedService.Call"
        assert Journal.lines(caplog, "gRPC") == [
            ("WARNING", f"gRPC call {target} failed: [UNAVAILABLE], attempt 1 of 3, retrying in 1 ms"),
            ("WARNING", f"gRPC call {target} failed: [DEADLINE_EXCEEDED], attempt 2 of 3, retrying in 2 ms"),
            ("ERROR", f"gRPC call {target} failed: [INTERNAL] injected INTERNAL"),
        ]

    async def test_call_that_recovers_on_retry_logs_no_error(
        self, fault: FaultServer, caplog: pytest.LogCaptureFixture
    ) -> None:
        fault.outcomes[b"flap"] = [grpc.StatusCode.UNAVAILABLE, b"recovered"]

        with caplog.at_level(logging.INFO, logger="digitalkin"):
            assert await fault.call(b"flap") == b"recovered"

        assert Journal.lines(caplog, "gRPC") == [
            (
                "WARNING",
                "gRPC call FaultInjectedService.Call failed: [UNAVAILABLE], attempt 1 of 3, retrying in 1 ms",
            ),
        ]

    async def test_lookup_miss_stays_out_of_the_warning_and_error_log(
        self, fault: FaultServer, caplog: pytest.LogCaptureFixture
    ) -> None:
        with caplog.at_level(logging.DEBUG, logger="digitalkin"):
            error = await Journal.failed(fault, b"missing", grpc.StatusCode.NOT_FOUND)

        assert str(error) == "[gRPC-client:FaultInjectedService.Call] [NOT_FOUND] injected NOT_FOUND"
        assert Journal.lines(caplog, "gRPC call FaultInjectedService.Call failed") == [
            ("DEBUG", "gRPC call FaultInjectedService.Call failed: [NOT_FOUND] injected NOT_FOUND"),
        ]
        assert [record.getMessage() for record in caplog.records if record.levelno >= logging.WARNING] == []

    @pytest.mark.parametrize(
        "code",
        [grpc.StatusCode.INVALID_ARGUMENT, grpc.StatusCode.ALREADY_EXISTS, grpc.StatusCode.FAILED_PRECONDITION],
    )
    async def test_application_refusal_is_one_warning_line(
        self, fault: FaultServer, caplog: pytest.LogCaptureFixture, code: grpc.StatusCode
    ) -> None:
        with caplog.at_level(logging.INFO, logger="digitalkin"):
            await Journal.failed(fault, b"refused", code)

        assert Journal.lines(caplog, "gRPC") == [
            ("WARNING", f"gRPC call FaultInjectedService.Call failed: [{code.name}] injected {code.name}"),
        ]


@pytest.mark.security
class TestLogConfidentiality:
    """Whatever a call does, its payload and metadata stay out of the log."""

    async def test_no_outcome_of_a_call_writes_the_request_or_its_metadata(
        self, fault: FaultServer, clock: ManualClock, caplog: pytest.LogCaptureFixture
    ) -> None:
        secret = b"payload-4f9a-card-4111111111111111"
        metadata = (("x-api-key", "key-7c2e-do-not-log"),)
        # Six calls: a miss, a refusal, a denial, one retried three times, then two more failures open the circuit.
        fault.outcomes[secret] = [
            grpc.StatusCode.NOT_FOUND,
            grpc.StatusCode.INVALID_ARGUMENT,
            grpc.StatusCode.PERMISSION_DENIED,
            grpc.StatusCode.UNAVAILABLE,
            grpc.StatusCode.UNAVAILABLE,
            grpc.StatusCode.UNAVAILABLE,
            grpc.StatusCode.UNKNOWN,
            grpc.StatusCode.UNKNOWN,
        ]

        with caplog.at_level(logging.DEBUG):
            for _ in range(6):
                with pytest.raises(ServerError):
                    await fault.call(secret, metadata=metadata)
            with pytest.raises(ServerError, match="Circuit open"):
                await fault.call(secret, metadata=metadata)
            clock.advance(31)
            assert await fault.call(secret, metadata=metadata) == b"reply:" + secret

        assert fault.hits_for(secret) == 9
        assert {meta.get("x-api-key") for _, meta, _ in fault.hits} == {"key-7c2e-do-not-log"}
        logged = "\n".join(record.getMessage() for record in caplog.records)
        assert "FaultInjectedService" in logged
        assert "4111111111111111" not in logged
        assert "payload-4f9a" not in logged
        assert "key-7c2e-do-not-log" not in logged
