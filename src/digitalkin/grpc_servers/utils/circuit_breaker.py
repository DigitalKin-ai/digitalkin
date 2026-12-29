"""Per-service circuit breaker: CLOSED -> OPEN -> HALF_OPEN -> CLOSED.

Protects outbound gRPC calls from cascade failure. When a service fails
repeatedly, the circuit opens and all calls fail fast with ``CircuitOpenError``
instead of waiting for the full timeout.

Guards the ``GrpcClientWrapper`` query and stream calls and, per target, module-to-module calls.
"""

from __future__ import annotations

import time
from typing import ClassVar

from digitalkin.grpc_servers.exceptions import CircuitOpenError
from digitalkin.grpc_servers.interceptors.request_ids import RequestContext
from digitalkin.logger import logger
from digitalkin.models.grpc_servers.circuit_breaker import CBState
from digitalkin.models.settings.client.client import get_client_settings


class CircuitBreaker:
    """Per-service circuit breaker with local state.

    State machine:
    - CLOSED: all calls pass. Failure counter increments on error, resets on success.
    - OPEN (after fail_max consecutive failures): all calls fail with CircuitOpenError.
    - HALF_OPEN (after reset_timeout): one probe call allowed. Success -> CLOSED, failure -> OPEN.

    An outcome tagged with an older ``epoch`` is ignored: a reply landing after the circuit opened does
    not close it, only the half-open probe does. An untagged outcome always counts.

    Attributes:
        service_id: Identifier for the protected service.
    """

    _instances: ClassVar[dict[str, CircuitBreaker]] = {}

    service_id: str
    _state: CBState
    _failure_count: int
    _fail_max: int
    _reset_timeout: float
    _last_failure_time: float
    _half_open_lock: bool
    _epoch: int
    _refused: set[tuple[str, str]]

    @classmethod
    def get_or_create(cls, service_id: str) -> CircuitBreaker:
        """Get existing circuit breaker for a service or create one.

        Thresholds come from ``CircuitBreakerSettings`` (env
        ``CLIENT_CIRCUIT_BREAKER_FAIL_MAX``, defaults to 5; ``CLIENT_CIRCUIT_BREAKER_RESET_TIMEOUT``,
        defaults to 30 s).

        Args:
            service_id: Service identifier.

        Returns:
            Circuit breaker for this service.
        """
        if service_id not in cls._instances:
            settings = get_client_settings().circuit_breaker
            cls._instances[service_id] = cls(service_id, settings.fail_max, settings.reset_timeout)
        return cls._instances[service_id]

    def __init__(self, service_id: str, fail_max: int, reset_timeout: float) -> None:
        """Initialize circuit breaker internal state.

        Args:
            service_id: Identifier for the protected service.
            fail_max: Consecutive failures before opening.
            reset_timeout: Seconds before half-open probe.

        Raises:
            ValueError: If fail_max or reset_timeout are not positive.
        """
        if fail_max <= 0:
            msg = f"fail_max must be > 0, got {fail_max}"
            raise ValueError(msg)
        if reset_timeout <= 0:
            msg = f"reset_timeout must be > 0, got {reset_timeout}"
            raise ValueError(msg)
        self.service_id = service_id
        self._state = CBState.CLOSED
        self._failure_count = 0
        self._fail_max = fail_max
        self._reset_timeout = reset_timeout
        self._last_failure_time = 0.0
        self._half_open_lock = False
        self._epoch = 0
        self._refused = set()

    @property
    def epoch(self) -> int:
        """Counter bumped by every state transition; an outcome tagged with an older epoch is stale."""
        return self._epoch

    @property
    def state(self) -> CBState:
        """Current circuit state, auto-transitioning OPEN -> HALF_OPEN on timeout."""
        if self._state == CBState.OPEN and time.monotonic() - self._last_failure_time >= self._reset_timeout:
            self._state = CBState.HALF_OPEN
            self._half_open_lock = False
            self._epoch += 1
            logger.info("Circuit of %s half-open: the next call tests the service", self.service_id)
        return self._state

    def check(self) -> bool:
        """Check if a call is allowed. Must be called before each outbound call.

        Returns:
            True when this call took the half-open probe slot and must release it (``release_probe``)
            once it ends; read ``epoch`` right after to tag the outcome.

        Raises:
            CircuitOpenError: If the circuit is open and not yet eligible for probe.
        """
        current = self.state
        if current == CBState.OPEN:
            remaining = self._reset_timeout - (time.monotonic() - self._last_failure_time)
            msg = f"Circuit open for {self.service_id}, retry after {remaining:.1f}s"
            raise CircuitOpenError(msg)
        if current == CBState.HALF_OPEN and self._half_open_lock:
            msg = f"Circuit half-open for {self.service_id}, probe in progress"
            raise CircuitOpenError(msg)
        if current == CBState.HALF_OPEN:
            self._half_open_lock = True
            return True
        return False

    def first_refusal(self, method: str) -> bool:
        """Whether a call refused now is the first of its method, for its run, since the service last answered.

        Args:
            method: The rpc name.

        Returns:
            True once per method and run: the calls refused after it need no line of their own, but each run tells
            what it lost.
        """
        ids = RequestContext.current()
        # Out of a run (a setup being configured), the setup and the mission tell the callers apart.
        run = ids.get("task_id") or f"{ids.get('setup_id', '')} {ids.get('mission_id', '')}"
        refused = (method, run)
        if refused in self._refused:
            return False
        if len(self._refused) >= 10_000:  # ruff: ignore[magic-value-comparison]
            # A long outage under load: told again rather than kept without end.
            self._refused.clear()
        self._refused.add(refused)
        return True

    def record_success(self, epoch: int | None = None) -> None:
        """Record a successful call. Resets failure counter and closes circuit.

        Args:
            epoch: ``epoch`` read when the call was admitted; an outcome of an older epoch (the circuit
                changed state meanwhile) is ignored, so a stale success never closes the circuit.
        """
        if epoch is not None and epoch != self._epoch:
            logger.debug("Circuit of %s: late success ignored, the call predates its current state", self.service_id)
            return
        if self._state == CBState.HALF_OPEN:
            self._epoch += 1
            logger.info("Circuit of %s closed: the service answers again", self.service_id)
        self._refused.clear()
        self._state = CBState.CLOSED
        self._failure_count = 0
        self._half_open_lock = False

    def record_failure(self, epoch: int | None = None) -> None:
        """Record a failed call. Increments counter and may open circuit.

        Args:
            epoch: ``epoch`` read when the call was admitted; an outcome of an older epoch is ignored.
        """
        if epoch is not None and epoch != self._epoch:
            logger.debug("Circuit of %s: late failure ignored, the call predates its current state", self.service_id)
            return
        self._failure_count += 1
        self._last_failure_time = time.monotonic()

        if self._state == CBState.HALF_OPEN:
            self._state = CBState.OPEN
            self._half_open_lock = False
            self._epoch += 1
            logger.warning(
                "Circuit of %s open again, its test call failed: calls are refused for at least %g s",
                self.service_id,
                self._reset_timeout,
            )
        elif self._state == CBState.CLOSED and self._failure_count >= self._fail_max:
            self._state = CBState.OPEN
            self._epoch += 1
            logger.warning(
                "Circuit of %s opened after %d failures in a row: calls are refused for at least %g s",
                self.service_id,
                self._failure_count,
                self._reset_timeout,
            )

    def release_probe(self, epoch: int | None = None) -> bool:
        """Release a half-open probe slot without recording an outcome.

        Called when an in-flight probe is abandoned (e.g. the caller was
        cancelled) so the breaker cannot wedge with the lock held. A cancelled
        probe is neither success nor failure — the slot simply frees for the
        next caller. No-op unless a probe lock is currently held, and, when ``epoch`` is given,
        unless it is the epoch the probe was admitted in (a call that did not own the probe frees nothing).

        Args:
            epoch: ``epoch`` read when the probe was admitted.

        Returns:
            True if a held probe lock was released; False if none was held.
        """
        if epoch is not None and epoch != self._epoch:
            return False
        if self._state == CBState.HALF_OPEN and self._half_open_lock:
            self._half_open_lock = False
            return True
        return False

    def reset(self) -> None:
        """Force reset to CLOSED state."""
        self._epoch += 1
        self._refused.clear()
        self._state = CBState.CLOSED
        self._failure_count = 0
        self._half_open_lock = False

    @classmethod
    def remove(cls, service_id: str) -> None:
        """Remove a circuit breaker for a service. Prevents singleton leak.

        Called when the last channel for a service is closed.

        Args:
            service_id: Service identifier to remove.
        """
        cls._instances.pop(service_id, None)

    @classmethod
    def clear_all(cls) -> None:
        """Remove all circuit breaker instances. For shutdown and testing."""
        cls._instances.clear()
