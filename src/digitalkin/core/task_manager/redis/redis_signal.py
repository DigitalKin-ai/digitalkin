"""Redis signal transport: SharedRedisListener (pub/sub receive and dispatch)."""

from __future__ import annotations

import asyncio
import contextlib
import json
import time
import uuid
from typing import TYPE_CHECKING, Any, ClassVar

from digitalkin.core.resilience.task_supervisor import log_unhandled
from digitalkin.core.task_manager.redis.redis_client import RedisClient  # ruff: ignore[typing-only-first-party-import]
from digitalkin.logger import logger
from digitalkin.models.settings.redis import get_redis_settings

if TYPE_CHECKING:
    from collections.abc import Callable, Coroutine

    from digitalkin.core.task_manager.task_session import TaskSession

    CacheInvalidator = Callable[[str, str], Coroutine[Any, Any, None]]


class SharedRedisListener:
    """One PubSub connection per Redis URL; direct-dispatches signals to tasks."""

    PROCESS_ID: ClassVar[str] = uuid.uuid4().hex
    """Per-process UUID generated at class definition; identifies this listener on
    ``signal_ch:_global_`` broadcasts. ``os.getpid()`` collides in Docker (always 1)."""

    _instances: ClassVar[dict[str, SharedRedisListener]] = {}

    @classmethod
    def get_or_create(cls, key: str, redis_client: RedisClient) -> SharedRedisListener:
        """Reuse the listener for this Redis URL or create one; bumps refcount.

        Returns:
            The listener for ``key``.
        """
        if key not in cls._instances:
            cls._instances[key] = cls(redis_client)
        inst = cls._instances[key]
        inst._refcount += 1  # ruff: ignore[private-member-access]
        return inst

    @classmethod
    async def release(cls, key: str) -> None:
        """Drop one refcount; close + drop the instance at zero."""
        inst = cls._instances.get(key)
        if inst is None:
            return
        inst._refcount -= 1  # ruff: ignore[private-member-access]
        if inst._refcount <= 0:  # ruff: ignore[private-member-access]
            cls._instances.pop(key, None)
            await inst.close()

    @classmethod
    def singleton_or_none(cls) -> SharedRedisListener | None:
        """Return the single active listener; ``None`` if absent.

        Returns:
            The lone instance, or ``None`` when ``_instances`` is empty.

        Raises:
            RuntimeError: If more than one instance exists.
        """
        if not cls._instances:
            return None
        if len(cls._instances) > 1:
            msg = f"Multiple SharedRedisListener instances ({len(cls._instances)}) — singleton invariant violated"
            raise RuntimeError(msg)
        return next(iter(cls._instances.values()))

    def __init__(self, redis_client: RedisClient) -> None:
        """Init with a shared Redis client."""
        self._redis_client = redis_client
        self._refcount: int = 0
        self._task_refs: dict[str, asyncio.Task[None]] = {}
        self._task_sessions: dict[str, TaskSession] = {}
        self._last_seen: dict[str, str] = {}
        self._pubsub: Any = None
        self._listen_task: asyncio.Task[None] | None = None
        self._stop_event = asyncio.Event()
        self._start_lock = asyncio.Lock()
        self._counters: dict[str, int] = {
            "received": 0,
            "deduped": 0,
            "restarts": 0,
            "subscribed": 0,
            "invalidated": 0,
        }
        self._last_counters_log = time.monotonic()
        self._cache_invalidator: CacheInvalidator | None = None

    def set_cache_invalidator(self, handler: CacheInvalidator) -> None:
        """Register the ``(scope_name, setup_id)`` handler invoked for ``invalidate_<scope>`` signals."""
        self._cache_invalidator = handler

    async def start(self) -> None:
        """Open PubSub, PSUBSCRIBE ``signal_ch:*``, and start the listen loop. Idempotent under concurrent callers."""
        async with self._start_lock:
            if self._pubsub is not None and self._listen_task is not None and not self._listen_task.done():
                return
            psub_t0 = time.perf_counter_ns()
            self._pubsub = self._redis_client.pubsub()
            await self._pubsub.psubscribe("signal_ch:*")
            psub_ms = (time.perf_counter_ns() - psub_t0) / 1e6
            logger.debug(
                "[perf] signal_psubscribe: psubscribe_ms=%.2f pattern=signal_ch:* phase=boot origin=%s",
                psub_ms,
                SharedRedisListener.PROCESS_ID,
            )
            self._stop_event = asyncio.Event()
            self._listen_task = asyncio.create_task(self._listen_loop(), name="shared_redis_listener")
            self._listen_task.add_done_callback(log_unhandled)

    def register(
        self,
        task_id: str,
        session: TaskSession,
        task: asyncio.Task[None],
    ) -> None:
        """Store session + task refs; sub-millisecond, never awaits.

        Raises:
            RuntimeError: When ``DIGITALKIN_SIGNAL_MAX_TASKS`` tasks (defaults to 10000) are registered, or the
                listener is not running (``start()`` never called, or its loop ended).
        """
        if self._listen_task is None or self._listen_task.done():
            msg = "SharedRedisListener.register called before start()"
            raise RuntimeError(msg)
        sig = get_redis_settings().signal
        if len(self._task_refs) >= sig.max_tasks:
            msg = f"SharedRedisListener: max tasks ({sig.max_tasks}) exceeded"
            raise RuntimeError(msg)

        reg_t0 = time.perf_counter_ns()
        self._task_sessions[task_id] = session
        self._task_refs[task_id] = task
        # Dedup memory belongs to the registration it replaces: a predecessor's cancel must not mute this run's.
        self._last_seen.pop(task_id, None)
        task.add_done_callback(lambda done: self.unregister(task_id, done))

        self._counters["subscribed"] += 1
        logger.debug(
            "[perf] signal_subscribe: register_ms=%.2f active_subs=%d task_id=%s origin=%s",
            (time.perf_counter_ns() - reg_t0) / 1e6,
            len(self._task_refs),
            task_id,
            SharedRedisListener.PROCESS_ID,
        )

    def unregister(self, task_id: str, task: asyncio.Task[None] | None = None) -> None:
        """Drop the task_id. Loop lifetime is process-wide; ``close()`` is the only stop site.

        Args:
            task_id: The id to drop.
            task: When given, drop only while ``task`` is the one registered under ``task_id``.
        """
        if task is not None and self._task_refs.get(task_id, task) is not task:
            # TODO(validate): SIGNAL-SUCCESSOR-STAYS-REGISTERED a run that ends after a newer run of the same id
            # registered leaves it registered; a cancel for the id reaches the newer run
            logger.info(
                "[VALIDATE SIGNAL-SUCCESSOR-STAYS-REGISTERED] finished run leaves its successor registered: task_id=%s",
                task_id,
                extra={"task_id": task_id},
            )
            return
        self._task_refs.pop(task_id, None)
        self._task_sessions.pop(task_id, None)
        self._last_seen.pop(task_id, None)

    def dispatch_signal(self, task_id: str, data: dict[str, Any], raw_json: str) -> bool:  # ruff: ignore[too-many-return-statements]
        """Route a signal: ``cancel``/``stop`` → side channel + ``task.cancel()``; other actions → audit-only.

        Returns:
            ``True`` if dispatched, ``False`` on dedup or already-done task.
        """
        dispatch_t0 = time.perf_counter_ns()
        if raw_json == self._last_seen.get(task_id):
            self._counters["deduped"] += 1
            return False
        if task_id == "_global_" or task_id in self._task_refs:
            self._last_seen[task_id] = raw_json

        action = data.get("action", "")
        pub_ns = data.get("published_at_ns") or 0
        e2e_ms = (time.time_ns() - pub_ns) / 1e6 if pub_ns else 0.0
        self._counters["received"] += 1

        if action.startswith("invalidate_"):
            origin = data.get("origin")
            if origin is not None and origin == SharedRedisListener.PROCESS_ID:
                return True
            setup_id = data.get("setup_id", "")
            self._counters["invalidated"] += 1
            logger.debug(
                "[perf] signal_invalidate: e2e_ms=%.2f action=%s setup_id=%s",
                e2e_ms,
                action,
                setup_id,
            )
            if self._cache_invalidator is not None:
                inv_task: asyncio.Task[None] = asyncio.create_task(
                    self._cache_invalidator(action.removeprefix("invalidate_").upper(), setup_id),
                    name=f"invalidate_{action}",
                )
                inv_task.add_done_callback(log_unhandled)
            return True

        logger.debug(
            "[perf] signal_dispatch: e2e_ms=%.2f dispatch_ms=%.2f action=%s task_id=%s",
            e2e_ms,
            (time.perf_counter_ns() - dispatch_t0) / 1e6,
            action,
            task_id,
        )

        if action not in {"cancel", "stop"}:
            return True

        task = self._task_refs.get(task_id)
        session = self._task_sessions.get(task_id)
        if task is None or session is None:
            logger.debug("[signal] dispatch_skipped: action=%s reason=not_local task_id=%s", action, task_id)
            return False
        if task.done():
            logger.info(
                "[signal] dispatch_skipped: action=%s reason=task_already_done task_id=%s",
                action,
                task_id,
            )
            return False
        if session.pending_signal_action or session.cancelled:
            logger.info(
                "dispatch_skipped: action=%s reason=already_cancelling pending=%s payload=%s",
                action,
                session.pending_signal_action,
                raw_json,
                extra={"task_id": task_id},
            )
            return False

        session.pending_signal_action = action
        session.last_signal_published_ns = pub_ns
        task.cancel()
        return True

    @staticmethod
    def _parse_message(msg: dict[str, Any]) -> tuple[str, dict[str, Any], str] | None:
        """Extract ``(task_id, data, raw_json)`` from a PubSub message.

        Returns:
            The triple, or ``None`` if the message is not a usable ``signal_ch:`` payload.
        """
        if msg["type"] not in {"message", "pmessage"}:
            return None
        channel = msg["channel"].decode() if isinstance(msg["channel"], bytes) else msg["channel"]
        if not channel.startswith("signal_ch:"):
            return None
        task_id = channel[len("signal_ch:") :]
        try:
            raw_json = msg["data"].decode() if isinstance(msg["data"], bytes) else msg["data"]
            data = json.loads(raw_json)
        except (ValueError, TypeError):  # ValueError covers JSONDecodeError and UnicodeDecodeError
            data = None
        if isinstance(data, dict):
            pub_ns = data.get("published_at_ns") or 0
            # 64 bits: the e2e latency maths turns it into a float, which overflows past ~1e308.
            if isinstance(data.get("action", ""), str) and isinstance(pub_ns, int) and pub_ns.bit_length() <= 64:  # ruff: ignore[magic-value-comparison]
                return task_id, data, raw_json
        # A raise here would cost the listener its subscription and the signals published during the backoff.
        # TODO(validate): SIGNAL-UNUSABLE-PAYLOAD-DROPPED a peer payload that is not a UTF-8 JSON object with a string
        # action and an integer published_at_ns is dropped; listener_restarts stays 0 and the next cancel lands
        logger.warning(
            "[VALIDATE SIGNAL-UNUSABLE-PAYLOAD-DROPPED] unusable signal dropped: task_id=%s, payload size %d",
            task_id,
            len(msg["data"]) if isinstance(msg["data"], (bytes, str)) else 0,
        )
        return None

    async def _listen_loop(self) -> None:
        """Drain PubSub messages; exponential-backoff retry on transient Redis errors."""
        backoff = 0.1
        while not self._stop_event.is_set():
            try:  # ruff: ignore[too-many-statements-in-try-clause]
                if self._pubsub is None:
                    self._pubsub = self._redis_client.pubsub()
                    psub_t0 = time.perf_counter_ns()
                    await self._pubsub.psubscribe("signal_ch:*")
                    psub_ms = (time.perf_counter_ns() - psub_t0) / 1e6
                    logger.debug(
                        "[perf] signal_psubscribe: psubscribe_ms=%.2f pattern=signal_ch:* phase=loop",
                        psub_ms,
                    )
                msg = await self._pubsub.get_message(ignore_subscribe_messages=True, timeout=0.5)
                if msg is not None:
                    parsed = self._parse_message(msg)
                    if parsed is not None:
                        route_task_id, data, raw_json = parsed
                        pub_ns = data.get("published_at_ns") or 0
                        e2e_ms = (time.time_ns() - pub_ns) / 1e6 if pub_ns else 0.0
                        logger.debug(
                            "[perf] signal_route: e2e_ms=%.2f action=%s task_id=%s",
                            e2e_ms,
                            data.get("action", ""),
                            route_task_id,
                        )
                        self.dispatch_signal(route_task_id, data, raw_json)
                backoff = 0.1
            except asyncio.CancelledError:
                break
            except Exception:
                self._counters["restarts"] += 1
                if self._pubsub is not None:
                    with contextlib.suppress(Exception):
                        await self._pubsub.aclose()
                self._pubsub = None
                logger.exception("SharedRedisListener iteration error, retrying in %.1fs", backoff)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 10.0)

            now = time.monotonic()
            if now - self._last_counters_log >= 60.0:  # ruff: ignore[magic-value-comparison]
                c = self._counters
                logger.debug(
                    "[perf] signal_counters: origin=%s received=%d deduped=%d "
                    "listener_restarts=%d active_subs=%d subscribed_total=%d "
                    "invalidated=%d",
                    SharedRedisListener.PROCESS_ID,
                    c["received"],
                    c["deduped"],
                    c["restarts"],
                    len(self._task_refs),
                    c["subscribed"],
                    c["invalidated"],
                )
                self._last_counters_log = now
        self._listen_task = None

    async def close(self) -> None:
        """Stop the listener and close the PubSub connection."""
        self._stop_event.set()
        if self._listen_task is not None and not self._listen_task.done():
            self._listen_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._listen_task
        self._task_refs.clear()
        self._task_sessions.clear()
        self._last_seen.clear()
        if self._pubsub is not None:
            with contextlib.suppress(Exception):
                await self._pubsub.punsubscribe("signal_ch:*")
            with contextlib.suppress(Exception):
                await self._pubsub.aclose()
            self._pubsub = None
