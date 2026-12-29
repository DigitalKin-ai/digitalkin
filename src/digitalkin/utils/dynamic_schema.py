"""Dynamic schema utilities for runtime value refresh in Pydantic models.

Mark fields as dynamic with ``Annotated`` metadata so their schema values
can be refreshed at runtime via sync or async fetchers.

See ``docs/module_authoring.md`` and ``tests/utils/test_dynamic_schema.py``.
"""

from __future__ import annotations

import asyncio
import inspect
import time
from collections.abc import Awaitable, Callable
from itertools import starmap
from typing import TYPE_CHECKING, Any, TypeVar

if TYPE_CHECKING:
    from pydantic.fields import FieldInfo

from digitalkin.logger import logger
from digitalkin.models.utils.dynamic_schema import ResolveResult

T = TypeVar("T")

Fetcher = Callable[[], T | Awaitable[T]]
"""Zero-arg sync or async fetcher."""


class DynamicField:
    """Metadata class for Annotated fields with dynamic fetchers.

    Use with typing.Annotated to mark fields that need runtime value resolution.
    Fetchers are callables (sync or async) that return values at runtime.

    Args:
        **fetchers: Mapping of key names to fetcher callables. Each fetcher
            takes no arguments and returns the value for that key.
    """

    __slots__ = ("fetchers",)

    def __init__(self, **fetchers: Fetcher[Any]) -> None:
        """Initialize with fetcher callables."""
        self.fetchers: dict[str, Fetcher[Any]] = fetchers

    def __repr__(self) -> str:
        """Return string representation."""
        keys = ", ".join(self.fetchers.keys())
        return f"DynamicField({keys})"

    def __eq__(self, other: object) -> bool:
        """Check equality based on fetchers.

        Returns:
            True if fetchers are equal, NotImplemented for non-DynamicField types.
        """
        if not isinstance(other, DynamicField):
            return NotImplemented
        return self.fetchers == other.fetchers

    def __hash__(self) -> int:
        """Hash based on fetcher keys (fetchers themselves aren't hashable).

        Returns:
            Hash value based on sorted fetcher keys.
        """
        return hash(tuple(sorted(self.fetchers.keys())))


Dynamic = DynamicField


class DynamicSchemaResolver:
    """Extract and resolve ``DynamicField`` fetchers from Pydantic fields."""

    @staticmethod
    def get_dynamic_metadata(field_info: FieldInfo) -> DynamicField | None:
        """Extract DynamicField metadata from a FieldInfo's metadata list.

        Args:
            field_info: The Pydantic FieldInfo object to inspect.

        Returns:
            The DynamicField metadata instance if found, None otherwise.
        """
        for meta in field_info.metadata:
            if isinstance(meta, DynamicField):
                return meta
        return None

    @staticmethod
    def has_dynamic(field_info: FieldInfo) -> bool:
        """Check if a field has DynamicField metadata.

        Args:
            field_info: The Pydantic FieldInfo object to check.

        Returns:
            True if the field has DynamicField metadata, False otherwise.
        """
        return DynamicSchemaResolver.get_dynamic_metadata(field_info) is not None

    @staticmethod
    def get_fetchers(field_info: FieldInfo) -> dict[str, Fetcher[Any]]:
        """Extract fetchers from a field's DynamicField metadata.

        Args:
            field_info: The Pydantic FieldInfo object to extract from.

        Returns:
            Dict mapping key names to fetcher callables, empty if no DynamicField metadata.
        """
        meta = DynamicSchemaResolver.get_dynamic_metadata(field_info)
        if meta is None:
            return {}
        return meta.fetchers

    @staticmethod
    async def _resolve_one(key: str, fetcher: Fetcher[Any]) -> tuple[str, Any]:
        """Resolve a single fetcher; its failure is the caller's to tell.

        Args:
            key: The fetcher key name.
            fetcher: The fetcher callable.

        Returns:
            Tuple of (key, resolved_value).

        Raises:
            Exception: If the fetcher raises an exception.
        """
        # Told before the call: a fetcher has no time bound, and one that hangs is found by this line alone.
        logger.debug("Resolving dynamic value %s", key)
        start_time = time.perf_counter()

        try:
            result = fetcher()
            if inspect.isawaitable(result):
                result = await result
        except Exception as e:
            logger.debug(
                "Dynamic value %s not resolved: %s after %.0f ms",
                key,
                type(e).__name__,
                (time.perf_counter() - start_time) * 1000,
            )
            raise

        logger.debug("Dynamic value %s resolved in %.0f ms", key, (time.perf_counter() - start_time) * 1000)
        return key, result

    @staticmethod
    async def resolve(fetchers: dict[str, Fetcher[Any]]) -> dict[str, Any]:
        """Resolve all dynamic fetchers to their actual values in parallel.

        To bound the time, wrap the call: ``async with asyncio.timeout(seconds): await resolve(...)``.

        Args:
            fetchers: Dict mapping key names to fetcher callables.

        Returns:
            Dict mapping key names to resolved values.

        Raises:
            asyncio.CancelledError: The call was cancelled (e.g. by the caller's ``asyncio.timeout``).
            Exception: The first exception a fetcher raises, unchanged; the other fetchers are not cancelled.
        """
        if not fetchers:
            return {}

        return dict(await asyncio.gather(*starmap(DynamicSchemaResolver._resolve_one, fetchers.items())))

    @staticmethod
    async def resolve_safe(
        fetchers: dict[str, Fetcher[Any]],
        *,
        budget: float | None = None,
    ) -> ResolveResult:
        """Resolve fetchers with structured error handling.

        Unlike ``resolve()``, this catches individual fetcher errors and
        returns them in a structured result, allowing partial success.

        Args:
            fetchers: Dict mapping key names to fetcher callables.
            budget: Seconds after which the fetchers still running are cancelled and recorded as timed out
                (a ``TimeoutError`` in ``errors``); the call still returns the partial result, it never raises.
                ``None`` (default) waits for every fetcher.

        Returns:
            ResolveResult with values and any errors that occurred.
        """
        if not fetchers:
            return ResolveResult()

        result = ResolveResult()

        async def safe_resolve_one(key: str, fetcher: Fetcher[Any]) -> None:
            """Resolve one fetcher, capturing errors."""
            try:
                _, value = await DynamicSchemaResolver._resolve_one(key, fetcher)
                result.values[key] = value
            except Exception as e:
                result.errors[key] = e

        tasks = list(starmap(safe_resolve_one, fetchers.items()))

        try:
            if budget is not None:
                await asyncio.wait_for(asyncio.gather(*tasks), timeout=budget)
            else:
                await asyncio.gather(*tasks)
        except TimeoutError as e:
            resolved_keys = set(result.values.keys()) | set(result.errors.keys())
            timed_out_keys = [key for key in fetchers if key not in resolved_keys]
            for key in timed_out_keys:
                result.errors[key] = e
            logger.debug("Dynamic values not resolved within %s s: %s", budget, ", ".join(timed_out_keys))

        return result
