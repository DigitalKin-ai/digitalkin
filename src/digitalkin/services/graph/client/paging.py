"""Automatic pagination of the listing RPCs."""

from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from typing import TypeVar

_T = TypeVar("_T")


class Pager:
    """Turn an offset/limit RPC into an async iterator of items."""

    @staticmethod
    async def iterate(
        fetch: Callable[[int, int], Awaitable[tuple[Sequence[_T], int]]], *, page_size: int = 50
    ) -> AsyncIterator[_T]:
        """Yield every item, requesting pages until the listing is exhausted.

        The listing is read offset by offset, not from a snapshot: a write between two pages can shift items.

        Args:
            fetch: Gets one page from ``(offset, limit)``; returns the items and the server's ``total_count``
                (0 when unknown).
            page_size: Items asked per request.

        Yields:
            The items, in server order.
        """
        offset = 0
        while True:
            items, total = await fetch(offset, page_size)
            for item in items:
                yield item
            offset += len(items)
            if not items or (total and offset >= total):
                return
