"""Zero-copy proto binary stream reader for Redis.

Reads ``google.protobuf.Struct`` entries stored as serialized binary bytes in a
Redis Stream (``{pb, seq}`` entries + an ``eos`` marker), as written by
``module_runner._on_output`` on the Gateway hot path. Avoids the JSON round-trip:

Read:  Redis XREAD → bytes → ``Struct.ParseFromString()`` (~0.1-0.5ms)
vs JSON: Redis XREAD → ``json.loads()`` → dict → ``Struct.update()`` (~3-8ms)
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from google.protobuf import struct_pb2
from google.protobuf.message import DecodeError

from digitalkin.logger import logger
from digitalkin.models.settings.gateway import get_gateway_settings

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator

    from digitalkin.core.task_manager.redis.redis_client import RedisClient


class ProtoStreamReader:
    """Reads proto Struct binary bytes from a Redis Stream.

    Zero-copy read: bytes → ``ParseFromString()`` → proto Struct.
    No JSON parsing, no dict intermediate.
    """

    _task_id: str
    _redis_client: RedisClient
    _stream_key: str
    _last_id: str
    _last_seq: int

    def __init__(self, task_id: str, redis_client: RedisClient) -> None:
        """Initialize proto stream reader.

        Args:
            task_id: Unique task identifier.
            redis_client: Shared Redis connection.
        """
        self._task_id = task_id
        self._redis_client = redis_client
        self._stream_key = f"task:{task_id}:stream"
        self._last_id = "0-0"
        self._last_seq = 0

    async def read_structs(  # ruff: ignore[complex-structure]
        self,
        count: int = 50,
        skip_to_seq: int | None = None,
    ) -> AsyncGenerator[struct_pb2.Struct, None]:
        """Read proto Structs from the stream until EOS.

        Blocks on ``XREAD`` for up to ``block_ms`` per iteration. Entries
        are deserialized via ``ParseFromString()`` (zero-copy from Redis
        bytes). Terminates when an entry with ``eos=true`` is read. The read
        position lives in this reader only: a resume passes ``skip_to_seq``.

        Args:
            count: Max entries per XREAD call.
            skip_to_seq: If set, entries with stored ``seq <= skip_to_seq``
                are consumed (gap detection advances) but not yielded, so a
                resumed reader starts past the consumer's cursor.

        Yields:
            Proto Struct objects from the stream.
        """
        block_ms = get_gateway_settings().stream.stream_read_block_ms
        while True:
            result = await self._redis_client.xread(
                {self._stream_key: self._last_id},
                count=count,
                block=block_ms,
            )
            if not result:
                continue

            for _stream_name, entries in result:
                for entry_id, fields in entries:
                    self._last_id = entry_id if isinstance(entry_id, str) else entry_id.decode()

                    eos = fields.get(b"eos", b"")
                    if eos == b"true":
                        return

                    seq_field = fields.get(b"seq")
                    if seq_field is None:
                        # No stored seq to compare (a peer's seq-less write): never hidden, never a seq reference.
                        # TODO(validate): SEQ-LESS-ENTRY-YIELDED a seq-less stream.error reaches a resumed reader
                        logger.info(
                            "[VALIDATE SEQ-LESS-ENTRY-YIELDED] entry %s has no seq: task_id=%s",
                            self._last_id,
                            self._task_id,
                        )
                    else:
                        # errors="replace": a non-UTF-8 seq is malformed like any other, not a crash of the stream.
                        seq_raw = seq_field.decode(errors="replace")
                        try:
                            seq = int(seq_raw)
                        except ValueError:
                            logger.warning("Malformed seq=%r, skipping: task_id=%s", seq_raw, self._task_id)
                            continue
                        if seq != self._last_seq + 1 and self._last_seq > 0:
                            logger.warning(
                                "Gap in proto stream: task_id=%s expected=%d got=%d",
                                self._task_id,
                                self._last_seq + 1,
                                seq,
                            )
                        self._last_seq = seq

                        if skip_to_seq is not None and seq <= skip_to_seq:
                            continue

                    s = struct_pb2.Struct()
                    try:
                        s.ParseFromString(fields.get(b"pb", b""))
                    except DecodeError:
                        # M6: poison entry (truncated/corrupt pb) — drop it, keep the stream alive.
                        s.Clear()
                    if not s.fields:
                        # Identity and size only: an entry's payload is module output (personal data).
                        # TODO(validate): DROPPED-ENTRY-LOGGED every entry dropped for its payload is logged with it
                        logger.warning(
                            "[VALIDATE DROPPED-ENTRY-LOGGED] entry %s dropped, bad payload: task_id=%s seq=%r "
                            "fields=%s pb_bytes=%d",
                            self._last_id,
                            self._task_id,
                            seq_field,
                            sorted(k.decode(errors="replace") for k in fields),
                            len(fields.get(b"pb", b"")),
                        )
                        continue
                    yield s
