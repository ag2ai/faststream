import logging
import math
from abc import abstractmethod
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from typing import TYPE_CHECKING, Any, Generic, NamedTuple, Optional, TypeAlias, TypeVar

import anyio
from redis.exceptions import ResponseError
from typing_extensions import override

from faststream._internal.endpoint.subscriber import (
    ConsumeRetryAfterException,
    ConsumeStopException,
)
from faststream._internal.endpoint.subscriber.utils import weak_method
from faststream._internal.endpoint.utils import process_msg
from faststream.redis.exceptions import (
    StreamClaimUnsupportedError,
    StreamGroupNotFoundError,
)
from faststream.redis.message import (
    BatchStreamMessage,
    DefaultStreamMessage,
    RedisBatchStreamMessage,
    RedisStreamMessage,
)
from faststream.redis.parser import (
    RedisBatchStreamParser,
    RedisStreamParser,
)

from .basic import CONSUME_ERROR_BACKOFF_SECONDS, LogicSubscriber

if TYPE_CHECKING:
    from faststream._internal.endpoint.subscriber import SubscriberSpecification
    from faststream._internal.endpoint.subscriber.call_item import (
        CallsCollection,
    )
    from faststream.message import StreamMessage as BrokerStreamMessage
    from faststream.redis.message import (
        _StreamMessage,
    )
    from faststream.redis.parser.parsers import _StreamParser
    from faststream.redis.schemas import StreamSub
    from faststream.redis.subscriber.config import RedisSubscriberConfig


TopicName: TypeAlias = bytes
Offset: TypeAlias = bytes

# With `StreamSub.claim_min_idle_time` (XREADGROUP CLAIM), every entry carries
# two extra fields: idle time (ms) and previous-delivery count.
StreamEntry: TypeAlias = (
    tuple[Offset, dict[bytes, bytes]] | tuple[Offset, dict[bytes, bytes], int, int]
)

ReadResponse = tuple[
    tuple[
        TopicName,
        tuple[StreamEntry, ...],
    ],
    ...,
]
ReadCallable = Callable[[str], Awaitable[ReadResponse]]


class ClaimMeta(NamedTuple):
    """Per-entry XREADGROUP CLAIM metadata."""

    idle_time: int
    """Milliseconds since the last delivery."""

    delivery_count: int
    """Previous deliveries: 0 for a new entry, XPENDING's `times_delivered` - 1."""


BaseStreamMsgType = TypeVar(
    "BaseStreamMsgType", bound="BatchStreamMessage | DefaultStreamMessage"
)
BaseRedisStreamMsgType = TypeVar(
    "BaseRedisStreamMsgType", bound="RedisStreamMessage | RedisBatchStreamMessage"
)


class _StreamHandlerMixin(
    LogicSubscriber[BaseStreamMsgType, BaseRedisStreamMsgType],
    Generic[BaseStreamMsgType, BaseRedisStreamMsgType],
):
    __slots__ = (
        "_stream_sub",
        "autoclaim_start_id",
        "claim_min_idle_time",
        "last_id",
        "min_idle_time",
        "parser",
        "read_func",
        "read_id",
    )

    parser: "_StreamParser[BaseStreamMsgType, BaseRedisStreamMsgType]"
    read_func: ReadCallable | None

    def __init__(
        self,
        config: "RedisSubscriberConfig[BaseStreamMsgType, BaseRedisStreamMsgType]",
        specification: "SubscriberSpecification[Any, Any]",
        calls: "CallsCollection[BaseStreamMsgType, BaseRedisStreamMsgType]",
    ) -> None:
        super().__init__(config, specification, calls)

        assert config.stream_sub
        self._stream_sub = config.stream_sub
        self.last_id = config.stream_sub.last_id
        self.read_id = self.last_id
        self.min_idle_time = config.stream_sub.min_idle_time
        self.claim_min_idle_time = config.stream_sub.claim_min_idle_time
        self.autoclaim_start_id = b"0-0"
        self.read_func = None

    @property
    def stream_sub(self) -> "StreamSub":
        return self._stream_sub.add_prefix(self._outer_config.prefix)

    def get_log_context(
        self,
        message: Optional["BrokerStreamMessage[Any]"],
    ) -> dict[str, str]:
        return self.build_log_context(
            message=message,
            channel=self.stream_sub.name,
        )

    @override
    async def _fetch_for_consume(self) -> Sequence[BaseStreamMsgType] | None:
        try:
            with self.consume_manager.shutdown_cancel_scope():
                return await self._get_msgs()
        except (ConsumeStopException, ConsumeRetryAfterException):
            raise
        except StreamClaimUnsupportedError as e:
            await self._stop_on_terminal_error(e, str(e))
            raise ConsumeStopException from e

        except ResponseError as e:
            if "NOGROUP" in str(e):
                msg = (
                    f"Consumer group `{self.stream_sub.group}` for stream "
                    f"`{self.stream_sub.name}` no longer exists. "
                    "The stream was likely deleted or flushed. "
                    "Stopping subscriber — restart the application to recreate the group."
                )
                await self._stop_on_terminal_error(StreamGroupNotFoundError(msg), msg)
                raise ConsumeStopException from e
            raise

        except Exception as e:
            self._log(
                log_level=logging.ERROR,
                message="Message fetch error",
                exc_info=e,
            )
            raise ConsumeRetryAfterException(CONSUME_ERROR_BACKOFF_SECONDS) from e
        return None

    async def _read_group(self, _: str) -> ReadResponse:
        stream = self.stream_sub
        return await self._xreadgroup(
            count=stream.max_records,
            block=stream.polling_interval,
            noack=stream.no_ack,
        )

    async def _read_autoclaim(self, _: str) -> ReadResponse:
        stream = self.stream_sub
        assert self.min_idle_time is not None
        stream_message = await self._client.xautoclaim(
            name=stream.name,
            groupname=stream.group,
            consumername=stream.consumer,
            min_idle_time=self.min_idle_time,
            start_id=self.autoclaim_start_id,
            count=1,
        )
        stream_name = stream.name.encode()
        (next_id, messages, *_) = stream_message

        # Update start_id for next call
        self.autoclaim_start_id = next_id

        if next_id == b"0-0" and not messages:
            raise ConsumeRetryAfterException(stream.polling_interval / 1000)

        return ((stream_name, messages),)

    async def _read_plain(self, last_id: str) -> ReadResponse:
        stream = self.stream_sub
        res: ReadResponse = await self._client.xread(
            {stream.name: last_id},
            block=stream.polling_interval,
            count=stream.max_records,
        )
        return res

    async def _stop_on_terminal_error(self, exc: Exception, msg: str) -> None:
        # A terminal error: re-running the read cannot fix it, and raising it
        # would make the task supervisor restart the read in a hot loop. Stop
        # the subscriber for good and, if the broker runs inside an app, exit.
        self._log(log_level=logging.CRITICAL, message=msg, exc_info=exc)
        await self.stop(blocking=False)
        if app := self._outer_config.fd_config.context.get("app"):
            app.exit()

    @override
    async def start(self) -> None:
        client = self._client

        stream = self.stream_sub

        self.parser._setup(client, stream.group)

        read: ReadCallable

        if stream.group and stream.consumer:
            group_create_id = "$" if self.last_id == ">" else self.last_id
            try:
                await client.xgroup_create(
                    name=stream.name,
                    id=group_create_id,
                    groupname=stream.group,
                    mkstream=stream.declare,
                )
            except ResponseError as e:
                if "already exists" not in str(e):
                    raise
            else:
                self.read_id = ">"

            self.last_id = self.read_id

            read = (
                self._read_group if stream.min_idle_time is None else self._read_autoclaim
            )

        else:
            if self.last_id == "$":
                entries = await client.xrevrange(stream.name, count=1)
                self.last_id = entries[0][0].decode() if entries else "0-0"

            read = self._read_plain

        self.read_func = weak_method(read)

        with anyio.fail_after(3):
            await self._client.ping()
        await super().start()

    @abstractmethod
    def _wrap_raw(
        self,
        channel: str,
        message_id: bytes,
        data: dict[bytes, bytes],
        claim_meta: "ClaimMeta | None",
    ) -> BaseStreamMsgType:
        """Wrap a single read stream entry into this subscriber's raw message."""
        raise NotImplementedError

    @override
    async def get_one(
        self,
        *,
        timeout: float = 5.0,
    ) -> "BaseRedisStreamMsgType | None":
        assert not self.calls, (
            "You can't use `get_one` method if subscriber has registered handlers."
        )
        claim_meta: ClaimMeta | None = None

        if self.stream_sub.group and self.stream_sub.consumer:
            if self.min_idle_time is None:
                stream_message = await self._xreadgroup(
                    count=1,
                    block=math.ceil(timeout * 1000),
                    noack=self.stream_sub.no_ack,
                )
                if not stream_message:
                    return None

                ((stream_name, (entry,)),) = stream_message
                message_id, raw_message, claim_meta = self._parse_stream_entry(entry)
            else:
                stream_message = await self._client.xautoclaim(
                    name=self.stream_sub.name,
                    groupname=self.stream_sub.group,
                    consumername=self.stream_sub.consumer,
                    min_idle_time=self.min_idle_time,
                    start_id=self.autoclaim_start_id,
                    count=1,
                )
                (next_id, messages, *_) = stream_message
                # Update start_id for next call
                self.autoclaim_start_id = next_id
                if not messages:
                    return None
                stream_name = self.stream_sub.name.encode()
                ((message_id, raw_message),) = messages
        else:
            stream_message = await self._client.xread(
                {self.stream_sub.name: self.last_id},
                block=math.ceil(timeout * 1000),
                count=1,
            )
            if not stream_message:
                return None

            ((stream_name, ((message_id, raw_message),)),) = stream_message

        self.last_id = message_id.decode()

        redis_incoming_msg = self._wrap_raw(
            stream_name.decode(), message_id, raw_message, claim_meta
        )

        context = self._outer_config.context
        async_parser, async_decoder = self._get_parser_and_decoder()

        return await process_msg(
            msg=redis_incoming_msg,
            middlewares=(
                m(redis_incoming_msg, context=context) for m in self._broker_middlewares
            ),
            parser=async_parser,
            decoder=async_decoder,
        )

    @override
    async def __aiter__(self) -> AsyncIterator["BaseRedisStreamMsgType"]:
        assert not self.calls, (
            "You can't use iterator if subscriber has registered handlers."
        )

        timeout = 5

        context = self._outer_config.context
        async_parser, async_decoder = self._get_parser_and_decoder()

        claim_meta: ClaimMeta | None

        while True:
            claim_meta = None

            if self.stream_sub.group and self.stream_sub.consumer:
                if self.min_idle_time is None:
                    stream_message = await self._xreadgroup(
                        count=1,
                        block=math.ceil(timeout * 1000),
                        noack=self.stream_sub.no_ack,
                    )
                    if not stream_message:
                        continue

                    ((stream_name, (entry,)),) = stream_message
                    message_id, raw_message, claim_meta = self._parse_stream_entry(
                        entry,
                    )
                else:
                    stream_message = await self._client.xautoclaim(
                        name=self.stream_sub.name,
                        groupname=self.stream_sub.group,
                        consumername=self.stream_sub.consumer,
                        min_idle_time=self.min_idle_time,
                        start_id=self.autoclaim_start_id,
                        count=1,
                    )
                    (next_id, messages, *_) = stream_message
                    # Update start_id for next call
                    self.autoclaim_start_id = next_id
                    if not messages:
                        continue
                    stream_name = self.stream_sub.name.encode()
                    ((message_id, raw_message),) = messages
            else:
                stream_message = await self._client.xread(
                    {self.stream_sub.name: self.last_id},
                    block=math.ceil(timeout * 1000),
                    count=1,
                )
                if not stream_message:
                    continue

                ((stream_name, ((message_id, raw_message),)),) = stream_message

            self.last_id = message_id.decode()

            redis_incoming_msg = self._wrap_raw(
                stream_name.decode(), message_id, raw_message, claim_meta
            )

            msg = await process_msg(
                msg=redis_incoming_msg,
                middlewares=(
                    m(redis_incoming_msg, context=context)
                    for m in self._broker_middlewares
                ),
                parser=async_parser,
                decoder=async_decoder,
            )
            assert msg
            yield msg

    async def _xreadgroup(
        self,
        *,
        count: int | None,
        block: int | None,
        noack: bool = False,
    ) -> ReadResponse:
        stream = self.stream_sub

        response: ReadResponse

        if self.claim_min_idle_time is None:
            response = await self._client.xreadgroup(
                groupname=stream.group,
                consumername=stream.consumer,
                streams={stream.name: self.read_id},
                count=count,
                block=block,
                noack=noack,
            )
            return response

        try:
            # types-redis stubs predate `claim_min_idle_time`; StreamSub validation
            # guarantees redis-py 7.1.0+ (which accepts it) whenever it is set.
            response = await self._client.xreadgroup(  # type: ignore[call-arg]
                groupname=stream.group,
                consumername=stream.consumer,
                streams={stream.name: self.read_id},
                count=count,
                block=block,
                noack=noack,
                claim_min_idle_time=self.claim_min_idle_time,
            )
        except ResponseError as e:
            if "syntax error" not in str(e).lower():
                raise

            msg = (
                "Redis server rejected the XREADGROUP CLAIM option for "
                f"stream `{stream.name}`. `claim_min_idle_time` "
                "requires Redis server 8.4+."
            )
            raise StreamClaimUnsupportedError(msg) from e

        return response

    def _parse_stream_entry(
        self,
        entry: "StreamEntry",
    ) -> tuple[bytes, dict[bytes, bytes], ClaimMeta | None]:
        message_id, data, *claim_meta = entry

        if self.claim_min_idle_time is None:
            return message_id, data, None

        if len(claim_meta) == 2:
            return message_id, data, ClaimMeta(*claim_meta)

        # Redis ignores CLAIM for an explicit id, so a bare entry means the
        # requested recovery is silently off; surface it instead of continuing.
        msg = (
            "Stream entry is missing XREADGROUP CLAIM metadata. Redis ignores "
            "the CLAIM option when reading with an explicit id, so the "
            "requested `claim_min_idle_time` behavior is disabled."
        )
        raise ValueError(msg)


class StreamSubscriber(_StreamHandlerMixin[DefaultStreamMessage, RedisStreamMessage]):
    __slots__ = ()

    def __init__(
        self,
        config: "RedisSubscriberConfig[DefaultStreamMessage, RedisStreamMessage]",
        specification: "SubscriberSpecification[Any, Any]",
        calls: "CallsCollection[DefaultStreamMessage, RedisStreamMessage]",
    ) -> None:
        self.parser = RedisStreamParser(config)
        config.decoder = self.parser.decode_message
        config.parser = self.parser.parse_message
        super().__init__(config, specification, calls)

    @override
    def _wrap_raw(
        self,
        channel: str,
        message_id: bytes,
        data: dict[bytes, bytes],
        claim_meta: "ClaimMeta | None",
    ) -> DefaultStreamMessage:
        msg = DefaultStreamMessage(
            type="stream",
            channel=channel,
            message_ids=[message_id],
            data=data,
        )
        _attach_claim_metadata(msg, [claim_meta])
        return msg

    async def _get_msgs(self) -> Sequence[DefaultStreamMessage] | None:
        assert self.read_func
        result = []
        for stream_name, msgs in await self.read_func(self.last_id):
            if msgs:
                self.last_id = msgs[-1][0].decode()

                for entry in msgs:
                    message_id, raw_msg, claim_meta = self._parse_stream_entry(entry)

                    result.append(
                        self._wrap_raw(
                            stream_name.decode(), message_id, raw_msg, claim_meta
                        )
                    )
        return result


class StreamBatchSubscriber(
    _StreamHandlerMixin[BatchStreamMessage, RedisBatchStreamMessage]
):
    __slots__ = ()

    def __init__(
        self,
        config: "RedisSubscriberConfig[BatchStreamMessage, RedisBatchStreamMessage]",
        specification: "SubscriberSpecification[Any, Any]",
        calls: "CallsCollection[BatchStreamMessage, RedisBatchStreamMessage]",
    ) -> None:
        self.parser = RedisBatchStreamParser(config)
        config.decoder = self.parser.decode_message
        config.parser = self.parser.parse_message
        super().__init__(config, specification, calls)

    @override
    def _wrap_raw(
        self,
        channel: str,
        message_id: bytes,
        data: dict[bytes, bytes],
        claim_meta: "ClaimMeta | None",
    ) -> BatchStreamMessage:
        msg = BatchStreamMessage(
            type="bstream",
            channel=channel,
            message_ids=[message_id],
            data=[data],
        )
        _attach_claim_metadata(msg, [claim_meta])
        return msg

    async def _get_msgs(self) -> Sequence[BatchStreamMessage]:
        assert self.read_func
        result = []
        for stream_name, msgs in await self.read_func(self.last_id):
            if msgs:
                self.last_id = msgs[-1][0].decode()

                data: list[dict[bytes, bytes]] = []
                ids: list[bytes] = []
                claim_metas: list[ClaimMeta | None] = []
                for entry in msgs:
                    message_id, i, claim_meta = self._parse_stream_entry(entry)
                    data.append(i)
                    ids.append(message_id)
                    claim_metas.append(claim_meta)

                msg = BatchStreamMessage(
                    type="bstream",
                    channel=stream_name.decode(),
                    data=data,
                    message_ids=ids,
                )
                _attach_claim_metadata(msg, claim_metas)
                result.append(msg)
        return result


def _attach_claim_metadata(
    message: "_StreamMessage",
    claim_metas: "Sequence[ClaimMeta | None]",
) -> None:
    # `_parse_stream_entry` yields metadata for every entry or for none,
    # so plain subscribers leave the message untouched.
    metas = [m for m in claim_metas if m is not None]
    if not metas:
        return

    message["idle_times"] = [m.idle_time for m in metas]
    message["delivery_counts"] = [m.delivery_count for m in metas]
