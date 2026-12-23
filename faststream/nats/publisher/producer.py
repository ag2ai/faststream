import asyncio
from abc import abstractmethod
from contextlib import suppress
from typing import TYPE_CHECKING, Any, Optional
from uuid import uuid4

import anyio
import nats
from nats.aio.client import NO_RESPONDERS_STATUS
from nats.js.api import Header
from typing_extensions import override

from faststream._internal.endpoint.utils import ParserComposition
from faststream._internal.parser import DefaultCodec
from faststream._internal.producer import ProducerProto
from faststream.exceptions import FeatureNotSupportedException
from faststream.nats.helpers.state import (
    ConnectedState,
    ConnectionState,
    EmptyConnectionState,
)
from faststream.nats.parser import NatsParser
from faststream.nats.response import NatsPublishCommand, NatsPublishIncrementCommand

if TYPE_CHECKING:
    from fast_depends.library.serializer import SerializerProto
    from nats.aio.client import Client
    from nats.aio.msg import Msg
    from nats.js import JetStreamContext

    from faststream._internal.parser import CodecProto
    from faststream._internal.types import (
        AsyncCallable,
        CustomCallable,
    )
    from faststream.nats.schemas import PubAck


async def _encode_command(
    cmd: "NatsPublishCommand",
    codec: "CodecProto",
    serializer: Optional["SerializerProto"],
) -> tuple[bytes, str | None]:
    if isinstance(cmd, NatsPublishIncrementCommand):
        # Counter streams reject non-empty bodies, so broker codecs must not wrap increments.
        return b"", None
    return await codec.encode(cmd.body, serializer)


class NatsFastProducer(ProducerProto[NatsPublishCommand]):
    __slots__ = ()

    def connect(
        self,
        connection: Any,
        serializer: Optional["SerializerProto"],
        codec: Optional["CodecProto"] = None,
    ) -> None: ...

    def disconnect(self) -> None: ...

    @abstractmethod
    async def publish(self, cmd: "NatsPublishCommand") -> Optional["PubAck"]: ...

    @abstractmethod
    async def request(self, cmd: "NatsPublishCommand") -> "Msg": ...

    @abstractmethod
    async def publish_batch(self, cmd: "NatsPublishCommand") -> "PubAck": ...


class NatsFastProducerImpl(NatsFastProducer):
    """A class to represent a NATS producer."""

    __slots__ = (
        "__state",
        "_decoder",
        "_parser",
        "codec",
        "serializer",
    )

    _decoder: "AsyncCallable"
    _parser: "AsyncCallable"

    def __init__(
        self,
        parser: Optional["CustomCallable"],
        decoder: Optional["CustomCallable"],
    ) -> None:
        self.serializer: SerializerProto | None = None
        self.codec: CodecProto = DefaultCodec()

        default = NatsParser(pattern="", is_ack_disabled=True)
        self._parser = ParserComposition(parser, default.parse_message)
        self._decoder = ParserComposition(decoder, default.decode_message)

        self.__state: ConnectionState[Client] = EmptyConnectionState()

    def connect(
        self,
        connection: "Client",
        serializer: Optional["SerializerProto"],
        codec: Optional["CodecProto"] = None,
    ) -> None:
        self.serializer = serializer
        self.codec = codec or DefaultCodec()
        self.__state = ConnectedState(connection)

    def disconnect(self) -> None:
        self.__state = EmptyConnectionState()

    @override
    async def publish(self, cmd: "NatsPublishCommand") -> None:
        if cmd.msg_ttl:
            msg = "NATS Core doesn't support publishing with msg_ttl. Use JetStream."
            raise FeatureNotSupportedException(msg)

        payload, content_type = await _encode_command(cmd, self.codec, self.serializer)

        headers_to_send = {
            "content-type": content_type or "",
            **cmd.headers_to_publish(),
        }

        return await self.__state.connection.publish(
            subject=cmd.destination,
            payload=payload,
            reply=cmd.reply_to,
            headers=headers_to_send,
        )

    @override
    async def publish_batch(self, cmd: "NatsPublishCommand") -> "PubAck":
        msg = "NATS Core doesn't support publishing in batches. Use JetStream."
        raise FeatureNotSupportedException(msg)

    @override
    async def request(self, cmd: "NatsPublishCommand") -> "Msg":
        if cmd.msg_ttl:
            msg = "NATS Core doesn't support publishing with msg_ttl. Use JetStream."
            raise FeatureNotSupportedException(msg)

        payload, content_type = await _encode_command(cmd, self.codec, self.serializer)

        headers_to_send = {
            "content-type": content_type or "",
            **cmd.headers_to_publish(),
        }

        return await self.__state.connection.request(
            subject=cmd.destination,
            payload=payload,
            headers=headers_to_send,
            timeout=cmd.timeout,
        )


class NatsJSFastProducer(NatsFastProducer):
    """A class to represent a NATS JetStream producer."""

    __slots__ = (
        "__state",
        "_decoder",
        "_parser",
        "codec",
        "serializer",
    )

    _decoder: "AsyncCallable"
    _parser: "AsyncCallable"

    def __init__(
        self,
        *,
        parser: Optional["CustomCallable"],
        decoder: Optional["CustomCallable"],
    ) -> None:
        self.serializer: SerializerProto | None = None
        self.codec: CodecProto = DefaultCodec()

        default = NatsParser(pattern="", is_ack_disabled=True)
        self._parser = ParserComposition(parser, default.parse_message)
        self._decoder = ParserComposition(decoder, default.decode_message)

        self.__state: ConnectionState[JetStreamContext] = EmptyConnectionState()

    def connect(
        self,
        connection: "JetStreamContext",
        serializer: Optional["SerializerProto"],
        codec: Optional["CodecProto"] = None,
    ) -> None:
        self.serializer = serializer
        self.codec = codec or DefaultCodec()
        self.__state = ConnectedState(connection)

    def disconnect(self) -> None:
        self.__state = EmptyConnectionState()

    @override
    async def publish(self, cmd: "NatsPublishCommand") -> "PubAck":
        payload, content_type = await _encode_command(cmd, self.codec, self.serializer)

        headers_to_send = {
            "content-type": content_type or "",
            **cmd.headers_to_publish(js=True),
        }

        return await self.__state.connection.publish(
            subject=cmd.destination,
            payload=payload,
            headers=headers_to_send,
            stream=cmd.stream,
            timeout=cmd.timeout,
            msg_ttl=cmd.msg_ttl,
        )

    @override
    async def publish_batch(self, cmd: "NatsPublishCommand") -> "PubAck":
        """Publish all messages of the command as one atomic batch.

        The stream stores all the messages or none of them.
        The stream must have `allow_atomic=True`. NATS server 2.12 or later is necessary.
        """
        bodies = cmd.batch_bodies
        batch_id = cmd.batch_id or uuid4().hex
        headers = cmd.headers_to_publish(js=True)

        for sequence, body in enumerate(bodies[:-1], start=1):
            payload, content_type = await self.codec.encode(body, self.serializer)
            headers = {
                "content-type": content_type or "",
                **headers,
                "Nats-Batch-Id": batch_id,
                "Nats-Batch-Sequence": str(sequence),
            }
            if cmd.msg_ttl:
                headers["Nats-TTL"] = f"{cmd.msg_ttl}s"
            await self.__state.connection._nc.publish(
                subject=cmd.destination, payload=payload, headers=headers
            )

        # The server stores the batch when it gets the commit message.
        # Its acknowledgement tells if the stream accepted the full batch.
        payload, content_type = await self.codec.encode(bodies[-1], self.serializer)
        return await self.__state.connection.publish(
            subject=cmd.destination,
            payload=payload,
            headers={
                "content-type": content_type or "",
                **headers,
                "Nats-Batch-Id": batch_id,
                "Nats-Batch-Sequence": str(len(bodies)),
                "Nats-Batch-Commit": "1",
            },
            stream=cmd.stream,
            timeout=cmd.timeout,
            msg_ttl=cmd.msg_ttl,
        )

    @override
    async def request(self, cmd: "NatsPublishCommand") -> "Msg":
        payload, content_type = await _encode_command(cmd, self.codec, self.serializer)

        reply_to = self.__state.connection._nc.new_inbox()
        future: asyncio.Future[Msg] = asyncio.Future()
        sub = await self.__state.connection._nc.subscribe(
            reply_to,
            future=future,
            max_msgs=1,
        )
        try:
            await sub.unsubscribe(limit=1)

            headers_to_send = {
                "content-type": content_type or "",
                "reply_to": reply_to,
                **cmd.headers_to_publish(js=False),
            }

            with anyio.fail_after(cmd.timeout):
                await self.__state.connection.publish(
                    subject=cmd.destination,
                    payload=payload,
                    headers=headers_to_send,
                    stream=cmd.stream,
                    timeout=cmd.timeout,
                    msg_ttl=cmd.msg_ttl,
                )

                msg = await future

                if (  # pragma: no cover
                    msg.headers
                    and (msg.headers.get(Header.STATUS) == NO_RESPONDERS_STATUS)
                ):
                    raise nats.errors.NoRespondersError

                return msg
        finally:
            future.cancel()
            # The one-message limit cannot remove an inbox that never receives a reply.
            with (
                anyio.CancelScope(shield=True),
                suppress(
                    nats.errors.ConnectionClosedError,
                    nats.errors.ConnectionDrainingError,
                ),
            ):
                await sub.unsubscribe()


class FakeNatsFastProducer(NatsFastProducer):
    __slots__ = ()

    def connect(
        self,
        connection: Any,
        serializer: Optional["SerializerProto"],
        codec: Optional["CodecProto"] = None,
    ) -> None:
        raise NotImplementedError

    def disconnect(self) -> None:
        raise NotImplementedError

    @override
    async def publish(self, cmd: "NatsPublishCommand") -> None:
        raise NotImplementedError

    @override
    async def request(self, cmd: "NatsPublishCommand") -> "Msg":
        raise NotImplementedError

    @override
    async def publish_batch(self, cmd: "NatsPublishCommand") -> "PubAck":
        raise NotImplementedError
