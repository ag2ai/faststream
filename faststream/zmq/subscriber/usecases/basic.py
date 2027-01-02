import asyncio
from abc import abstractmethod
from collections.abc import AsyncIterator, Awaitable, Sequence
from contextlib import AbstractContextManager
from typing import TYPE_CHECKING, Any, cast

import anyio
import zmq
import zmq.asyncio
from typing_extensions import override

from faststream._internal.endpoint.subscriber import SubscriberUsecase
from faststream._internal.endpoint.subscriber.consume_manager import (
    ConsumeManagerProto,
    NoOpConsumeManager,
)
from faststream._internal.endpoint.utils import ParserComposition, process_msg
from faststream.zmq.config import Destination, message_topic
from faststream.zmq.message import ZMQMessage, ZMQRawMessage
from faststream.zmq.parser import ZMQParser, with_zmq_metadata

if TYPE_CHECKING:
    from faststream._internal.endpoint.publisher import PublisherProto
    from faststream._internal.endpoint.subscriber import SubscriberSpecification
    from faststream._internal.endpoint.subscriber.call_item import CallsCollection
    from faststream._internal.types import CustomCallable, Decoder, Parser
    from faststream.message import StreamMessage
    from faststream.zmq.broker.config import ZMQBrokerConfig
    from faststream.zmq.runtime import ZMQConnection
    from faststream.zmq.subscriber.config import ZMQSubscriberConfig
    from faststream.zmq.testing import ManualReceiver


class ZMQSubscriber(
    SubscriberUsecase[ZMQRawMessage, "StreamMessage[Any]", "ZMQBrokerConfig"]
):
    __slots__ = (
        "_active_calls",
        "_delivery",
        "_endpoint",
        "_parsers",
        "_socket",
        "_test_receiver",
    )

    def __init__(
        self,
        config: "ZMQSubscriberConfig",
        specification: "SubscriberSpecification[ZMQBrokerConfig, Any]",
        calls: "CallsCollection[ZMQRawMessage]",
    ) -> None:
        self._test_receiver: ManualReceiver | None = None
        self._active_calls = 0
        self._delivery: asyncio.Future[Any] | None = None
        self._endpoint = config.endpoint
        self._parsers: dict[int, Parser[ZMQRawMessage, StreamMessage[Any]]] = {}
        self._socket: zmq.asyncio.Socket | None = None
        parser = ZMQParser()
        config.parser = parser.parse_message
        config.decoder = parser.decode_message
        super().__init__(config, specification, calls)

    @property
    def topic(self) -> str:
        return message_topic(self.destination)

    @property
    def destination(self) -> Destination:
        return self._endpoint.destination(self._outer_config.prefix)

    def prepare(self) -> None:
        self._outer_config.configure_endpoint(
            self._endpoint, role="subscriber", prefix=self._outer_config.prefix
        )

    @override
    def _build_fastdepends_model(self) -> None:
        if self._call_decorators or not self._outer_config.fd_config.get_dependent:
            super()._build_fastdepends_model()
            return
        app = self._outer_config.context.get("app")
        self._call_decorators = (app._subscriber_compatibility_wrapper(),)
        try:
            super()._build_fastdepends_model()
        finally:
            self._call_decorators = ()

    @override
    def _get_parser_and_decoder(
        self,
        item_parser: "CustomCallable | None" = None,
        item_decoder: "CustomCallable | None" = None,
    ) -> tuple[
        "Parser[ZMQRawMessage, StreamMessage[Any]]", "Decoder[StreamMessage[Any]]"
    ]:
        parser, decoder = super()._get_parser_and_decoder(item_parser, item_decoder)

        if not isinstance(parser, ParserComposition):
            return parser, decoder

        key = id(parser.custom_func)
        if key not in self._parsers:
            self._parsers[key] = with_zmq_metadata(parser)
        return self._parsers[key], decoder

    @override
    def _make_response_publisher(
        self, message: "StreamMessage[ZMQRawMessage]"
    ) -> Sequence["PublisherProto"]:
        return ()

    @override
    def get_log_context(
        self, message: "StreamMessage[ZMQRawMessage] | None"
    ) -> dict[str, str]:
        return {"topic": self.topic, "message_id": getattr(message, "message_id", "")}

    @override
    def _make_consume_manager(self) -> ConsumeManagerProto:
        return NoOpConsumeManager()

    @override
    async def start(self) -> None:
        if self.running and self._socket is not None:
            if self._active_calls != len(self.calls):
                self.prepare()
                self._build_fastdepends_model()
                self._open_receiver()
            return
        self.prepare()
        if self._outer_config.in_memory:
            self._build_fastdepends_model()
            self._post_start()
            return
        try:
            await super().start()
            self._open_receiver()
            self._post_start()
        except BaseException:
            await self.stop()
            raise

    def _open_receiver(self) -> None:
        connection = self._outer_config.connection
        self._socket = connection.register_subscriber(self.destination, self.stop)
        self._start_listener(connection)
        self._active_calls = len(self.calls)

    def _start_listener(self, connection: "ZMQConnection") -> None:
        if self.calls:
            connection.listen(self.destination, self._deliver)

    @abstractmethod
    async def _deliver(self, frames: list[bytes]) -> None:
        raise NotImplementedError

    async def _dispatch(self, raw: ZMQRawMessage) -> None:
        result = await self._run_delivery(self.consume_dispatcher.dispatch(raw))
        if isinstance(result, Exception) and self.running:
            raise result

    async def _run_delivery(self, call: Awaitable[Any]) -> Any:
        task = self._delivery = asyncio.ensure_future(call)
        try:
            results = await asyncio.gather(task, return_exceptions=True)
            return results[0]
        finally:
            self._delivery = None

    async def _receive(self) -> ZMQRawMessage | None:
        frames = await self._outer_config.connection.receive(self.destination)
        if frames is None:
            return None
        return ZMQRawMessage(frames=frames, topic=self.topic, socket=self._socket)

    @override
    async def stop(self, blocking: bool = True) -> None:
        if (connection := self._outer_config._connection) is not None:
            connection._check_owner()
        await super().stop(blocking)

    @override
    async def _stop_receiving(self) -> None:
        connection = self._outer_config._connection
        if connection is not None and self._socket is not None:
            connection.unlisten(self.destination, self._deliver)

    @override
    async def _close_transport(self) -> None:
        if self._test_receiver is not None:
            self._test_receiver.close()
        connection = self._outer_config._connection
        if self._delivery is not None:
            self._delivery.cancel()
        if connection is not None and self._socket is not None:
            connection.unregister_subscriber(self.destination, self.stop)
            await self._stop_listener(connection)
        self._socket = None

    async def _stop_listener(self, connection: "ZMQConnection") -> None:
        await connection.stop_listener(self.destination)

    def _manual_read(self) -> AbstractContextManager[None]:
        return self._outer_config.connection.manual_read(self.destination)

    @override
    async def get_one(self, *, timeout: float = 5.0) -> ZMQMessage | None:
        assert not self.calls, "get_one() cannot compete with registered handlers"
        if self._test_receiver is not None:
            with self._test_receiver.manual_read():
                return await self._get_one(timeout)
        connection = self._outer_config.connection
        connection._check_open()
        if self._socket is None or self._socket.closed:
            self.prepare()
            self._open_receiver()
        with self._manual_read():
            return await self._get_one(timeout)

    async def _get_one(self, timeout: float) -> ZMQMessage | None:
        receive = (
            self._test_receiver.receive
            if self._test_receiver is not None
            else self._receive
        )
        raw = None
        with anyio.move_on_after(timeout):
            try:
                raw = await receive()
            except zmq.Again:
                return None
        if raw is None:
            return None
        return await self._parse_one(raw)

    async def _parse_one(self, raw: ZMQRawMessage) -> ZMQMessage | None:
        parser, decoder = self._get_parser_and_decoder()
        message = await process_msg(
            msg=raw,
            middlewares=(
                m(raw, context=self._outer_config.context)
                for m in self._broker_middlewares
            ),
            parser=parser,
            decoder=decoder,
        )
        return cast("ZMQMessage | None", message)

    @override
    async def __aiter__(self) -> AsyncIterator[ZMQMessage]:
        assert not self.calls, "Iteration cannot compete with registered handlers"
        while True:
            receiver = self._test_receiver
            message = await self.get_one()
            socket = self._socket
            if message is not None:
                yield message
            elif receiver is None and socket is not None and not socket.closed:
                await asyncio.sleep(0.01)
            if receiver is not None:
                if receiver is not self._test_receiver or receiver.closed:
                    return
            elif self._socket is None or self._socket is not socket:
                return
