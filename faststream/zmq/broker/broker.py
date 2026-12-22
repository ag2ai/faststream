import asyncio
import logging
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import replace
from types import TracebackType
from typing import TYPE_CHECKING, Any, Literal, cast, overload

import anyio
import zmq.asyncio
from fast_depends import Provider, dependency_provider
from typing_extensions import Unpack

from faststream._internal.broker import BrokerUsecase
from faststream._internal.constants import EMPTY
from faststream._internal.context import ContextRepo
from faststream._internal.di import FastDependsConfig
from faststream.response.publish_type import PublishType
from faststream.specification.schema import BrokerSpec
from faststream.zmq.broker.config import ZMQBrokerConfig
from faststream.zmq.broker.logging import make_zmq_logger_state
from faststream.zmq.broker.registrator import ZMQRegistrator
from faststream.zmq.broker.router import (
    PatternRouter,
    PatternRouterOptions,
    PubSubRouter,
    PushPullRouter,
    ReqRepRouter,
    _EndpointRouter,
)
from faststream.zmq.config import (
    EndpointOptions,
    ZMQPattern,
    address_of,
    resolve_aliases,
)
from faststream.zmq.message import ZMQMessage, ZMQRawMessage
from faststream.zmq.parser import validate_metadata
from faststream.zmq.publisher.producer import ZMQProducer
from faststream.zmq.response import ZMQPublishCommand
from faststream.zmq.runtime import ZMQConnection

if TYPE_CHECKING:
    from fast_depends.dependencies import Dependant
    from fast_depends.library.serializer import SerializerProto

    from faststream._internal.basic_types import LoggerProto, SendableMessage
    from faststream._internal.configs import UnderlyingDriverAnnotations
    from faststream._internal.parser import CodecProto
    from faststream._internal.types import BrokerMiddleware, CustomCallable
    from faststream.specification.schema import Tag, TagDict
    from faststream.zmq.publisher.usecase import ZMQPublisher
    from faststream.zmq.subscriber.usecases import ZMQSubscriber


class ZMQBroker(
    ZMQRegistrator, BrokerUsecase[ZMQRawMessage, ZMQConnection, ZMQBrokerConfig]
):
    _supports_try_it_out = False

    def __init__(
        self,
        *,
        endpoint_aliases: Mapping[str, str] | None = None,
        zmq_context: zmq.asyncio.Context | None = None,
        socket_options: Mapping[int, int | bytes] | None = None,
        send_timeout: float = 5.0,
        max_requests: int = 100,
        routers: Iterable[PatternRouter] = (),
        dependencies: Sequence["Dependant"] = (),
        middlewares: Sequence["BrokerMiddleware[Any, Any]"] = (),
        parser: "CustomCallable | None" = None,
        decoder: "CustomCallable | None" = None,
        codec: "CodecProto | None" = None,
        apply_types: bool = True,
        serializer: "SerializerProto | None" = EMPTY,
        provider: Provider | None = None,
        graceful_timeout: float | None = 15.0,
        logger: "LoggerProto | None" = EMPTY,
        log_level: int = logging.INFO,
        description: str | None = None,
        tags: Iterable["Tag | TagDict"] = (),
        underlying_driver_annotations: "UnderlyingDriverAnnotations | None" = None,
    ) -> None:
        if max_requests < 1:
            msg = "max_requests must be positive"
            raise ValueError(msg)
        resolved = resolve_aliases(endpoint_aliases or {})
        config = ZMQBrokerConfig(
            routes=resolved,
            socket_options=socket_options or {},
            max_requests=max_requests,
            broker_middlewares=middlewares,
            broker_parser=parser,
            broker_decoder=decoder,
            broker_codec=codec,
            broker_dependencies=dependencies,
            graceful_timeout=graceful_timeout,
            fd_config=FastDependsConfig(
                use_fastdepends=apply_types,
                serializer=serializer,
                provider=provider or dependency_provider,
                context=ContextRepo(),
            ),
            logger=make_zmq_logger_state(logger=logger, log_level=log_level),
            extra_context={"broker": self},
            underlying_driver_annotations=underlying_driver_annotations or {},
        )
        config.producer = ZMQProducer(config)
        self._zmq_context = zmq_context
        self._pending_requests: list[tuple[str, zmq.MessageTracker]] = []
        self._send_timeout = send_timeout
        super().__init__(
            config=config,
            routers=routers,
            specification=BrokerSpec(
                url=[],
                protocol="zmq",
                protocol_version="1",
                description=description,
                tags=tags,
                security=None,
            ),
        )

    @overload
    def router(
        self,
        endpoint: str,
        /,
        *,
        pattern: Literal[ZMQPattern.PUSH_PULL] = ZMQPattern.PUSH_PULL,
        **options: Unpack[PatternRouterOptions],
    ) -> PushPullRouter: ...

    @overload
    def router(
        self,
        endpoint: str,
        /,
        *,
        pattern: Literal[ZMQPattern.PUB_SUB],
        **options: Unpack[PatternRouterOptions],
    ) -> PubSubRouter: ...

    @overload
    def router(
        self,
        endpoint: str,
        /,
        *,
        pattern: Literal[ZMQPattern.REQ_REP],
        **options: Unpack[PatternRouterOptions],
    ) -> ReqRepRouter: ...

    @overload
    def router(
        self,
        endpoint: str,
        /,
        *,
        pattern: ZMQPattern,
        **options: Unpack[PatternRouterOptions],
    ) -> PatternRouter: ...

    def router(
        self,
        endpoint: str,
        /,
        *,
        pattern: ZMQPattern = ZMQPattern.PUSH_PULL,
        **options: Unpack[PatternRouterOptions],
    ) -> PatternRouter:
        router = _ROUTERS[pattern](endpoint, **options)
        self.include_router(router)
        return router

    def _prepare_routes(self) -> None:
        if self.config.broker_config._connection is None:
            self.config.broker_config.reset_routes()
        for router in self.routers:
            if isinstance(router, _EndpointRouter):
                router.prepare(self.config.broker_config)
        for item in (*self.subscribers, *self.publishers):
            endpoint = cast("ZMQSubscriber | ZMQPublisher", item)
            endpoint.prepare()

    @property
    def specification(self) -> BrokerSpec:
        config = self.config.broker_config
        if config._connection is None:
            self._prepare_routes()
        urls: dict[str, None] = {}
        for item in (*self.subscribers, *self.publishers):
            endpoint = cast("ZMQSubscriber | ZMQPublisher", item)
            if endpoint.specification.include_in_schema:
                urls[config.schema_address(address_of(endpoint.destination))] = None
        return replace(self._specification, url=list(urls))

    @specification.setter
    def specification(self, value: BrokerSpec) -> None:
        self._specification = value

    async def _connect(self) -> ZMQConnection:
        self._prepare_routes()
        connection = ZMQConnection(
            self.config.routes,
            context=self._zmq_context,
            pending_requests=self._pending_requests,
            socket_options=self.config.socket_options,
            send_timeout=self._send_timeout,
            max_requests=self.config.max_requests,
        )
        self.config.broker_config._connection = connection
        return connection

    async def start(self) -> None:
        if self.running:
            return
        self._prepare_routes()
        await self.connect()
        try:
            await super().start()
        except BaseException:
            await self.stop()
            raise

    async def stop(
        self,
        exc_type: type[BaseException] | None = None,
        exc_val: BaseException | None = None,
        exc_tb: TracebackType | None = None,
    ) -> None:
        if self._connection is not None:
            self._connection._check_owner()
        with anyio.CancelScope(shield=True):
            shutdown = asyncio.create_task(self._shutdown(exc_type, exc_val, exc_tb))
            try:
                await asyncio.shield(shutdown)
            except asyncio.CancelledError:
                await shutdown
                raise

    async def _shutdown(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        try:
            await super().stop(exc_type, exc_val, exc_tb)
        finally:
            self.running = False
            connection = self._connection
            self._connection = None
            self.config.broker_config._connection = None
            self.config.broker_config.reset_routes()
            if connection is not None:
                await connection.aclose()

    async def ping(self, timeout: float | None = None) -> bool:
        return self._connection is not None and not self._connection.closed

    async def publish(
        self,
        message: "SendableMessage",
        endpoint: str,
        *,
        topic: str | None = None,
        bind: bool | None = None,
        headers: dict[str, str] | None = None,
        correlation_id: str | None = None,
    ) -> None:
        validate_metadata(headers, correlation_id)
        destination = self.config.configure_endpoint(
            EndpointOptions(
                address=endpoint,
                pattern=ZMQPattern.PUB_SUB if topic is not None else ZMQPattern.PUSH_PULL,
                topic=topic,
                bind=bind,
            ),
            role="publisher",
        )
        await self._basic_publish(
            ZMQPublishCommand(
                message,
                destination=destination,
                headers=headers,
                correlation_id=correlation_id,
                _publish_type=PublishType.PUBLISH,
            ),
            producer=self.config.producer,
        )

    async def request(
        self,
        message: "SendableMessage",
        endpoint: str,
        timeout: float = 5.0,
        *,
        headers: dict[str, str] | None = None,
        correlation_id: str | None = None,
    ) -> ZMQMessage:
        validate_metadata(headers, correlation_id)
        cmd = ZMQPublishCommand(
            message,
            headers=headers,
            correlation_id=correlation_id,
            timeout=timeout,
            _publish_type=PublishType.REQUEST,
        )
        cmd.route = endpoint
        response: ZMQMessage = await self._basic_request(
            cmd, producer=self.config.producer
        )
        return response


_ROUTERS: dict[ZMQPattern, type[PatternRouter]] = {
    ZMQPattern.PUSH_PULL: PushPullRouter,
    ZMQPattern.PUB_SUB: PubSubRouter,
    ZMQPattern.REQ_REP: ReqRepRouter,
}
