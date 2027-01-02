from collections.abc import Iterable, Mapping, Sequence
from enum import Enum
from typing import TYPE_CHECKING, Any, Optional, cast
from weakref import WeakSet

import zmq.asyncio
from fastapi.datastructures import Default
from typing_extensions import override

from faststream._internal.broker import BrokerRouter
from faststream._internal.configs import RouterConfig
from faststream._internal.context import ContextRepo
from faststream._internal.fastapi.router import StreamRouter
from faststream.exceptions import SetupError
from faststream.zmq.broker.broker import ZMQBroker
from faststream.zmq.message import ZMQRawMessage

if TYPE_CHECKING:
    from fastapi import params
    from fastapi.types import IncEx
    from starlette.types import Lifespan

    from faststream._internal.parser import CodecProto
    from faststream._internal.types import BrokerMiddleware, CustomCallable
    from faststream.specification.base import SpecificationFactory
    from faststream.zmq.publisher.usecase import ZMQPublisher
    from faststream.zmq.subscriber.usecases import ZMQSubscriber


class ZMQRouter(StreamRouter[ZMQRawMessage]):
    broker_class = ZMQBroker
    broker: ZMQBroker

    def __init__(
        self,
        *,
        endpoint_aliases: Mapping[str, str] | None = None,
        zmq_context: zmq.asyncio.Context | None = None,
        context: ContextRepo | None = None,
        socket_options: Mapping[int, int | bytes] | None = None,
        send_timeout: float = 5.0,
        max_requests: int = 100,
        middlewares: Sequence["BrokerMiddleware[Any, Any]"] = (),
        parser: "CustomCallable | None" = None,
        decoder: "CustomCallable | None" = None,
        codec: "CodecProto | None" = None,
        graceful_timeout: float | None = 15.0,
        prefix: str = "",
        tags: list[str | Enum] | None = None,
        dependencies: Sequence["params.Depends"] | None = None,
        lifespan: "Lifespan[Any] | None" = None,
        schema_url: str | None = "/asyncapi",
        specification: "SpecificationFactory | None" = None,
        setup_state: bool = True,
        include_in_schema: bool = True,
        **fastapi_options: Any,
    ) -> None:
        super().__init__(
            endpoint_aliases=endpoint_aliases,
            zmq_context=zmq_context,
            context=context,
            socket_options=socket_options,
            send_timeout=send_timeout,
            max_requests=max_requests,
            middlewares=middlewares,
            parser=parser,
            decoder=decoder,
            codec=codec,
            graceful_timeout=graceful_timeout,
            prefix=prefix,
            tags=tags,
            dependencies=dependencies,
            lifespan=lifespan,
            schema_url=schema_url,
            specification=specification,
            setup_state=setup_state,
            include_in_schema=include_in_schema,
            **fastapi_options,
        )
        self._included_routers: WeakSet[BrokerRouter[ZMQRawMessage, Any]] = WeakSet()

    @override
    def include_router(
        self,
        router: "StreamRouter[ZMQRawMessage] | BrokerRouter[ZMQRawMessage, Any]",
        *,
        dependencies: Sequence["params.Depends"] | None = None,
        **kwargs: Any,
    ) -> None:
        if not isinstance(router, BrokerRouter):
            super().include_router(router, dependencies=dependencies, **kwargs)
            return
        if router.parent is self.broker and router in self._included_routers:
            if dependencies:
                msg = "Declare dependencies when first including the router in FastAPI"
                raise SetupError(msg)
            return
        if any(sub.running for sub in router.subscribers):
            msg = "Include routers in FastAPI before starting their subscribers"
            raise SetupError(msg)
        if router.parent is self.broker and dependencies:
            parent, *configs = router.config.configs
            router.config.configs = (
                parent,
                RouterConfig(broker_dependencies=cast("Any", dependencies)),
                *configs,
            )
        else:
            self.broker.include_router(router, dependencies=dependencies or ())
        self._included_routers.add(router)

    @override
    def subscriber(
        self,
        endpoint: str,
        *,
        bind: bool | None = None,
        no_reply: bool = False,
        max_workers: int = 1,
        dependencies: Iterable["params.Depends"] = (),
        parser: Optional["CustomCallable"] = None,
        decoder: Optional["CustomCallable"] = None,
        codec: Optional["CodecProto"] = None,
        persistent: bool = True,
        title: str | None = None,
        description: str | None = None,
        include_in_schema: bool = True,
        response_model: Any = Default(None),
        response_model_include: Optional["IncEx"] = None,
        response_model_exclude: Optional["IncEx"] = None,
        response_model_by_alias: bool = True,
        response_model_exclude_unset: bool = False,
        response_model_exclude_defaults: bool = False,
        response_model_exclude_none: bool = False,
    ) -> "ZMQSubscriber":
        return cast(
            "ZMQSubscriber",
            super().subscriber(
                endpoint,
                bind=bind,
                no_reply=no_reply,
                max_workers=max_workers,
                dependencies=dependencies,
                parser=parser,
                decoder=decoder,
                codec=codec,
                persistent=persistent,
                title=title,
                description=description,
                include_in_schema=include_in_schema,
                response_model=response_model,
                response_model_include=response_model_include,
                response_model_exclude=response_model_exclude,
                response_model_by_alias=response_model_by_alias,
                response_model_exclude_unset=response_model_exclude_unset,
                response_model_exclude_defaults=response_model_exclude_defaults,
                response_model_exclude_none=response_model_exclude_none,
            ),
        )

    @override
    def publisher(
        self,
        endpoint: str,
        *,
        bind: bool | None = None,
        headers: dict[str, str] | None = None,
        persistent: bool = True,
        title: str | None = None,
        description: str | None = None,
        schema: Any | None = None,
        include_in_schema: bool = True,
    ) -> "ZMQPublisher":
        return self.broker.publisher(
            endpoint,
            bind=bind,
            headers=headers,
            persistent=persistent,
            title=title,
            description=description,
            schema=schema,
            include_in_schema=include_in_schema,
        )
