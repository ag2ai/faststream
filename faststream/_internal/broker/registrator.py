from abc import abstractmethod
from collections.abc import Iterable, Sequence
from typing import TYPE_CHECKING, Any, Generic
from weakref import WeakSet

from typing_extensions import TypeVar

from faststream._internal.configs import (
    BrokerConfig,
    BrokerConfigType_co,
    ConfigComposition,
    RouterConfig,
)
from faststream._internal.types import BrokerMiddleware, MsgType

if TYPE_CHECKING:
    from fast_depends.dependencies import Dependant

    from faststream._internal.endpoint.publisher import PublisherUsecase
    from faststream._internal.endpoint.subscriber import SubscriberUsecase
    from faststream.message import StreamMessage


RegistratorT = TypeVar(
    "RegistratorT", bound="Registrator[Any, Any, Any, Any]", default=Any
)
# A router may have its own config while its endpoints use the broker's config.
EndpointConfigT_co = TypeVar(
    "EndpointConfigT_co",
    bound=BrokerConfig[Any],
    default=BrokerConfigType_co,
    covariant=True,
)


class Registrator(
    Generic[MsgType, BrokerConfigType_co, RegistratorT, EndpointConfigT_co]
):
    """Basic class for brokers and routers.

    Contains subscribers & publishers registration logic only.
    """

    def __init__(
        self,
        *,
        config: BrokerConfigType_co,
        routers: Iterable[RegistratorT],
    ) -> None:
        self._parser = config.broker_parser
        self._decoder = config.broker_decoder

        self.config: ConfigComposition[BrokerConfigType_co] = ConfigComposition(config)

        self._subscribers: WeakSet[
            SubscriberUsecase[MsgType, StreamMessage[Any], EndpointConfigT_co]
        ] = WeakSet()
        self._publishers: WeakSet[PublisherUsecase[EndpointConfigT_co]] = WeakSet()
        self.routers: list[RegistratorT] = []

        self.__persistent_subscribers: list[
            SubscriberUsecase[MsgType, StreamMessage[Any], EndpointConfigT_co]
        ] = []
        self.__persistent_publishers: list[PublisherUsecase[EndpointConfigT_co]] = []

        self.__parent: Registrator[MsgType, Any] | None = None

        self.include_routers(*routers)

    @property
    def subscribers(
        self,
    ) -> list["SubscriberUsecase[MsgType, StreamMessage[Any], EndpointConfigT_co]"]:
        return [*self._subscribers, *(sub for r in self.routers for sub in r.subscribers)]

    @property
    def publishers(self) -> list["PublisherUsecase[EndpointConfigT_co]"]:
        return [*self._publishers, *(pub for r in self.routers for pub in r.publishers)]

    def add_middleware(self, middleware: "BrokerMiddleware[Any, Any]") -> None:
        """Append BrokerMiddleware to the end of middlewares list.

        Current middleware will be used as a most inner of the stack.
        """
        self.config.add_middleware(middleware)

    def insert_middleware(self, middleware: "BrokerMiddleware[Any, Any]") -> None:
        """Insert BrokerMiddleware to the start of middlewares list.

        Current middleware will be used as a most outer of the stack.
        """
        self.config.insert_middleware(middleware)

    @abstractmethod
    def subscriber(
        self, *args: Any, **kwargs: Any
    ) -> "SubscriberUsecase[Any, Any, EndpointConfigT_co]":
        """Create and register a subscriber."""
        raise NotImplementedError

    @abstractmethod
    def publisher(
        self, *args: Any, **kwargs: Any
    ) -> "PublisherUsecase[EndpointConfigT_co]":
        """Create and register a publisher."""
        raise NotImplementedError

    def _register_subscriber(
        self,
        subscriber: "SubscriberUsecase[MsgType, StreamMessage[Any], EndpointConfigT_co]",
        *,
        persistent: bool,
    ) -> None:
        self._subscribers.add(subscriber)
        if persistent:
            self.__persistent_subscribers.append(subscriber)

    def _register_publisher(
        self,
        publisher: "PublisherUsecase[EndpointConfigT_co]",
        *,
        persistent: bool,
    ) -> None:
        self._publishers.add(publisher)
        if persistent:
            self.__persistent_publishers.append(publisher)

    def include_router(
        self,
        router: RegistratorT,
        *,
        prefix: str = "",
        dependencies: Sequence["Dependant"] = (),
        middlewares: Sequence["BrokerMiddleware[MsgType]"] = (),
        include_in_schema: bool | None = None,
    ) -> None:
        """Includes a router in the current object."""
        if router.parent is self:
            return
        router.parent = self

        if options_config := RouterConfig(
            prefix=prefix,
            include_in_schema=include_in_schema,
            broker_middlewares=middlewares,
            broker_dependencies=dependencies,
        ):
            router.config.add_config(options_config)

        router.config.add_config(self.config)
        self.routers.append(router)

    @property
    def parent(self) -> "Registrator[MsgType, Any] | None":
        return self.__parent

    @parent.setter
    def parent(self, parent: "Registrator[MsgType, Any]") -> None:
        if self.__parent is not None and parent is not self.__parent:
            self.__parent.routers.remove(self)
            self.config.reset()
        self.__parent = parent

    def include_routers(
        self,
        *routers: RegistratorT,
    ) -> None:
        """Includes routers in the object."""
        for r in routers:
            self.include_router(r)
