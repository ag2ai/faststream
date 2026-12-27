from collections.abc import Callable
from typing import Any, Generic

from faststream._internal.configs import BrokerConfigType_co
from faststream._internal.types import P_HandlerParams, T_HandlerReturn

from .call_wrapper import (
    HandlerCallWrapper,
    ensure_call_wrapper,
)


class Endpoint(Generic[BrokerConfigType_co]):
    # Subscribers and publishers keep a `__dict__`: users patch their methods on the
    # instance in tests (`patch.object(publisher, "publish")`), and there are only a
    # few per application. `Registrator` holds them in a WeakSet, hence `__weakref__`.
    __slots__ = ("__dict__", "__weakref__", "_outer_config")

    # A broker's subscriber and publisher classes override it with a subclass
    # whose Call assertions take the broker's own fields
    _call_wrapper_class: type[HandlerCallWrapper[..., Any]] = HandlerCallWrapper

    def __init__(self, config: BrokerConfigType_co) -> None:
        self._outer_config = config

    def __call__(
        self,
        func: Callable[P_HandlerParams, T_HandlerReturn],
    ) -> HandlerCallWrapper[P_HandlerParams, T_HandlerReturn]:
        handler: HandlerCallWrapper[P_HandlerParams, T_HandlerReturn] = (
            ensure_call_wrapper(func, self._outer_config, self._call_wrapper_class)
        )
        return handler
