from abc import abstractmethod
from collections.abc import AsyncGenerator
from contextlib import AbstractAsyncContextManager, AsyncExitStack, asynccontextmanager
from typing import Any, Generic, overload

from typing_extensions import TypeVar

from faststream._internal.broker import BrokerUsecase
from faststream.message import StreamMessage

_BrokerT = TypeVar(
    "_BrokerT",
    bound=BrokerUsecase[Any, Any, Any],
    default=BrokerUsecase[Any, Any, Any],
)


class BaseTestcaseConfig(Generic[_BrokerT]):
    timeout: float = 3.0
    # Default channel/list/core subscribers that force MANUAL ack have no
    # AcknowledgementMiddleware, so cancel cannot hit the shared ack skip path.
    supports_cancel_ack_skip: bool = True

    @abstractmethod
    def get_broker(
        self,
        apply_types: bool = False,
        **kwargs: Any,
    ) -> _BrokerT:
        raise NotImplementedError

    @overload
    def patch_broker(
        self,
        brokers: _BrokerT,
        **kwargs: Any,
    ) -> AbstractAsyncContextManager[_BrokerT]: ...

    @overload
    def patch_broker(
        self,
        *brokers: _BrokerT,
        **kwargs: Any,
    ) -> AbstractAsyncContextManager[tuple[_BrokerT, ...]]: ...

    def patch_broker(
        self,
        *brokers: _BrokerT,
        **kwargs: Any,
    ) -> Any:
        if len(brokers) == 1:
            return brokers[0]

        @asynccontextmanager
        async def enter_broker() -> AsyncGenerator[tuple[Any, ...], None]:
            started_brokers: list[Any] = []

            async with AsyncExitStack() as stack:
                for br in brokers:
                    started_brokers.append(await stack.enter_async_context(br))  # ruff: ignore[manual-list-comprehension]

                yield tuple(started_brokers)

        return enter_broker()

    @staticmethod
    def is_json_message(message: StreamMessage[Any]) -> bool:
        return message.content_type == "application/json"

    def get_subscriber_params(
        self,
        *args: Any,
        **kwargs: Any,
    ) -> tuple[
        tuple[Any, ...],
        dict[str, Any],
    ]:
        return args, kwargs

    def get_cancel_ack_subscriber_kwargs(self, queue: str) -> dict[str, Any]:
        """Extra subscriber kwargs for cancel acknowledgement-skip consume tests."""
        return {}

    @abstractmethod
    def get_router(self, **kwargs: Any) -> Any:
        raise NotImplementedError
