import asyncio
from typing import TYPE_CHECKING

import anyio

from faststream.exceptions import IncorrectState

if TYPE_CHECKING:
    from types import TracebackType
    from typing import Any


class OperationTracker:
    """Drain publishes and requests before closing their channels."""

    __slots__ = ("__active", "__idle")

    def __init__(self) -> None:
        self.__active: dict[asyncio.Task[Any], int] = {}
        self.__idle: asyncio.Event | None = None

    def start(self) -> None:
        self.__idle = None

    def __enter__(self) -> None:
        if self.__idle is not None:
            msg = "RabbitBroker is stopping."
            raise IncorrectState(msg)
        task = asyncio.current_task()
        assert task is not None
        self.__active[task] = self.__active.get(task, 0) + 1

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: "TracebackType | None",
    ) -> None:
        task = asyncio.current_task()
        assert task is not None
        if self.__active[task] == 1:
            del self.__active[task]
        else:
            self.__active[task] -= 1
        if self.__idle is not None:
            if not self.__active:
                self.__idle.set()
            if isinstance(exc_val, asyncio.CancelledError) and exc_val.args == (self,):
                msg = "RabbitBroker stopped before the operation completed."
                raise IncorrectState(msg) from exc_val

    async def drain(self, timeout: float | None) -> None:
        self.__idle = asyncio.Event()
        if self.__active:
            with anyio.move_on_after(timeout):
                await self.__idle.wait()
            if self.__active:
                for task in self.__active:
                    _ = task.cancel(self)
                # A stalled provider must not block shutdown indefinitely.
                with anyio.move_on_after(1):
                    await self.__idle.wait()
