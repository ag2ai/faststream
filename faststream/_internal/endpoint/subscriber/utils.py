import asyncio
from collections.abc import Awaitable, Callable, Generator
from contextlib import contextmanager, suppress
from typing import TYPE_CHECKING, Any, Optional, ParamSpec, TypeVar
from weakref import WeakMethod

import anyio
from typing_extensions import Self

if TYPE_CHECKING:
    from types import TracebackType

    from faststream.message import StreamMessage

_P = ParamSpec("_P")
_R = TypeVar("_R")


async def default_filter(msg: "StreamMessage[Any]") -> bool:
    """A function to filter stream messages."""
    return not msg.processed


def weak_method(
    method: Callable[_P, Awaitable[_R]],
) -> Callable[_P, Awaitable[_R]]:
    """Wrap a bound async method with a weakref to avoid reference cycles."""
    method_ref = WeakMethod(method)

    async def wrapper(*args: _P.args, **kwargs: _P.kwargs) -> _R:
        if (bound := method_ref()) is not None:
            return await bound(*args, **kwargs)
        msg = "weakly-referenced object no longer exists"
        raise ReferenceError(msg)

    return wrapper


class MultiLock:
    """A class representing a multi lock.

    This lock can be acquired multiple times.
    `wait_release` method waits for all locks will be released.
    """

    __slots__ = ("queue",)

    def __init__(self) -> None:
        """Initialize a new instance of the class."""
        self.queue: asyncio.Queue[None] = asyncio.Queue()

    def __enter__(self) -> Self:
        """Enter the context."""
        self.acquire()
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: Optional["TracebackType"],
    ) -> None:
        """Exit the context."""
        self.release()

    def acquire(self) -> None:
        """Acquire lock."""
        self.queue.put_nowait(None)

    def release(self) -> None:
        """Release lock."""
        with suppress(asyncio.QueueEmpty, ValueError):
            self.queue.get_nowait()
            self.queue.task_done()

    @property
    def qsize(self) -> int:
        """The size of the queue."""
        return self.queue.qsize()

    @property
    def empty(self) -> bool:
        """Whether the queue is empty."""
        return self.queue.empty()

    async def wait_release(self, timeout: float | None = None) -> None:
        """Wait for the queue to be released.

        Using for graceful shutdown.
        """
        with anyio.move_on_after(timeout):
            await self.queue.join()


class MultiCancelScope:
    """Cancels all active scopes — and any entered later — when `cancel()` is called."""

    __slots__ = ("cancelled", "scopes")

    def __init__(self) -> None:
        self.scopes: set[anyio.CancelScope] = set()
        self.cancelled: bool = False

    @contextmanager
    def __call__(self) -> Generator[anyio.CancelScope, None, None]:
        with anyio.CancelScope() as scope:
            if self.cancelled:
                scope.cancel()
            self.scopes.add(scope)
            try:
                yield scope
            finally:
                self.scopes.discard(scope)

    def cancel(self) -> None:
        self.cancelled = True
        for scope in self.scopes:
            scope.cancel()
