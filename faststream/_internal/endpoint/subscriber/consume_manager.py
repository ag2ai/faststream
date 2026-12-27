import asyncio
from collections.abc import Awaitable, Callable, Sequence
from typing import Any, Generic, Protocol, TypeAlias

import anyio
from typing_extensions import override

from faststream._internal.types import MsgType

from .exceptions import ConsumeRetryAfterException, ConsumeStopException
from .supervisor import TasksSupervisor
from .utils import MultiCancelScope, MultiLock

FetchFunc: TypeAlias = Callable[[], Awaitable[Sequence[MsgType]]]


class ConsumeManagerProto(Protocol):
    __slots__ = ()

    def run_consume_loop(self) -> None:
        """Start consuming messages."""
        ...

    async def drain(self) -> None:
        """Stop receiving new messages and wait for in-flight work to finish."""
        ...

    def stop(self) -> None:  # ruff: ignore[no-self-use]
        """Forced stop reading new messages."""
        return


class LoopBasedConsumeManager(ConsumeManagerProto, Generic[MsgType]):
    __slots__ = (
        "consume_func",
        "consume_lock",
        "fetch_funcs",
        "restart_on_failure",
        "running",
        "shutdown_cancel_scope",
        "tasks_supervisor",
    )

    def __init__(
        self,
        fetch_funcs: tuple[FetchFunc[MsgType], ...],
        consume_func: Callable[[MsgType], Awaitable[Any]],
        tasks_supervisor: TasksSupervisor,
        restart_on_failure: bool = True,
    ) -> None:
        self.fetch_funcs = fetch_funcs
        self.consume_func = consume_func
        self.tasks_supervisor = tasks_supervisor
        self.restart_on_failure = restart_on_failure
        self.shutdown_cancel_scope = MultiCancelScope()
        self.consume_lock = MultiLock()
        self.running = False

    @override
    def run_consume_loop(self) -> None:
        self.running = True
        for fetch_func in self.fetch_funcs:
            self.tasks_supervisor.add_task(
                self._consume_loop,
                (fetch_func,),
                restart_on_failure=self.restart_on_failure,
            )

    async def _consume_loop(self, fetch_func: FetchFunc[MsgType]) -> None:
        while self.running:
            backoff = 0.0
            with self.consume_lock:
                try:
                    for msg in await fetch_func():
                        await self.consume_func(msg)
                except ConsumeRetryAfterException as e:
                    backoff = e.delay
                except (ConsumeStopException, ReferenceError):
                    return
            if backoff:
                await asyncio.sleep(backoff)

    @override
    def stop(self) -> None:
        self.running = False
        self.shutdown_cancel_scope.cancel()

    @override
    async def drain(self) -> None:
        self.stop()
        await self.consume_lock.wait_release()


class WorkerPoolConsumeManager(ConsumeManagerProto, Generic[MsgType]):
    """Concurrent processing with sequential fetching."""

    __slots__ = (
        "consume_func",
        "fetch_func",
        "limiter",
        "restart_on_failure",
        "running",
        "shutdown_cancel_scope",
        "tasks_supervisor",
        "worker_count",
    )

    def __init__(
        self,
        fetch_func: Callable[[], Awaitable[MsgType | None]],
        consume_func: Callable[[MsgType], Awaitable[Any]],
        tasks_supervisor: TasksSupervisor,
        worker_count: int,
        restart_on_failure: bool = True,
    ) -> None:
        self.fetch_func = fetch_func
        self.consume_func = consume_func
        self.tasks_supervisor = tasks_supervisor
        self.worker_count = worker_count
        self.restart_on_failure = restart_on_failure
        self.shutdown_cancel_scope = MultiCancelScope()
        self.running = False
        self.limiter = asyncio.Semaphore(self.worker_count)

    @override
    def run_consume_loop(self) -> None:
        self.running = True
        self.tasks_supervisor.add_task(
            self._consume_loop,
            restart_on_failure=self.restart_on_failure,
        )

    async def _consume_loop(self) -> None:
        async with anyio.create_task_group() as tg:
            while self.running:
                backoff = 0.0
                try:
                    await self.limiter.acquire()
                    dispatched = False
                    try:
                        if not self.running:
                            break
                        if (msg := await self.fetch_func()) is not None:
                            _ = tg.start_soon(self._consume, msg)
                            dispatched = True
                    finally:
                        if not dispatched:
                            self.limiter.release()
                except ConsumeRetryAfterException as e:
                    backoff = e.delay
                except (ConsumeStopException, ReferenceError):
                    return
                if backoff:
                    await asyncio.sleep(backoff)

    async def _consume(self, msg: MsgType) -> None:
        try:
            await self.consume_func(msg)
        finally:
            self.limiter.release()

    @override
    def stop(self) -> None:
        self.running = False
        self.shutdown_cancel_scope.cancel()

    @override
    async def drain(self) -> None:
        if self.running:
            self.stop()
            await asyncio.gather(*[
                self.limiter.acquire() for _ in range(self.worker_count)
            ])


class NoOpConsumeManager(ConsumeManagerProto):
    __slots__ = ()

    @override
    def run_consume_loop(self) -> None:
        pass

    @override
    async def drain(self) -> None:
        pass


class ManualCleanupConsumeManager(ConsumeManagerProto):
    """Runs `on_shutdown` once on `drain()`."""

    __slots__ = ("_started", "on_shutdown")

    def __init__(self, on_shutdown: Callable[[], Awaitable[Any]]) -> None:
        self.on_shutdown = on_shutdown
        self._started = False

    @override
    def run_consume_loop(self) -> None:
        self._started = True

    @override
    async def drain(self) -> None:
        if self._started:
            self._started = False
            await self.on_shutdown()
