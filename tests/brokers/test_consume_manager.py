import asyncio
from abc import ABC, abstractmethod
from collections.abc import Awaitable, Callable
from typing import Any
from unittest.mock import AsyncMock

import pytest

from faststream._internal.configs import RouterConfig
from faststream._internal.endpoint.subscriber.consume_manager import (
    FetchFunc,
    LoopBasedConsumeManager,
    ManualCleanupConsumeManager,
    WorkerPoolConsumeManager,
)
from faststream._internal.endpoint.subscriber.exceptions import (
    ConsumeRetryAfterException,
    ConsumeStopException,
)
from faststream._internal.endpoint.subscriber.supervisor import TasksSupervisor

_LoopManager = LoopBasedConsumeManager[int] | WorkerPoolConsumeManager[int]


class _BaseConsumeManagerTestcase(ABC):
    worker_count: int = 1

    @abstractmethod
    def make_manager(
        self,
        fetch_item: Callable[[], Awaitable[int | None]],
        consume: Callable[[int], Awaitable[Any]],
        supervisor: TasksSupervisor,
    ) -> _LoopManager: ...

    async def test_drain_cancels_in_flight_fetch(self) -> None:
        supervisor = TasksSupervisor(RouterConfig())
        fetch_started = asyncio.Event()
        consume = AsyncMock()

        async def fetch() -> int | None:
            with manager.shutdown_cancel_scope():
                fetch_started.set()
                await asyncio.Event().wait()
            return None

        manager = self.make_manager(fetch, consume, supervisor)
        manager.run_consume_loop()

        try:
            await asyncio.wait_for(fetch_started.wait(), timeout=1.0)
            await asyncio.wait_for(manager.drain(), timeout=1.0)
        finally:
            await supervisor.stop()

        consume.assert_not_awaited()

    async def test_drain_waits_for_in_flight_consume(self) -> None:
        supervisor = TasksSupervisor(RouterConfig())
        all_started = asyncio.Event()
        release_consume = asyncio.Event()
        started_count = 0
        fetch_count = 0

        async def fetch() -> int | None:
            nonlocal fetch_count
            fetch_count += 1
            return fetch_count

        async def consume(msg: int) -> None:
            nonlocal started_count
            started_count += 1
            if started_count == self.worker_count:
                all_started.set()
            await release_consume.wait()

        manager = self.make_manager(fetch, consume, supervisor)
        manager.run_consume_loop()

        try:
            await asyncio.wait_for(all_started.wait(), timeout=1.0)
            drain_task = asyncio.create_task(manager.drain())
            await asyncio.sleep(0)
            assert not drain_task.done()

            release_consume.set()
            await asyncio.wait_for(drain_task, timeout=1.0)
        finally:
            release_consume.set()
            await supervisor.stop()

        assert fetch_count == self.worker_count

    async def test_retry_after_error_does_not_block_drain(self) -> None:
        supervisor = TasksSupervisor(RouterConfig())
        failed_once = asyncio.Event()

        async def fetch() -> int | None:
            failed_once.set()
            raise ConsumeRetryAfterException(10.0)

        manager = self.make_manager(fetch, AsyncMock(), supervisor)
        manager.run_consume_loop()

        try:
            await asyncio.wait_for(failed_once.wait(), timeout=1.0)
            await asyncio.wait_for(manager.drain(), timeout=1.0)
        finally:
            await supervisor.stop()

    @pytest.mark.parametrize(
        "exc_type",
        (
            pytest.param(ConsumeStopException, id="consume-stop-error"),
            pytest.param(ReferenceError, id="reference-error"),
        ),
    )
    async def test_exits_cleanly_on_stop_exceptions(
        self,
        exc_type: type[Exception],
    ) -> None:
        supervisor = TasksSupervisor(RouterConfig())
        fetch_calls = 0

        async def fetch() -> int | None:
            nonlocal fetch_calls
            fetch_calls += 1
            raise exc_type

        manager = self.make_manager(fetch, AsyncMock(), supervisor)
        manager.run_consume_loop()

        try:
            assert len(supervisor.tasks) == 1
            await asyncio.wait_for(supervisor.tasks[0], timeout=1.0)
            assert len(supervisor.tasks) == 1
            assert fetch_calls == 1
        finally:
            await supervisor.stop()


@pytest.mark.asyncio()
class TestLoopBasedConsumeManager(_BaseConsumeManagerTestcase):
    def make_manager(
        self,
        fetch_item: Callable[[], Awaitable[int | None]],
        consume: Callable[[int], Awaitable[Any]],
        supervisor: TasksSupervisor,
    ) -> LoopBasedConsumeManager[int]:
        async def fetch() -> tuple[int, ...]:
            item = await fetch_item()
            return () if item is None else (item,)

        return LoopBasedConsumeManager(
            fetch_funcs=(fetch,),
            consume_func=consume,
            tasks_supervisor=supervisor,
        )

    async def test_fetches_and_consumes_batch_in_order(self) -> None:
        supervisor = TasksSupervisor(RouterConfig())
        received: list[int] = []
        done = asyncio.Event()
        calls = 0

        async def fetch() -> tuple[int, ...]:
            nonlocal calls
            calls += 1
            if calls == 1:
                return (1, 2, 3)
            done.set()
            raise ConsumeStopException

        async def consume(msg: int) -> None:
            received.append(msg)

        manager = LoopBasedConsumeManager(
            fetch_funcs=(fetch,),
            consume_func=consume,
            tasks_supervisor=supervisor,
        )
        manager.run_consume_loop()

        try:
            await asyncio.wait_for(done.wait(), timeout=1.0)
            await asyncio.wait_for(manager.drain(), timeout=1.0)
        finally:
            await supervisor.stop()

        assert received == [1, 2, 3]

    async def test_runs_multiple_fetch_funcs_and_drains_all(self) -> None:
        supervisor = TasksSupervisor(RouterConfig())
        started = [asyncio.Event(), asyncio.Event()]

        def make_fetch(idx: int) -> FetchFunc[int]:
            async def fetch() -> tuple[int, ...]:
                with manager.shutdown_cancel_scope():
                    started[idx].set()
                    await asyncio.Event().wait()
                return ()

            return fetch

        manager: LoopBasedConsumeManager[int] = LoopBasedConsumeManager(
            fetch_funcs=(make_fetch(0), make_fetch(1)),
            consume_func=AsyncMock(),
            tasks_supervisor=supervisor,
        )
        manager.run_consume_loop()

        try:
            await asyncio.wait_for(
                asyncio.gather(*(e.wait() for e in started)),
                timeout=1.0,
            )
            await asyncio.wait_for(manager.drain(), timeout=1.0)
        finally:
            await supervisor.stop()


@pytest.mark.asyncio()
class TestWorkerPoolConsumeManager(_BaseConsumeManagerTestcase):
    worker_count = 2

    def make_manager(
        self,
        fetch_item: Callable[[], Awaitable[int | None]],
        consume: Callable[[int], Awaitable[Any]],
        supervisor: TasksSupervisor,
    ) -> WorkerPoolConsumeManager[int]:
        return WorkerPoolConsumeManager(
            fetch_func=fetch_item,
            consume_func=consume,
            tasks_supervisor=supervisor,
            worker_count=self.worker_count,
        )

    async def test_respects_worker_capacity(self) -> None:
        """Fixes https://github.com/ag2ai/faststream/issues/2563."""
        supervisor = TasksSupervisor(RouterConfig())
        fetch_calls = 0
        next_fetch_started = asyncio.Event()
        all_started = asyncio.Event()
        started_count = 0
        release_worker = asyncio.Semaphore(0)

        async def fetch() -> int | None:
            nonlocal fetch_calls
            fetch_calls += 1
            if fetch_calls <= self.worker_count:
                return fetch_calls
            with manager.shutdown_cancel_scope():
                next_fetch_started.set()
                await asyncio.Event().wait()
            return None

        async def consume(msg: int) -> None:
            nonlocal started_count
            started_count += 1
            if started_count == self.worker_count:
                all_started.set()
            await release_worker.acquire()

        manager = self.make_manager(fetch, consume, supervisor)
        manager.run_consume_loop()

        try:
            await asyncio.wait_for(all_started.wait(), timeout=1.0)
            assert fetch_calls == self.worker_count

            release_worker.release()
            await asyncio.wait_for(next_fetch_started.wait(), timeout=1.0)
            assert fetch_calls == self.worker_count + 1
        finally:
            for _ in range(self.worker_count):
                release_worker.release()
            await asyncio.wait_for(manager.drain(), timeout=1.0)
            await supervisor.stop()

    @pytest.mark.parametrize(
        "outcome",
        (
            pytest.param(None, id="empty-fetch"),
            pytest.param(ConsumeRetryAfterException(0.0), id="retry-after-error"),
        ),
    )
    async def test_releases_capacity_on_empty_or_retry(
        self,
        outcome: Exception | None,
    ) -> None:
        supervisor = TasksSupervisor(RouterConfig())
        fetch_calls = 0
        delivered = asyncio.Event()
        received: list[int] = []

        async def fetch() -> int | None:
            nonlocal fetch_calls
            fetch_calls += 1
            if fetch_calls <= self.worker_count:
                if isinstance(outcome, Exception):
                    raise outcome
                return None
            if fetch_calls == self.worker_count + 1:
                return 42
            raise ConsumeStopException

        async def consume(msg: int) -> None:
            received.append(msg)
            delivered.set()

        manager = self.make_manager(fetch, consume, supervisor)
        manager.run_consume_loop()

        try:
            await asyncio.wait_for(delivered.wait(), timeout=1.0)
            await asyncio.wait_for(manager.drain(), timeout=1.0)
        finally:
            await supervisor.stop()

        assert received == [42]


@pytest.mark.asyncio()
class TestManualCleanupConsumeManager:
    async def test_runs_on_shutdown_once_after_start(self) -> None:
        on_shutdown = AsyncMock()
        manager = ManualCleanupConsumeManager(on_shutdown)

        manager.run_consume_loop()
        await manager.drain()
        await manager.drain()

        on_shutdown.assert_awaited_once()

    async def test_skips_on_shutdown_when_not_started(self) -> None:
        on_shutdown = AsyncMock()
        manager = ManualCleanupConsumeManager(on_shutdown)

        await manager.drain()

        on_shutdown.assert_not_awaited()
