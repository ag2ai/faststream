import asyncio
from unittest.mock import AsyncMock

import pytest

from faststream._internal.configs import BrokerConfig
from faststream._internal.endpoint.subscriber.consume_manager import (
    FetchFunc,
    LoopBasedConsumeManager,
    ManualCleanupConsumeManager,
)
from faststream._internal.endpoint.subscriber.exceptions import (
    ConsumeRetryAfterException,
    ConsumeStopException,
)
from faststream._internal.endpoint.subscriber.supervisor import TasksSupervisor


@pytest.mark.asyncio()
class TestLoopBasedConsumeManager:
    async def test_fetches_and_consumes_batch_in_order(self) -> None:
        supervisor = TasksSupervisor(BrokerConfig())
        received: list[int] = []
        done = asyncio.Event()
        calls = 0

        async def fetch() -> tuple[int, ...] | None:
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

    async def test_drain_cancels_in_flight_fetch(self) -> None:
        supervisor = TasksSupervisor(BrokerConfig())
        fetch_started = asyncio.Event()
        consume = AsyncMock()

        async def fetch() -> tuple[int, ...] | None:
            with manager.shutdown_cancel_scope():
                fetch_started.set()
                await asyncio.Event().wait()
            return None

        manager = LoopBasedConsumeManager(
            fetch_funcs=(fetch,),
            consume_func=consume,
            tasks_supervisor=supervisor,
        )
        manager.run_consume_loop()

        try:
            await asyncio.wait_for(fetch_started.wait(), timeout=1.0)
            await asyncio.wait_for(manager.drain(), timeout=1.0)
        finally:
            await supervisor.stop()

        consume.assert_not_awaited()

    async def test_drain_waits_for_in_flight_consume(self) -> None:
        supervisor = TasksSupervisor(BrokerConfig())
        consume_started = asyncio.Event()
        release_consume = asyncio.Event()
        fetch_count = 0

        async def fetch() -> tuple[int, ...] | None:
            nonlocal fetch_count
            fetch_count += 1
            return (fetch_count,)

        async def consume(msg: int) -> None:
            consume_started.set()
            await release_consume.wait()

        manager = LoopBasedConsumeManager(
            fetch_funcs=(fetch,),
            consume_func=consume,
            tasks_supervisor=supervisor,
        )
        manager.run_consume_loop()

        try:
            await asyncio.wait_for(consume_started.wait(), timeout=1.0)
            drain_task = asyncio.create_task(manager.drain())
            await asyncio.sleep(0)
            assert not drain_task.done()

            release_consume.set()
            await asyncio.wait_for(drain_task, timeout=1.0)
        finally:
            await supervisor.stop()

        assert fetch_count == 1

    async def test_retry_after_error_does_not_block_drain(self) -> None:
        supervisor = TasksSupervisor(BrokerConfig())
        failed_once = asyncio.Event()

        async def fetch() -> tuple[int, ...] | None:
            failed_once.set()
            raise ConsumeRetryAfterException(10.0)

        manager = LoopBasedConsumeManager(
            fetch_funcs=(fetch,),
            consume_func=AsyncMock(),
            tasks_supervisor=supervisor,
        )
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
        supervisor = TasksSupervisor(BrokerConfig())
        fetch_calls = 0

        async def fetch() -> tuple[int, ...] | None:
            nonlocal fetch_calls
            fetch_calls += 1
            raise exc_type

        manager = LoopBasedConsumeManager(
            fetch_funcs=(fetch,),
            consume_func=AsyncMock(),
            tasks_supervisor=supervisor,
        )
        manager.run_consume_loop()

        try:
            assert len(supervisor.tasks) == 1
            await asyncio.wait_for(supervisor.tasks[0], timeout=1.0)
            assert len(supervisor.tasks) == 1
            assert fetch_calls == 1
        finally:
            await supervisor.stop()

    async def test_runs_multiple_fetch_funcs_and_drains_all(self) -> None:
        supervisor = TasksSupervisor(BrokerConfig())
        started = [asyncio.Event(), asyncio.Event()]

        def make_fetch(idx: int) -> FetchFunc[int]:
            async def fetch() -> tuple[int, ...] | None:
                with manager.shutdown_cancel_scope():
                    started[idx].set()
                    await asyncio.Event().wait()
                return None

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
