import asyncio
from typing import Any
from unittest.mock import AsyncMock, patch

import pytest
from nats.errors import ConnectionClosedError, TimeoutError
from nats.js.errors import ServiceUnavailableError

from faststream._internal.endpoint.subscriber.dispatcher import DirectDispatcher
from faststream.nats import JStream, NatsBroker, PullSub
from faststream.nats.subscriber.usecases import ConcurrentPullStreamSubscriber


class _FakeSubscription:
    def __init__(self, messages: int = 2) -> None:
        self.messages = messages
        self.fetch_requests: list[int] = []
        self.next_fetch_started = asyncio.Event()

    async def fetch(
        self,
        *,
        batch: int,
        timeout: float | None,
        min_pending: int | None = None,
        min_ack_pending: int | None = None,
    ) -> list[object]:
        self.fetch_requests.append(batch)
        if len(self.fetch_requests) <= self.messages:
            return [object()]

        self.next_fetch_started.set()
        await asyncio.Event().wait()
        return []

    async def unsubscribe(self) -> None:
        pass


def _create_concurrent_pull_subscriber(
    *,
    batch_size: int = 5,
    max_workers: int = 2,
) -> ConcurrentPullStreamSubscriber:
    broker = NatsBroker()
    subscriber = broker.subscriber(
        "test",
        stream=JStream("test"),
        pull_sub=PullSub(batch_size=batch_size),
        max_workers=max_workers,
    )
    assert isinstance(subscriber, ConcurrentPullStreamSubscriber)
    return subscriber


@pytest.mark.asyncio()
@pytest.mark.nats()
class TestConcurrentPullStreamSubscriber:
    @pytest.mark.parametrize(
        ("batch_size", "max_workers"),
        (
            pytest.param(5, 2, id="batch-larger-than-workers"),
            pytest.param(1, 3, id="batch-smaller-than-workers"),
        ),
    )
    async def test_pull_waits_for_worker_capacity(
        self,
        batch_size: int,
        max_workers: int,
    ) -> None:
        """Fixes https://github.com/ag2ai/faststream/issues/2563."""
        subscriber = _create_concurrent_pull_subscriber(
            batch_size=batch_size,
            max_workers=max_workers,
        )
        subscription: Any = _FakeSubscription(messages=max_workers)
        subscriber.subscription = subscription

        handlers_started = 0
        all_handlers_started = asyncio.Event()
        release_handler = asyncio.Semaphore(0)

        async def consume(message: object) -> None:
            nonlocal handlers_started
            handlers_started += 1
            if handlers_started == max_workers:
                all_handlers_started.set()
            await release_handler.acquire()

        assert isinstance(subscriber.consume_dispatcher, DirectDispatcher)
        subscriber.consume_dispatcher.consume_func = consume
        subscriber._post_start()
        subscriber.consume_manager.run_consume_loop()

        try:
            await asyncio.wait_for(all_handlers_started.wait(), timeout=1.0)
            assert subscription.fetch_requests == [1] * max_workers

            release_handler.release()
            await asyncio.wait_for(subscription.next_fetch_started.wait(), timeout=1.0)
            assert subscription.fetch_requests == [1] * (max_workers + 1)
        finally:
            for _ in range(max_workers):
                release_handler.release()
            await asyncio.wait_for(subscriber.stop(), timeout=1.0)

    async def test_continues_after_timeout(self) -> None:
        """Fixes https://github.com/ag2ai/faststream/issues/2563."""
        subscriber = _create_concurrent_pull_subscriber(max_workers=2)
        second_fetch_started = asyncio.Event()
        fetch_requests: list[int] = []

        class _TimeoutOnceSubscription:
            async def fetch(
                self,
                *,
                batch: int,
                timeout: float | None,
                min_pending: int | None = None,
                min_ack_pending: int | None = None,
            ) -> list[object]:
                fetch_requests.append(batch)
                if len(fetch_requests) == 1:
                    raise TimeoutError
                second_fetch_started.set()
                await asyncio.Event().wait()
                return []

            async def unsubscribe(self) -> None:
                pass

        subscription: Any = _TimeoutOnceSubscription()
        subscriber.subscription = subscription
        subscriber._post_start()
        subscriber.consume_manager.run_consume_loop()

        try:
            await asyncio.wait_for(second_fetch_started.wait(), timeout=1.0)
            assert fetch_requests == [1, 1]
        finally:
            await asyncio.wait_for(subscriber.stop(), timeout=1.0)

    async def test_backs_off_after_service_unavailable(self) -> None:
        subscriber = _create_concurrent_pull_subscriber(max_workers=2)
        retried_after_backoff = asyncio.Event()
        fetch_requests: list[int] = []

        class _UnavailableSubscription:
            async def fetch(
                self,
                *,
                batch: int,
                timeout: float | None,
                min_pending: int | None = None,
                min_ack_pending: int | None = None,
            ) -> list[object]:
                fetch_requests.append(batch)
                if len(fetch_requests) <= 2:
                    raise ServiceUnavailableError
                retried_after_backoff.set()
                await asyncio.Event().wait()
                return []

            async def unsubscribe(self) -> None:
                pass

        subscription: Any = _UnavailableSubscription()
        subscriber.subscription = subscription
        subscriber._post_start()

        with patch(
            "faststream._internal.endpoint.subscriber.consume_manager.asyncio.sleep",
            new_callable=AsyncMock,
        ) as sleep_mock:
            subscriber.consume_manager.run_consume_loop()
            try:
                await asyncio.wait_for(retried_after_backoff.wait(), timeout=1.0)
                assert fetch_requests == [1, 1, 1]
                sleep_mock.assert_awaited_with(5)
            finally:
                await asyncio.wait_for(subscriber.stop(), timeout=1.0)

    async def test_stops_cleanly_on_connection_closed(self) -> None:
        subscriber = _create_concurrent_pull_subscriber(max_workers=2)
        fetch_requests: list[int] = []

        class _ClosedSubscription:
            async def fetch(
                self,
                *,
                batch: int,
                timeout: float | None,
                min_pending: int | None = None,
                min_ack_pending: int | None = None,
            ) -> list[object]:
                fetch_requests.append(batch)
                raise ConnectionClosedError

            async def unsubscribe(self) -> None:
                pass

        subscription: Any = _ClosedSubscription()
        subscriber.subscription = subscription
        subscriber._post_start()
        subscriber.consume_manager.run_consume_loop()

        try:
            await asyncio.wait_for(
                asyncio.gather(*subscriber.tasks_supervisor.tasks),
                timeout=1.0,
            )
            assert fetch_requests == [1, 1]
        finally:
            await asyncio.wait_for(subscriber.stop(), timeout=1.0)
