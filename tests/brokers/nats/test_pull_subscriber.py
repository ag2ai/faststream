from typing import Any
from unittest.mock import AsyncMock

import pytest
from nats.errors import ConnectionClosedError, TimeoutError
from nats.js.errors import ServiceUnavailableError

from faststream._internal.endpoint.subscriber.consume_manager import (
    WorkerPoolConsumeManager,
)
from faststream._internal.endpoint.subscriber.dispatcher import DirectDispatcher
from faststream._internal.endpoint.subscriber.exceptions import (
    ConsumeRetryAfterException,
    ConsumeStopException,
)
from faststream.nats import JStream, NatsBroker, PullSub
from faststream.nats.subscriber.usecases import ConcurrentPullStreamSubscriber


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
    subscriber._post_start()
    return subscriber


@pytest.mark.asyncio()
@pytest.mark.nats()
class TestConcurrentPullStreamSubscriber:
    async def test_uses_worker_pool_manager_with_direct_dispatcher(self) -> None:
        subscriber = _create_concurrent_pull_subscriber(max_workers=3)

        assert isinstance(subscriber.consume_dispatcher, DirectDispatcher)
        assert isinstance(subscriber.consume_manager, WorkerPoolConsumeManager)
        assert subscriber.consume_manager.worker_count == 3

    @pytest.mark.parametrize(
        ("batch_size", "max_workers"),
        (
            pytest.param(5, 2, id="batch-larger-than-workers"),
            pytest.param(1, 3, id="batch-smaller-than-workers"),
        ),
    )
    async def test_fetch_one_always_requests_single_message(
        self,
        batch_size: int,
        max_workers: int,
    ) -> None:
        """Fixes https://github.com/ag2ai/faststream/issues/2563."""
        subscriber = _create_concurrent_pull_subscriber(
            batch_size=batch_size,
            max_workers=max_workers,
        )
        raw_msg = object()
        subscription: Any = AsyncMock()
        subscription.fetch = AsyncMock(return_value=[raw_msg])
        subscriber.subscription = subscription

        result = await subscriber._fetch_one_for_consume()

        assert result is raw_msg
        subscription.fetch.assert_awaited_once_with(
            batch=1,
            timeout=subscriber.pull_sub.timeout,
            min_pending=subscriber.pull_sub.min_pending,
            min_ack_pending=subscriber.pull_sub.min_ack_pending,
        )

    async def test_fetch_one_returns_none_on_timeout(self) -> None:
        subscriber = _create_concurrent_pull_subscriber()
        subscription: Any = AsyncMock()
        subscription.fetch = AsyncMock(side_effect=TimeoutError)
        subscriber.subscription = subscription

        assert await subscriber._fetch_one_for_consume() is None

    async def test_fetch_one_retries_on_service_unavailable(self) -> None:
        subscriber = _create_concurrent_pull_subscriber()
        subscription: Any = AsyncMock()
        subscription.fetch = AsyncMock(side_effect=ServiceUnavailableError)
        subscriber.subscription = subscription

        with pytest.raises(ConsumeRetryAfterException) as exc_info:
            await subscriber._fetch_one_for_consume()

        assert exc_info.value.delay == 5

    async def test_fetch_one_stops_on_connection_closed(self) -> None:
        subscriber = _create_concurrent_pull_subscriber()
        subscription: Any = AsyncMock()
        subscription.fetch = AsyncMock(side_effect=ConnectionClosedError)
        subscriber.subscription = subscription

        with pytest.raises(ConsumeStopException):
            await subscriber._fetch_one_for_consume()
