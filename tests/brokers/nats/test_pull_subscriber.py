import asyncio
from typing import Any
from unittest.mock import AsyncMock

import pytest
from nats.errors import ConnectionClosedError, TimeoutError
from nats.js import api
from nats.js.errors import ServiceUnavailableError

from faststream._internal.endpoint.subscriber.dispatcher import DirectDispatcher
from faststream.nats import JStream, NatsBroker, PullSub
from faststream.nats.subscriber.usecases import (
    BatchPullStreamSubscriber,
    ConcurrentPullStreamSubscriber,
    PullStreamSubscriber,
    PushStreamSubscriber,
)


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

    @pytest.mark.parametrize(
        "error",
        (
            pytest.param(TimeoutError, id="timeout"),
            pytest.param(ConnectionClosedError, id="connection-closed"),
            pytest.param(ServiceUnavailableError, id="service-unavailable"),
        ),
    )
    async def test_continues_after_transient_fetch_error(
        self,
        error: type[Exception],
    ) -> None:
        """Fixes https://github.com/ag2ai/faststream/issues/2563."""
        subscriber = _create_concurrent_pull_subscriber(max_workers=2)
        second_fetch_started = asyncio.Event()
        fetch_requests: list[int] = []

        class _FailingOnceSubscription:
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
                    raise error
                second_fetch_started.set()
                await asyncio.Event().wait()
                return []

            async def unsubscribe(self) -> None:
                pass

        subscription: Any = _FailingOnceSubscription()
        subscriber.subscription = subscription
        subscriber._post_start()
        subscriber.consume_manager.run_consume_loop()

        try:
            await asyncio.wait_for(second_fetch_started.wait(), timeout=1.0)
            assert fetch_requests == [1, 1]
        finally:
            await asyncio.wait_for(subscriber.stop(), timeout=1.0)


@pytest.mark.asyncio()
@pytest.mark.nats()
class TestStreamShutdownNak:
    async def test_naks_single_and_batch_messages_on_shutdown(self) -> None:
        broker = NatsBroker()
        single_sub = broker.subscriber("single", stream=JStream("s"), pull_sub=PullSub())
        batch_sub = broker.subscriber(
            "batch",
            stream=JStream("s"),
            pull_sub=PullSub(batch=True),
        )
        assert isinstance(single_sub, PullStreamSubscriber)
        assert isinstance(batch_sub, BatchPullStreamSubscriber)

        single_any: Any = single_sub
        batch_any: Any = batch_sub
        single_any.process_message = AsyncMock()
        batch_any.process_message = AsyncMock()

        msg1: Any = AsyncMock(_ackd=False)
        msg2: Any = AsyncMock(_ackd=False)
        msg3: Any = AsyncMock(_ackd=True)

        await single_sub.consume(msg1)
        await batch_sub.consume([msg2, msg3])

        msg1.nak.assert_awaited_once()
        msg2.nak.assert_awaited_once()
        msg3.nak.assert_not_awaited()
        single_any.process_message.assert_not_awaited()
        batch_any.process_message.assert_not_awaited()

    @pytest.mark.parametrize(
        "kwargs",
        (
            pytest.param({"ordered_consumer": True}, id="ordered-consumer"),
            pytest.param(
                {"config": api.ConsumerConfig(ack_policy=api.AckPolicy.NONE)},
                id="ack-policy-none",
            ),
            pytest.param(
                {"config": api.ConsumerConfig(ack_policy=api.AckPolicy.FLOW_CONTROL)},
                id="ack-policy-flow-control",
            ),
        ),
    )
    async def test_processes_messages_when_nak_unsupported_on_shutdown(
        self,
        kwargs: dict[str, Any],
    ) -> None:
        broker = NatsBroker()
        sub = broker.subscriber("test", stream=JStream("s"), **kwargs)
        assert isinstance(sub, PushStreamSubscriber)

        sub_any: Any = sub
        sub_any.process_message = AsyncMock(return_value="processed")
        msg: Any = AsyncMock(_ackd=False)

        assert await sub.consume(msg) == "processed"
        msg.nak.assert_not_awaited()
        sub_any.process_message.assert_awaited_once_with(msg)
