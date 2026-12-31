from collections.abc import Awaitable, Callable
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import anyio
import pytest
from aio_pika import RobustQueue

from faststream import BaseMiddleware
from faststream.rabbit import ConnectionPool, RabbitPublishCommand, RabbitQueue
from faststream.rabbit.helpers import RabbitDeclarer
from faststream.rabbit.publisher.producer import AioPikaFastProducerImpl, _RPCCallback
from faststream.response.publish_type import PublishType
from tests.brokers.base.requests import RequestsTestcase

from .basic import RabbitMemoryTestcaseConfig, RabbitTestcaseConfig


class Mid(BaseMiddleware):
    async def on_receive(self) -> None:
        assert self.msg
        self.msg._Message__lock = False
        self.msg.body *= 2

    async def consume_scope(
        self, call_next: Callable[[Any], Awaitable[Any]], msg: Any
    ) -> Any:
        msg.body *= 2
        return await call_next(msg)


@pytest.mark.asyncio()
class RabbitRequestsTestcase(RequestsTestcase):
    def get_middleware(self, **kwargs: Any) -> Any:
        return Mid


# A reply stream left open warns only when it is collected
@pytest.mark.filterwarnings("error::ResourceWarning")
@pytest.mark.filterwarnings("error::pytest.PytestUnraisableExceptionWarning")
@pytest.mark.connected()
@pytest.mark.rabbit()
class TestRealRequests(RabbitTestcaseConfig, RabbitRequestsTestcase):
    async def test_failed_rpc_cancel_keeps_subscriber_running(
        self, queue: str, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        broker = self.get_broker()

        @broker.subscriber(RabbitQueue(queue, exclusive=True))
        async def echo(msg: str) -> str:
            return msg

        async with self.patch_broker(broker):
            await broker.start()
            with monkeypatch.context() as patch:
                patch.setattr(
                    RobustQueue, "cancel", AsyncMock(side_effect=ConnectionError)
                )
                with pytest.raises(ConnectionError):
                    await broker.request("first", queue, timeout=self.timeout)
            result = await broker.request("second", queue, timeout=self.timeout)
            assert await result.decode() == "second"

    async def test_pool_wait_respects_timeout(self, queue: str) -> None:
        pool = ConnectionPool(max_size=1)
        broker = self.get_broker(publisher_connection=pool)
        publisher = broker.publisher(queue, connection=pool, timeout=0.01)
        busy = anyio.Event()
        release = anyio.Event()

        @broker.subscriber(RabbitQueue(queue, exclusive=True))
        async def echo(msg: str) -> str:
            busy.set()
            await release.wait()
            return msg

        async def hold_connection() -> None:
            await broker.request("first", queue, timeout=self.timeout)

        async with self.patch_broker(broker):
            await broker.start()
            async with anyio.create_task_group() as tasks:
                _ = tasks.start_soon(hold_connection)
                await busy.wait()
                try:
                    with anyio.fail_after(self.timeout):
                        with pytest.raises(TimeoutError):
                            await publisher.request("second")
                        with pytest.raises(TimeoutError):
                            await publisher.publish("third")
                        with pytest.raises(TimeoutError):
                            await broker.request(
                                "fourth", queue, connection=pool, timeout=0.01
                            )
                        with pytest.raises(TimeoutError):
                            await broker.publish(
                                "fifth", queue, connection=pool, timeout=0.01
                            )
                finally:
                    release.set()


@pytest.mark.rabbit()
@pytest.mark.asyncio()
class TestRequestTestClient(RabbitMemoryTestcaseConfig, RabbitRequestsTestcase):
    pass


@pytest.mark.rabbit()
@pytest.mark.asyncio()
async def test_rpc_callback_cleans_up_when_consume_fails() -> None:
    lock = anyio.Lock()
    queue = AsyncMock()
    queue.consume.side_effect = ConnectionError
    physical = AsyncMock()
    declarer = MagicMock(spec=RabbitDeclarer)
    callback = _RPCCallback(lock, queue, physical, declarer)

    with pytest.raises(ConnectionError):
        async with callback:
            pass

    declarer.invalidate.assert_called_once_with(physical)
    physical.close.assert_awaited_once()
    assert not lock.locked()
    with pytest.raises(anyio.ClosedResourceError):
        callback.receive_response_stream.receive_nowait()


@pytest.mark.rabbit()
@pytest.mark.asyncio()
async def test_rpc_callback_closes_streams_when_cancel_fails() -> None:
    queue = AsyncMock()
    queue.cancel.side_effect = ConnectionError

    with pytest.raises(ConnectionError):
        async with _RPCCallback(
            anyio.Lock(), queue, AsyncMock(), MagicMock(spec=RabbitDeclarer)
        ) as response_stream:
            pass

    with pytest.raises(anyio.ClosedResourceError):
        response_stream.receive_nowait()


@pytest.mark.rabbit()
@pytest.mark.asyncio()
class TestRPCChannels:
    async def test_default_timeout_starts_after_consumer_ready(self) -> None:
        declarer = AsyncMock(spec=RabbitDeclarer)
        queue = declarer.declare_queue.return_value
        reply = AsyncMock()
        deadline = anyio.current_effective_deadline()

        async def consume(**kwargs: Any) -> str:
            assert anyio.current_effective_deadline() == deadline
            await kwargs["callback"](reply)
            return "tag"

        queue.consume.side_effect = consume
        producer = AioPikaFastProducerImpl(declarer=declarer, parser=None, decoder=None)
        cmd = RabbitPublishCommand(
            "request", _publish_type=PublishType.REQUEST, timeout=1
        )
        response = await producer.request(cmd)
        assert response is reply
        declarer.declare_exchange.assert_awaited_once_with(
            exchange=cmd.exchange,
            declare=False,
            physical=queue.channel,
        )

    async def test_blocked_cancel_closes_channel(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(_RPCCallback, "_cleanup_timeout", 0.01)
        queue, physical = AsyncMock(), AsyncMock()
        declarer = MagicMock(spec=RabbitDeclarer)
        lock = anyio.Lock()

        async def blocked(_tag: str) -> None:
            await anyio.sleep_forever()

        queue.cancel.side_effect = blocked
        physical.close.side_effect = anyio.sleep_forever
        with pytest.raises(TimeoutError, match="Direct Reply-To"):
            async with _RPCCallback(lock, queue, physical, declarer):
                pass
        declarer.invalidate.assert_called_once_with(physical)
        physical.close.assert_awaited_once()
        assert not lock.locked()
