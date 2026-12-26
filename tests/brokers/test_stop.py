import asyncio
from collections.abc import AsyncIterator, Iterable
from dataclasses import dataclass
from typing import Any
from unittest.mock import AsyncMock

import anyio
import pytest
from typing_extensions import override

from faststream._internal._compat import ExceptionGroup
from faststream._internal.broker.broker import BrokerUsecase
from faststream._internal.configs import RouterConfig
from faststream._internal.configs.endpoint import SubscriberUsecaseConfig
from faststream._internal.endpoint.subscriber import SubscriberUsecase
from faststream._internal.endpoint.subscriber.call_item import CallsCollection
from faststream._internal.endpoint.subscriber.consume_manager import (
    ConsumeManagerProto,
    ManualCleanupConsumeManager,
)
from faststream.message import StreamMessage
from faststream.middlewares import AckPolicy


class _RecordingSubscriber(SubscriberUsecase[Any, Any]):
    def __init__(self, events: list[str]) -> None:
        self.events = events

    async def stop(self, blocking: bool = True) -> None:
        self.events.append("enter")
        # a shutdown that awaits one subscriber at a time has nothing else to run here
        await anyio.lowlevel.checkpoint()
        self.events.append("exit")

    def _make_consume_manager(self) -> Any:
        raise NotImplementedError

    def _make_response_publisher(self, message: Any) -> Any:
        raise NotImplementedError

    async def get_one(self, *, timeout: float = 5) -> StreamMessage[Any] | None:
        raise NotImplementedError

    def __aiter__(self) -> AsyncIterator[StreamMessage[Any]]:
        raise NotImplementedError


class _StoppingBroker(BrokerUsecase[Any, Any, Any]):
    def __init__(self, subscribers: list[SubscriberUsecase[Any, Any]]) -> None:
        self._stopping = subscribers
        self.running = True

    @property
    def subscribers(self) -> list[SubscriberUsecase[Any, Any]]:
        return self._stopping

    async def _connect(self) -> Any:
        raise NotImplementedError

    async def ping(self, timeout: float | None) -> bool:
        raise NotImplementedError

    def subscriber(self, *args: Any, **kwargs: Any) -> Any:
        raise NotImplementedError

    def publisher(self, *args: Any, **kwargs: Any) -> Any:
        raise NotImplementedError

    async def publish(self, *args: Any, **kwargs: Any) -> Any:
        raise NotImplementedError

    async def request(self, *args: Any, **kwargs: Any) -> Any:
        raise NotImplementedError


@pytest.mark.asyncio()
async def test_subscribers_stop_together() -> None:
    events: list[str] = []
    broker = _StoppingBroker([_RecordingSubscriber(events) for _ in range(3)])

    await broker.stop()

    assert events == ["enter", "enter", "enter", "exit", "exit", "exit"]
    assert not broker.running


class _FailingSubscriber(_RecordingSubscriber):
    async def stop(self, blocking: bool = True) -> None:
        self.events.append("fail")
        msg = "stop failed"
        raise RuntimeError(msg)


@pytest.mark.asyncio()
async def test_failing_subscriber_does_not_prevent_others_from_stopping() -> None:
    events: list[str] = []
    broker = _StoppingBroker([
        _FailingSubscriber(events),
        *(_RecordingSubscriber(events) for _ in range(2)),
    ])

    with pytest.raises(ExceptionGroup) as exc_info:
        await broker.stop()

    assert events.count("exit") == 2
    assert [str(e) for e in exc_info.value.exceptions] == ["stop failed"]
    assert not broker.running


@dataclass(kw_only=True)
class _DummySubscriberConfig(SubscriberUsecaseConfig[Any, Any]):
    @property
    @override
    def ack_policy(self) -> AckPolicy:
        return AckPolicy.MANUAL


class _DummySubscriber(SubscriberUsecase[Any, Any]):
    def __init__(
        self,
        *,
        graceful_timeout: float | None = 1.0,
        drain_hook: AsyncMock | None = None,
    ) -> None:
        config = _DummySubscriberConfig(
            _outer_config=RouterConfig(graceful_timeout=graceful_timeout)
        )
        config.parser = AsyncMock()
        config.decoder = AsyncMock()
        spec: Any = None
        super().__init__(config, spec, CallsCollection())
        self.events: list[str] = []
        self._drain_hook = drain_hook

    @override
    def _make_consume_manager(self) -> ConsumeManagerProto:
        sub = self

        class _RecordingConsumeManager(ManualCleanupConsumeManager):
            @override
            def stop(self) -> None:
                sub.events.append(f"stop:running={sub.running}")

        async def on_drain() -> None:
            sub.events.append(f"drain:running={sub.running}")
            if sub._drain_hook is not None:
                await sub._drain_hook()

        return _RecordingConsumeManager(on_drain)

    @override
    async def _stop_receiving(self) -> None:
        self.events.append(f"stop_receiving:running={self.running}")

    @override
    async def _close_transport(self) -> None:
        self.events.append("close_transport")

    @override
    def _make_response_publisher(self, message: Any) -> Iterable[Any]:
        return ()

    @override
    async def get_one(self, *, timeout: float = 5) -> StreamMessage[Any] | None:
        raise NotImplementedError

    @override
    def __aiter__(self) -> AsyncIterator[StreamMessage[Any]]:
        raise NotImplementedError


@pytest.mark.asyncio()
class TestSubscriberStop:
    async def test_stop_runs_draining_steps_in_order(self) -> None:
        sub = _DummySubscriber(graceful_timeout=1.0)
        sub.running = True
        sub.consume_manager = sub._make_consume_manager()
        sub.consume_manager.run_consume_loop()

        class _RecordingDispatcher:
            async def drain(self, timeout: float | None) -> None:
                assert timeout is None
                sub.events.append("dispatcher_drain")

            async def stop(self) -> None:
                sub.events.append("dispatcher_stop")

        class _RecordingSupervisor:
            async def stop(self) -> None:
                sub.events.append("supervisor_stop")

        sub_any: Any = sub
        sub_any.consume_dispatcher = _RecordingDispatcher()
        sub_any.tasks_supervisor = _RecordingSupervisor()

        await sub.stop()

        assert not sub.running
        assert sub.events == [
            "stop_receiving:running=True",
            "drain:running=False",
            "dispatcher_drain",
            "dispatcher_stop",
            "supervisor_stop",
            "close_transport",
        ]

    async def test_stop_skips_drain_when_graceful_timeout_is_none(self) -> None:
        sub = _DummySubscriber(graceful_timeout=None)
        sub.running = True
        sub.consume_manager = sub._make_consume_manager()
        sub.consume_manager.run_consume_loop()

        await sub.stop()

        assert not sub.running
        assert sub.events == [
            "stop_receiving:running=True",
            "stop:running=False",
            "close_transport",
        ]

    async def test_stop_enforces_graceful_timeout_budget(self) -> None:
        async def hang() -> None:
            await asyncio.Event().wait()

        sub = _DummySubscriber(
            graceful_timeout=0.05,
            drain_hook=AsyncMock(side_effect=hang),
        )
        sub.running = True
        sub.consume_manager = sub._make_consume_manager()
        sub.consume_manager.run_consume_loop()

        await asyncio.wait_for(sub.stop(), timeout=1.0)

        assert not sub.running
        assert sub.events == [
            "stop_receiving:running=True",
            "drain:running=False",
            "close_transport",
        ]

    async def test_consume_routes_to_shutdown_hook_when_not_running(self) -> None:
        sub = _DummySubscriber()
        process_mock = AsyncMock(return_value="normal")
        shutdown_mock = AsyncMock(return_value="shutdown")
        sub_any: Any = sub
        sub_any.process_message = process_mock
        sub_any._process_message_on_shutdown = shutdown_mock

        sub.running = True
        assert await sub.consume("msg1") == "normal"

        sub.running = False
        assert await sub.consume("msg2") == "shutdown"

        process_mock.assert_awaited_once_with("msg1")
        shutdown_mock.assert_awaited_once_with("msg2")
