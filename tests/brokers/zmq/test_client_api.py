import asyncio

import anyio
import pytest
import zmq

from faststream.exceptions import FeatureNotSupportedException, IncorrectState
from faststream.zmq import ZMQPattern
from tests.brokers.zmq.basic import ZMQConnectedTestcaseConfig
from tests.brokers.zmq.test_pubsub import publish_until

pytestmark = [pytest.mark.zmq, pytest.mark.connected, pytest.mark.asyncio]


class TestManualConsumption(ZMQConnectedTestcaseConfig):
    async def test_client_manual_receive_and_destination_override(self) -> None:
        broker = self.get_broker(
            endpoint_aliases={"a": "inproc://client-a", "b": "inproc://client-b"}
        )
        receiver = broker.subscriber("a")
        publisher = broker.publisher("b")
        with pytest.raises(IncorrectState):
            await broker.publish("disconnected", "a")
        try:
            async with broker:
                assert await receiver.get_one(timeout=0.01) is None
                await publisher.publish("hello", endpoint="a")
                iterator = receiver.__aiter__()
                message = await asyncio.wait_for(anext(iterator), 1)
                assert (await message.decode(), message.headers) == (
                    "hello",
                    {},
                )
                with pytest.raises(FeatureNotSupportedException):
                    await publisher.request("unsupported", "a")
        finally:
            await broker.stop()

    @pytest.mark.parametrize(
        "pattern",
        (
            pytest.param(ZMQPattern.PUSH_PULL, id="push-pull"),
            pytest.param(ZMQPattern.PUB_SUB, id="pub-sub"),
        ),
    )
    async def test_handler_after_manual_start(self, pattern: ZMQPattern) -> None:
        broker = self.get_broker()
        router = broker.router("inproc://active-manual", pattern=pattern)
        receiver = router.subscriber()
        done = asyncio.Event()
        async with broker:
            await broker.start()
            assert await receiver.get_one(timeout=0) is None

            @receiver
            async def handler(body: str) -> None:
                if body == "next":
                    done.set()

            await receiver.start()
            publisher = router.publisher()
            await publish_until(lambda: publisher.publish("next"), done)

    async def test_handler_after_manual_sub_read(self) -> None:
        router = self.get_router("inproc://manual-to-handler")
        broker = self.get_broker(routers=(router,))
        receiver = router.subscriber("news")
        done = asyncio.Event()
        async with broker:
            assert await receiver.get_one(timeout=0) is None

            @receiver
            async def handler(body: str) -> None:
                if body == "next":
                    done.set()

            await broker.start()
            publisher = router.publisher("news")
            await publish_until(lambda: publisher.publish("next"), done)

    async def test_manual_subscriptions_keep_their_own_prefix(self) -> None:
        router = self.get_router("inproc://fruit")
        broker = self.get_broker(routers=(router,))
        apple = router.subscriber("apple")
        banana = router.subscriber("banana")
        done = asyncio.Event()

        @router.subscriber()
        async def observe(body: str) -> None:
            done.set()

        async with broker:
            await broker.start()
            publisher = router.publisher("banana")
            await publish_until(lambda: publisher.publish("yellow"), done)
            for receiver in (apple, banana):
                with pytest.raises(IncorrectState, match="owning thread"):
                    await asyncio.to_thread(asyncio.run, receiver.get_one(timeout=0.01))
            message = await banana.get_one(timeout=0.1)
            assert message is not None
            assert await message.decode() == "yellow"
            assert await apple.get_one(timeout=0.01) is None


class TestWorkerLifecycle(ZMQConnectedTestcaseConfig):
    @pytest.mark.parametrize(
        "pattern",
        (
            pytest.param(ZMQPattern.PUSH_PULL, id="pull"),
            pytest.param(ZMQPattern.PUB_SUB, id="sub"),
        ),
    )
    @pytest.mark.parametrize(
        "max_workers", (pytest.param(1, id="direct"), pytest.param(2, id="concurrent"))
    )
    async def test_cancelled_handler_keeps_receiving(
        self, queue: str, pattern: ZMQPattern, max_workers: int
    ) -> None:
        broker = self.get_broker()
        router = broker.router(queue, pattern=pattern)
        publisher = router.publisher()
        cancelled = asyncio.Event()
        done = asyncio.Event()

        @router.subscriber(max_workers=max_workers)
        async def handle(body: str) -> None:
            if body == "cancel":
                cancelled.set()
                future: asyncio.Future[None] = asyncio.get_running_loop().create_future()
                future.cancel()
                await future
            done.set()

        async with broker:
            await broker.start()
            if pattern == ZMQPattern.PUB_SUB:
                await publish_until(lambda: publisher.publish("cancel"), cancelled)
            else:
                await publisher.publish("cancel")
                await asyncio.wait_for(cancelled.wait(), 1)
            await publisher.publish("next")
            await asyncio.wait_for(done.wait(), 1)

    async def test_stop_releases_last_receiver(self) -> None:
        broker = self.get_broker()
        address = "inproc://release"
        first = broker.subscriber(address)
        second = broker.subscriber(address)

        @first
        async def handle(body: str) -> None:
            pass

        async with broker:
            await broker.start()
            connection = await broker.connect()
            receiver = connection.socket(address, "subscriber")
            await first.stop()
            assert not receiver.closed
            await second.stop()
            assert receiver.closed
            await first.start()
            assert not connection.socket(address, "subscriber").closed

    async def test_stopping_worker_does_not_take_new_messages(self) -> None:
        address = "inproc://drain"
        broker = self.get_broker()
        stopping = broker.subscriber(address, max_workers=2)
        started = asyncio.Event()
        release = asyncio.Event()
        done = asyncio.Event()
        received: list[str] = []

        @stopping
        async def slow(body: str) -> None:
            started.set()
            await release.wait()

        async with broker:
            await broker.start()
            await broker.publish("first", address)
            await asyncio.wait_for(started.wait(), 1)
            active = broker.subscriber(address)

            @active
            async def fast(body: str) -> None:
                received.append(body)
                if len(received) == 4:
                    done.set()

            await active.start()
            await stopping.stop(blocking=False)
            try:
                await asyncio.sleep(0)
                assert not stopping.running
                for i in range(4):
                    await broker.publish(f"item{i}", address)
                await asyncio.wait_for(done.wait(), 1)
                assert received == ["item0", "item1", "item2", "item3"]
            finally:
                release.set()
                await stopping.stop()

    @pytest.mark.parametrize(
        "pattern",
        (
            pytest.param(ZMQPattern.PUSH_PULL, id="push-pull"),
            pytest.param(ZMQPattern.PUB_SUB, id="pub-sub"),
            pytest.param(ZMQPattern.REQ_REP, id="req-rep"),
        ),
    )
    async def test_stopping_manual_receiver_wakes_pending_readers(
        self,
        pattern: ZMQPattern,
    ) -> None:
        broker = self.get_broker()
        receiver = broker.router("inproc://manual-stop", pattern=pattern).subscriber()
        async with broker:
            await broker.start()
            pending = asyncio.create_task(receiver.get_one(timeout=5))
            await asyncio.sleep(0)
            await receiver.stop()
            assert await asyncio.wait_for(pending, 0.5) is None

    @pytest.mark.parametrize(
        "workers", (pytest.param(1, id="direct"), pytest.param(2, id="concurrent"))
    )
    async def test_stalled_subscriber_cannot_block_shared_receiver_after_timeout(
        self,
        workers: int,
    ) -> None:
        address = "inproc://timeout-stop"
        broker = self.get_broker(graceful_timeout=0.02)
        blocked = broker.subscriber(address, max_workers=workers)
        started = asyncio.Event()
        release = asyncio.Event()
        done = asyncio.Event()

        @blocked
        async def slow(body: str) -> None:
            started.set()
            await release.wait()

        async with broker:
            await broker.start()
            for _ in range(workers + 1):
                await broker.publish("first", address)
            await asyncio.wait_for(started.wait(), 1)
            active = broker.subscriber(address)

            @active
            async def fast(body: str) -> None:
                if body == "next":
                    done.set()

            await active.start()
            try:
                await blocked.stop()
                await broker.publish("next", address)
                await asyncio.wait_for(done.wait(), 1)
            finally:
                release.set()


class TestReceiverRestart(ZMQConnectedTestcaseConfig):
    async def test_restart_reconnects_local_inproc_publisher(self) -> None:
        address = "inproc://restart"
        broker = self.get_broker()
        receiver = broker.subscriber(address)
        async with broker:
            await broker.start()
            for body in ("first", "second"):
                await broker.publish(body, address)
                message = await receiver.get_one(timeout=0.5)
                assert message is not None
                assert await message.decode() == body
                await receiver.stop()
                await receiver.start()


class TestManualCancellation(ZMQConnectedTestcaseConfig):
    async def test_iterator_stops_after_yield(self) -> None:
        address = "inproc://iterator"
        broker = self.get_broker()
        receiver = broker.subscriber(address)
        async with broker:
            await broker.start()
            iterator = receiver.__aiter__()
            await broker.publish("first", address)
            assert await (await anext(iterator)).decode() == "first"
            await receiver.stop()
            with pytest.raises(StopAsyncIteration):
                await asyncio.wait_for(anext(iterator), 0.3)

    async def test_cancel_manual_read(self) -> None:
        broker = self.get_broker()
        receiver = broker.subscriber("inproc://manual-cancel")
        async with broker:
            await broker.start()
            pending = asyncio.create_task(receiver.get_one())
            await asyncio.sleep(0)
            pending.cancel()
            with pytest.raises(asyncio.CancelledError):
                await pending
            await broker.publish("next", "inproc://manual-cancel")
            message = await receiver.get_one(timeout=1)
            assert message is not None
            assert await message.decode() == "next"


class TestPullHandoff(ZMQConnectedTestcaseConfig):
    async def test_pull_handoff_during_graceful_stop(self) -> None:
        address = "inproc://handoff"
        broker = self.get_broker()
        manual = broker.subscriber(address)
        worker = broker.subscriber(address, max_workers=2)
        started = asyncio.Event()
        release = asyncio.Event()
        seen: list[str] = []

        @worker
        async def slow(body: str) -> None:
            seen.append(body)
            started.set()
            await release.wait()

        async with broker:
            await broker.start()
            await broker.publish("first", address)
            await asyncio.wait_for(started.wait(), 1)
            try:
                await worker.stop(blocking=False)
                await asyncio.sleep(0)
                assert not worker.running
                await broker.publish("second", address)
                await broker.publish("third", address)
                await asyncio.sleep(0.01)
            finally:
                release.set()
                await worker.stop()
            assert seen == ["first"]
            for body in ("second", "third"):
                message = await manual.get_one(timeout=0.5)
                assert message is not None
                assert await message.decode() == body
            assert await manual.get_one(timeout=0) is None

    async def test_saturated_pull_handoff(self) -> None:
        address = "inproc://saturated"
        broker = self.get_broker()
        worker = broker.subscriber(address, max_workers=2)
        manual = broker.subscriber(address)
        busy, release = asyncio.Event(), asyncio.Event()
        seen: list[int] = []

        @worker
        async def slow(body: int) -> None:
            seen.append(body)
            if len(seen) == 2:
                busy.set()
            await release.wait()

        async with broker:
            await broker.start()
            for value in range(5):
                await broker.publish(value, address)
            try:
                await asyncio.wait_for(busy.wait(), 1)
                await asyncio.sleep(0.01)
                await worker.stop(blocking=False)
                await asyncio.sleep(0)
            finally:
                release.set()
                await worker.stop()
            assert seen == [0, 1]
            for value in (2, 3, 4):
                message = await manual.get_one(timeout=0.5)
                assert message is not None
                assert await message.decode() == value
            assert await manual.get_one(timeout=0) is None


class TestDispatcherRestart(ZMQConnectedTestcaseConfig):
    async def test_restart_pull_on_new_loop(self) -> None:
        address = "inproc://new-loop"
        broker = self.get_broker()
        subscriber = broker.subscriber(address, max_workers=2)
        seen: list[int] = []
        done: asyncio.Event

        @subscriber
        async def consume(body: int) -> None:
            seen.append(body)
            if len(seen) == 3:
                done.set()

        async def run() -> None:
            nonlocal done
            done = asyncio.Event()
            seen.clear()
            async with broker:
                await broker.start()
                for value in range(3):
                    await broker.publish(value, address)
                await asyncio.wait_for(done.wait(), 1)
                assert seen == [0, 1, 2]

        def restart() -> None:
            loop = asyncio.SelectorEventLoop()
            try:
                loop.run_until_complete(run())
            finally:
                loop.close()

        await run()
        await asyncio.to_thread(restart)

    async def test_failed_worker_start(self) -> None:
        address = "inproc://occupied"
        broker = self.get_broker()
        async with broker:
            await broker.start()
            connection = await broker.connect()
            worker = broker.subscriber(address, max_workers=2, persistent=False)
            received = asyncio.Event()

            @worker
            async def consume(body: str) -> None:
                received.set()

            with connection.context.socket(zmq.PULL) as occupied:
                occupied.bind(address)
                before = asyncio.all_tasks()
                with pytest.raises(zmq.ZMQError) as error:
                    await worker.start()
                assert error.value.errno == zmq.EADDRINUSE
                assert not worker.running
                assert not asyncio.all_tasks() - before
            async with worker:
                await broker.publish("test", address)
                await asyncio.wait_for(received.wait(), 1)

    @pytest.mark.parametrize(
        "cancel_task",
        (pytest.param(False, id="anyio"), pytest.param(True, id="asyncio")),
    )
    async def test_cancelled_stop_restart(self, cancel_task: bool) -> None:
        address = "inproc://cancelled-stop"
        broker = self.get_broker()
        subscriber = broker.subscriber(address)
        await broker.start()
        if cancel_task:
            task = asyncio.create_task(broker.stop())
            await asyncio.sleep(0)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        else:
            with anyio.CancelScope() as scope:
                scope.cancel()
                await broker.stop()
        assert not broker.running
        assert not subscriber.running
        async with broker:
            await broker.start()
            assert subscriber.running
            await broker.publish("next", address)
            message = await subscriber.get_one(timeout=1)
            assert message is not None
            assert await message.decode() == "next"
