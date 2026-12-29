import pytest

from .basic import RedisClusterMemoryTestcaseConfig


@pytest.mark.asyncio()
@pytest.mark.redis_cluster()
class TestReentrancy(RedisClusterMemoryTestcaseConfig):
    async def test_reenter_test_broker(self, queue: str) -> None:
        broker = self.get_broker()
        publisher = broker.publisher(queue + ".out")

        @publisher
        @broker.subscriber(queue)
        async def increment(body: int) -> int:
            return body + 1

        @broker.subscriber(queue + ".out")
        def receiver(body: int) -> None: ...

        async with self.patch_broker(broker) as br:
            await br.publish(1, queue)
            receiver.mock.assert_called_once_with(2)
            increment.mock.assert_called_once_with(1)
            publisher.mock.assert_called_once_with(2)

        async with self.patch_broker(broker) as br:
            await br.publish(2, queue)
            receiver.mock.assert_called_once_with(3)
            increment.mock.assert_called_once_with(2)
            publisher.mock.assert_called_once_with(3)

    async def test_reenter_with_new_subscriber(self, queue: str) -> None:
        broker = self.get_broker()
        publisher = broker.publisher(queue + ".out")

        @publisher
        @broker.subscriber(queue)
        async def increment(body: int) -> int:
            return body + 1

        @broker.subscriber(queue + ".out")
        def existing_receiver(body: int) -> None: ...

        @broker.subscriber(queue + ".out")
        def first_receiver(body: int) -> None: ...

        async with self.patch_broker(broker) as br:
            await br.publish(1, queue)
            first_receiver.mock.assert_called_once_with(2)
            increment.mock.assert_called_once_with(1)
            publisher.mock.assert_called_once_with(2)

        @broker.subscriber(queue + ".out")
        def second_receiver(body: int) -> None: ...

        async with self.patch_broker(broker) as br:
            await br.publish(2, queue)
            second_receiver.mock.assert_called_once_with(3)
            increment.mock.assert_called_once_with(2)
            publisher.mock.assert_called_once_with(3)
