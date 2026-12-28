from typing import Any

import pytest

from tests.brokers.base.basic import BaseTestcaseConfig


class RedisReentrancyTestcase(BaseTestcaseConfig[Any]):
    @pytest.mark.parametrize(
        "sync",
        (pytest.param(True, id="sync"), pytest.param(False, id="async")),
    )
    async def test_reenter_test_broker(self, queue: str, sync: bool) -> None:
        broker = self.get_broker()
        publisher = broker.publisher(queue + ".out")

        @publisher
        @broker.subscriber(queue)
        async def increment(body: int) -> int:
            return body + 1

        async def async_receiver(body: int) -> None: ...

        def sync_receiver(body: int) -> None: ...

        receiver = broker.subscriber(queue + ".out")(
            sync_receiver if sync else async_receiver
        )

        for value in (1, 1, 2):
            async with self.patch_broker(broker) as br:
                await br.publish(value, queue)
                await receiver.wait_call(self.timeout)
                receiver.mock.assert_called_once_with(value + 1)
                increment.mock.assert_called_once_with(value)
                publisher.mock.assert_called_once_with(value + 1)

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
            await first_receiver.wait_call(self.timeout)
            first_receiver.mock.assert_called_once_with(2)
            increment.mock.assert_called_once_with(1)
            publisher.mock.assert_called_once_with(2)

        @broker.subscriber(queue + ".out")
        def second_receiver(body: int) -> None: ...

        async with self.patch_broker(broker) as br:
            await br.publish(2, queue)
            await second_receiver.wait_call(self.timeout)
            second_receiver.mock.assert_called_once_with(3)
            increment.mock.assert_called_once_with(2)
            publisher.mock.assert_called_once_with(3)

    async def test_reenter_with_same_name(self, queue: str) -> None:
        broker = self.get_broker()

        async def run(value: int) -> None:
            @broker.subscriber(queue)
            async def receiver(body: int) -> None: ...

            async with self.patch_broker(broker) as br:
                await br.publish(value, queue)
                await receiver.wait_call(self.timeout)
                receiver.mock.assert_called_once_with(value)

        await run(1)
        await run(2)
