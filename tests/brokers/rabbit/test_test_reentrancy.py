import pytest

from faststream.rabbit import ConnectionPool, RabbitBroker, TestRabbitBroker

broker = RabbitBroker()


to_output_data = broker.publisher("output_data")


@to_output_data
@broker.subscriber("input_data")
async def on_input_data(msg: int) -> int:
    return msg + 1


@broker.subscriber("output_data")
async def on_output_data(msg: int) -> None:
    pass


async def _test_with_broker(with_real: bool) -> None:
    async with TestRabbitBroker(broker, with_real=with_real) as tester:
        await tester.publish(1, "input_data")

        await on_output_data.wait_call(3)

        on_input_data.mock.assert_called_once_with(1)
        to_output_data.mock.assert_called_once_with(2)
        on_output_data.mock.assert_called_once_with(2)


async def _test_with_temp_subscriber() -> None:
    @broker.subscriber("output_data")
    async def on_output_data(msg: int) -> None:
        pass

    async with TestRabbitBroker(broker) as tester:
        await tester.publish(1, "input_data")

        await on_output_data.wait_call(3)

        on_input_data.mock.assert_called_once_with(1)
        to_output_data.mock.assert_called_once_with(2)
        on_output_data.mock.assert_called_once_with(2)


@pytest.mark.asyncio()
@pytest.mark.rabbit()
class TestRabbitBrokerReentrancy:
    async def test_with_fake_broker(self) -> None:
        await _test_with_broker(False)
        await _test_with_broker(False)

    async def test_with_temp_subscriber(self) -> None:
        await _test_with_temp_subscriber()
        await _test_with_temp_subscriber()

    async def test_nested_contexts_restore_outer_publisher(self, queue: str) -> None:
        local = RabbitBroker(publisher_connection=ConnectionPool(max_size=1))
        publisher = local.publisher(queue)
        received: list[str] = []

        @local.subscriber(queue)
        async def handle(msg: str) -> None:
            received.append(msg)

        async with TestRabbitBroker(local):
            await publisher.publish("before")
            async with TestRabbitBroker(local):
                await publisher.publish("inside")
            await publisher.publish("after")

        assert received == ["before", "inside", "after"]
