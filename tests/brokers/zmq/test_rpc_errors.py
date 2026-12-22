import asyncio

import pytest

from faststream.exceptions import SubscriberNotFound
from faststream.zmq import TestZMQBroker, ZMQBroker
from faststream.zmq.config import ZMQPattern

pytestmark = [pytest.mark.zmq, pytest.mark.asyncio]


class TestRequestErrors:
    async def test_invalid_concurrency_limit_and_negative_request_timeout(self) -> None:
        with pytest.raises(ValueError, match="max_requests"):
            ZMQBroker(endpoint_aliases={}, max_requests=0)
        broker = ZMQBroker(endpoint_aliases={"rpc": "inproc://invalid-request"})
        with pytest.raises(ValueError, match="nonnegative"):
            await broker.request("hello", "rpc", timeout=-1)

    async def test_fake_rpc_without_handler_and_with_no_reply(self) -> None:
        broker = ZMQBroker(endpoint_aliases={"rpc": "inproc://no-reply"})
        async with TestZMQBroker(broker) as client:
            with pytest.raises(SubscriberNotFound):
                await client.request("missing", "rpc")

        @broker.router("rpc", pattern=ZMQPattern.REQ_REP).subscriber(no_reply=True)
        async def handle(body: str) -> str:
            return body

        async with TestZMQBroker(broker) as client:
            with pytest.raises(asyncio.TimeoutError):
                await client.request("hello", "rpc", timeout=0.02)
            handle.mock.assert_called_once_with("hello")
