from collections.abc import Callable
from uuid import uuid4

import pytest

from tests.brokers.zmq import pytest_asyncio_loop_factories

__all__ = ("pytest_asyncio_loop_factories",)


@pytest.fixture()
def endpoint_for(unused_tcp_port_factory: Callable[[], int]) -> Callable[[str], str]:
    def make_endpoint(transport: str) -> str:
        if transport == "tcp":
            return f"tcp://127.0.0.1:{unused_tcp_port_factory()}"
        return f"inproc://{uuid4()}"

    return make_endpoint


@pytest.fixture(
    params=[pytest.param("tcp", id="tcp"), pytest.param("inproc", id="inproc")]
)
def endpoint(request: pytest.FixtureRequest, endpoint_for: Callable[[str], str]) -> str:
    return endpoint_for(request.param)
