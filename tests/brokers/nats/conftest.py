import pytest

from faststream.nats import JStream, NatsRouter


@pytest.fixture()
def stream(queue: str) -> JStream:
    return JStream(queue)


@pytest.fixture()
def router() -> NatsRouter:
    return NatsRouter()
