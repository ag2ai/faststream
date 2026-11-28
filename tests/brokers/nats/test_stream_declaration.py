from unittest.mock import AsyncMock, MagicMock

import pytest
from nats.errors import NoRespondersError, TimeoutError
from nats.js.errors import ServiceUnavailableError

from faststream.nats import JStream, NatsBroker


@pytest.mark.nats()
@pytest.mark.asyncio()
@pytest.mark.parametrize(
    "error",
    (
        pytest.param(TimeoutError(), id="timeout"),
        pytest.param(
            ServiceUnavailableError(code=503, err_code=10008),
            id="unavailable",
        ),
        pytest.param(NoRespondersError(), id="no-responders"),
    ),
)
async def test_stream_declaration_retried_after_failure(
    monkeypatch: pytest.MonkeyPatch,
    error: Exception,
) -> None:
    stream = JStream("events", subjects=["events.>"])
    broker = NatsBroker()
    broker.publisher("events.created", stream=stream)

    jetstream = MagicMock()
    jetstream.add_stream = AsyncMock(side_effect=[error, None])

    connection = MagicMock()
    connection.jetstream.return_value = jetstream
    connection.drain = AsyncMock()

    monkeypatch.setattr("nats.connect", AsyncMock(return_value=connection))

    try:
        with pytest.raises(type(error)):
            await broker.start()

        assert stream.declare is True

        await broker.stop()
        await broker.start()
        assert jetstream.add_stream.await_count == 2
        assert stream.declare is False

        await broker.stop()
        await broker.start()
        assert jetstream.add_stream.await_count == 2
    finally:
        await broker.stop()
