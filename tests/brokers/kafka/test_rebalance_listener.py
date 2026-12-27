import logging
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
from aiokafka import TopicPartition

from faststream._internal.utils.functions import call_or_await
from faststream.kafka.helpers import make_logging_listener


@pytest.mark.kafka()
@pytest.mark.asyncio()
@pytest.mark.parametrize(
    ("coordinator", "expected_consumer"),
    (
        pytest.param(
            SimpleNamespace(member_id="member-1"), "Consumer member-1", id="member"
        ),
        pytest.param(None, "Consumer", id="no-coordinator"),
        pytest.param(SimpleNamespace(), "Consumer", id="no-member-id"),
    ),
)
async def test_assignment_is_logged_beside_a_custom_listener(
    coordinator: SimpleNamespace | None, expected_consumer: str
) -> None:
    """Fixes https://github.com/ag2ai/faststream/issues/3202."""
    logger = MagicMock()
    custom_listener = MagicMock()
    consumer = MagicMock(_coordinator=coordinator)

    listener = make_logging_listener(
        consumer=consumer,
        logger=logger,
        log_extra={},
        listener=custom_listener,
    )
    assert listener

    assigned = {TopicPartition("topic", 0)}
    await call_or_await(listener.on_partitions_assigned, assigned)

    logger.log.assert_called_once_with(
        logging.INFO,
        f"{expected_consumer} assigned to partitions: "
        "(TopicPartition(topic='topic', partition=0))",
        extra={},
    )
    custom_listener.on_partitions_assigned.assert_called_once_with(assigned)


@pytest.mark.kafka()
@pytest.mark.asyncio()
async def test_revoked_partitions_reach_async_listener() -> None:
    custom_listener = AsyncMock()
    listener = make_logging_listener(
        consumer=MagicMock(),
        logger=MagicMock(),
        log_extra={},
        listener=custom_listener,
    )
    assert listener

    revoked = frozenset({TopicPartition("topic", 0)})
    await call_or_await(listener.on_partitions_revoked, revoked)

    custom_listener.on_partitions_revoked.assert_awaited_once_with(revoked)
