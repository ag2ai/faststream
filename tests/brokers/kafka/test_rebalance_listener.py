import asyncio
import logging
from typing import Any
from unittest.mock import MagicMock

import pytest
from aiokafka import TopicPartition

from faststream.kafka.helpers import make_logging_listener
from faststream.kafka.helpers.rebalance_listener import _LoggingListener


@pytest.mark.kafka()
@pytest.mark.asyncio()
async def test_assignment_is_logged_beside_a_custom_listener() -> None:
    """Fixes https://github.com/ag2ai/faststream/issues/3202."""
    logger = MagicMock()
    custom_listener = MagicMock()
    consumer: Any = MagicMock()
    consumer._coordinator.member_id = "member-1"

    listener = make_logging_listener(
        consumer=consumer,
        logger=logger,
        log_extra={},
        listener=custom_listener,
    )
    assert listener

    assigned = {TopicPartition("topic", 0)}
    await listener.on_partitions_assigned(assigned)

    logger.log.assert_called_once_with(
        logging.INFO,
        "Consumer member-1 assigned to partitions: "
        "(TopicPartition(topic='topic', partition=0))",
        extra={},
    )
    custom_listener.on_partitions_assigned.assert_called_once_with(assigned)


def _count_late_warnings(logger: MagicMock) -> int:
    return sum(
        "has had no partition assignments" in call.args[1]
        for call in logger.log.call_args_list
    )


@pytest.mark.kafka()
@pytest.mark.asyncio()
@pytest.mark.parametrize(
    ("assignments", "expected_warnings"),
    (
        pytest.param((False, True), 0, id="assigned-after-one-empty"),
        pytest.param((False, False, True), 0, id="assigned-after-two-empty"),
        pytest.param((False, False, False), 1, id="never-assigned"),
    ),
)
async def test_unassigned_warning_follows_last_assignment(
    monkeypatch: pytest.MonkeyPatch,
    assignments: tuple[bool, ...],
    expected_warnings: int,
) -> None:
    """Every rebalance reports an assignment, so an idle consumer may see several empty ones."""
    monkeypatch.setattr(_LoggingListener, "_log_unassigned_consumer_delay_seconds", 0.1)
    logger = MagicMock()
    listener = make_logging_listener(
        consumer=MagicMock(_closed=False),
        logger=logger,
        log_extra={},
        listener=None,
    )
    assert listener

    for has_partition in assignments:
        await listener.on_partitions_assigned(
            {TopicPartition("topic", 0)} if has_partition else set()
        )

    await asyncio.sleep(0.3)

    assert _count_late_warnings(logger) == expected_warnings


@pytest.mark.kafka()
@pytest.mark.asyncio()
async def test_unassigned_warning_is_skipped_for_stopped_consumer(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(_LoggingListener, "_log_unassigned_consumer_delay_seconds", 0.1)
    logger = MagicMock()
    consumer = MagicMock(_closed=False)
    listener = make_logging_listener(
        consumer=consumer,
        logger=logger,
        log_extra={},
        listener=None,
    )
    assert listener

    await listener.on_partitions_assigned(set())
    consumer._closed = True

    await asyncio.sleep(0.3)

    assert _count_late_warnings(logger) == 0
