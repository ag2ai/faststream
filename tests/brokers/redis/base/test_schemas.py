from typing import Any
from unittest.mock import MagicMock

import pytest

from faststream import AckPolicy
from faststream.exceptions import SetupError
from faststream.redis import ListSub, StreamSub
from faststream.redis.subscriber.config import RedisSubscriberConfig
from tests.marks import require_redis_v710

pytestmark = [
    pytest.mark.redis(),
    pytest.mark.redis_cluster(),
    pytest.mark.redis_sentinel(),
]


def test_list_records() -> None:
    # computed on a slotted instance, where there is no `__dict__` to cache it in
    assert ListSub("test", batch=True, max_records=5).records == 5
    assert ListSub("test", max_records=5).records is None


def test_stream_group() -> None:
    with pytest.raises(ValueError):  # ruff: ignore[pytest-raises-too-broad]
        StreamSub("test", group="group")

    with pytest.raises(ValueError):  # ruff: ignore[pytest-raises-too-broad]
        StreamSub("test", consumer="consumer")

    StreamSub("test", group="group", consumer="consumer")


@require_redis_v710
@pytest.mark.parametrize(
    ("kwargs", "match"),
    (
        pytest.param(
            {
                "group": "group",
                "consumer": "consumer",
                "min_idle_time": 1000,
                "claim_min_idle_time": 1000,
            },
            "mutually exclusive",
            id="mutually exclusive with min_idle_time",
        ),
        pytest.param(
            {"claim_min_idle_time": 1000},
            "requires `group` and `consumer`",
            id="requires group and consumer",
        ),
        pytest.param(
            {
                "group": "group",
                "consumer": "consumer",
                "last_id": "0",
                "claim_min_idle_time": 1000,
            },
            "requires last_id `>`",
            id="requires last_id `>`",
        ),
        pytest.param(
            {
                "group": "group",
                "consumer": "consumer",
                "no_ack": True,
                "claim_min_idle_time": 1000,
            },
            "infinite redelivery",
            id="incompatible with no_ack",
        ),
    ),
)
def test_stream_claim_min_idle_time_misconfiguration(
    kwargs: dict[str, Any], match: str
) -> None:
    with pytest.raises(SetupError, match=match):
        StreamSub("test", **kwargs)


def test_stream_claim_min_idle_time_requires_redis_py_710(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        "faststream.redis.schemas.stream_sub.REDIS_V710",
        False,
    )

    with pytest.raises(SetupError, match=r"redis-py 7\.1\.0"):
        StreamSub(
            "test",
            group="group",
            consumer="consumer",
            claim_min_idle_time=1000,
        )


@require_redis_v710
def test_stream_claim_min_idle_time() -> None:
    stream = StreamSub(
        "test",
        group="group",
        consumer="consumer",
        claim_min_idle_time=1000,
    )

    assert stream.claim_min_idle_time == 1000


def test_stream_sub_with_no_ack_group() -> None:
    with pytest.warns(
        RuntimeWarning,
        match="`no_ack` is not supported by consumer group with last_id other than `>`",
    ):
        config = RedisSubscriberConfig[Any, Any](
            _outer_config=MagicMock(),
            stream_sub=StreamSub(
                "test_stream",
                group="test_group",
                consumer="test_consumer",
                no_ack=True,
                last_id="$",
            ),
        )
    assert config.ack_policy is AckPolicy.MANUAL


def test_stream_declare_without_group_warning() -> None:
    with pytest.warns(
        RuntimeWarning,
        match="`declare` has no effect without consumer group",
    ):
        StreamSub("test_stream", declare=False)
