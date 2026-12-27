from typing import Any

import pytest

from faststream.rabbit import (
    RabbitExchange,
)


@pytest.fixture()
def exchange(queue: str) -> Any:
    return RabbitExchange(name=queue)
