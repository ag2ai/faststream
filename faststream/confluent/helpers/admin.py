import asyncio
from contextlib import suppress
from dataclasses import dataclass
from typing import TYPE_CHECKING

from confluent_kafka.admin import AdminClient

from faststream._internal.utils.functions import call_or_await

from .client import _LazyLoggerProxy

if TYPE_CHECKING:
    from faststream._internal.logger import LoggerState
    from faststream.confluent.schemas import Topic

    from .config import ConfluentFastConfig


@dataclass(slots=True)
class CreateResult:
    topic: str
    error: Exception | None


class AdminService:
    __slots__ = (
        "_poll_task",
        "_running",
        "admin_client",
    )

    def __init__(self) -> None:
        self.admin_client: AdminClient | None = None
        self._running = asyncio.Event()
        self._poll_task: asyncio.Task[None] | None = None

    async def connect(
        self,
        config: "ConfluentFastConfig",
        logger: "LoggerState | None" = None,
    ) -> None:
        if self.admin_client is None:
            admin_config = config.admin_config
            if logger is not None:
                self.admin_client = AdminClient(
                    admin_config,
                    logger=_LazyLoggerProxy(logger),
                )
            else:
                self.admin_client = AdminClient(admin_config)

            self._running.set()
            self._poll_task = asyncio.create_task(self._poll_loop(self.admin_client))

    async def _poll_loop(self, client: AdminClient) -> None:
        while self._running.is_set():
            with suppress(Exception):
                await call_or_await(client.poll, 0.1)

    async def disconnect(self) -> None:
        self._running.clear()
        if self._poll_task is not None and not self._poll_task.done():
            self._poll_task.cancel()
            with suppress(asyncio.CancelledError):
                await self._poll_task
        self._poll_task = None
        self.admin_client = None

    @property
    def client(self) -> AdminClient:
        assert self.admin_client is not None, (
            "Admin client was not connected. Please, connect the broker first."
        )
        return self.admin_client

    def create_topics(self, topics: list["Topic"]) -> list[CreateResult]:
        if not topics:
            return []

        create_result = self.client.create_topics(
            [topic.to_confluent() for topic in topics],
        )

        final_results = []
        for topic, f in create_result.items():
            try:
                f.result()

            except Exception as e:
                if "TOPIC_ALREADY_EXISTS" not in str(e):
                    result = CreateResult(topic, e)
                else:
                    result = CreateResult(topic, None)

            else:
                result = CreateResult(topic, None)

            final_results.append(result)

        return final_results
