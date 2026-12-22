from typing import Any

from opentelemetry.metrics import Meter, MeterProvider
from opentelemetry.trace import TracerProvider
from typing_extensions import override

from faststream._internal.basic_types import AsyncFunc
from faststream._internal.context import ContextRepo
from faststream.opentelemetry.middleware import (
    BaseTelemetryMiddleware,
    TelemetryMiddleware,
)
from faststream.zmq.opentelemetry.provider import ZMQTelemetrySettingsProvider
from faststream.zmq.response import ZMQPublishCommand


class ZMQTelemetryMiddleware(TelemetryMiddleware[ZMQPublishCommand]):
    def __init__(
        self,
        *,
        tracer_provider: TracerProvider | None = None,
        meter_provider: MeterProvider | None = None,
        meter: Meter | None = None,
        include_messages_counters: bool = True,
    ) -> None:
        super().__init__(
            settings_provider_factory=lambda _: ZMQTelemetrySettingsProvider(),
            tracer_provider=tracer_provider,
            meter_provider=meter_provider,
            meter=meter,
            include_messages_counters=include_messages_counters,
        )

    @override
    def __call__(
        self, msg: Any | None, /, *, context: ContextRepo
    ) -> "ZMQBaseTelemetryMiddleware":
        return ZMQBaseTelemetryMiddleware(
            msg,
            tracer=self._tracer,
            metrics_container=self._metrics,
            settings_provider_factory=self._settings_provider_factory,
            context=context,
        )


class ZMQBaseTelemetryMiddleware(BaseTelemetryMiddleware[ZMQPublishCommand]):
    __slots__ = ()

    @override
    async def publish_scope(self, call_next: AsyncFunc, msg: ZMQPublishCommand) -> Any:
        original_headers = dict(msg.headers)

        async def publish(command: ZMQPublishCommand) -> Any:
            command.headers = original_headers
            return await call_next(command)

        return await super().publish_scope(publish, msg)
