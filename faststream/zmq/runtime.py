import asyncio
import math
import threading
from collections.abc import Awaitable, Callable, Mapping
from typing import Literal

import zmq
import zmq.asyncio

from faststream.exceptions import IncorrectState, SetupError
from faststream.zmq.config import (
    Destination,
    TransportConfig,
    ZMQPattern,
    address_of,
    message_topic,
)

Role = Literal["publisher", "subscriber", "request"]
_SOCKET_TYPES = {
    ZMQPattern.PUSH_PULL: (zmq.PUSH, zmq.PULL),
    ZMQPattern.PUB_SUB: (zmq.PUB, zmq.SUB),
    ZMQPattern.REQ_REP: (zmq.REQ, zmq.REP),
}


class ZMQConnection:
    __slots__ = (
        "_delivery_offsets",
        "_listeners",
        "_loop",
        "_options",
        "_receive_tasks",
        "_sockets",
        "_subscriptions",
        "_thread",
        "_transient",
        "closed",
        "context",
        "owns_context",
        "routes",
    )

    def __init__(
        self,
        routes: Mapping[str, TransportConfig],
        *,
        context: zmq.asyncio.Context | None = None,
        socket_options: Mapping[int, int | bytes] | None = None,
        send_timeout: float = 5.0,
    ) -> None:
        if send_timeout < 0 or not math.isfinite(send_timeout):
            msg = "ZeroMQ send_timeout must be finite and nonnegative"
            raise SetupError(msg)
        self.routes: dict[str, TransportConfig] = {}
        self._options: dict[int, int | bytes] = {
            zmq.SNDHWM: 1000,
            zmq.RCVHWM: 1000,
            zmq.SNDTIMEO: int(send_timeout * 1000),
            zmq.LINGER: 0,
            **(socket_options or {}),
        }
        if any(
            not isinstance(self._options[key], int) or int(self._options[key]) < 0
            for key in (zmq.LINGER, zmq.SNDTIMEO)
        ):
            msg = "Unbounded ZeroMQ linger and send timeouts are not supported"
            raise SetupError(msg)
        self.context = context if context is not None else zmq.asyncio.Context()
        self.owns_context = context is None
        self._delivery_offsets: dict[zmq.asyncio.Socket, int] = {}
        self._sockets: dict[tuple[str, Role], zmq.asyncio.Socket] = {}
        self._subscriptions: set[tuple[str, bytes]] = set()
        self._listeners: dict[
            zmq.asyncio.Socket,
            dict[bytes, list[Callable[[list[bytes]], Awaitable[None]]]],
        ] = {}
        self._receive_tasks: dict[zmq.asyncio.Socket, asyncio.Task[None]] = {}
        self._transient: set[zmq.asyncio.Socket] = set()
        self._loop = asyncio.get_running_loop()
        self._thread = threading.get_ident()
        self.closed = False
        try:
            for topic, route in routes.items():
                self.add_route(topic, route)
        except BaseException:
            self.close()
            raise

    def add_route(self, topic: str, route: TransportConfig) -> None:
        if topic in self.routes and self.routes[topic] != route:
            msg = f"Cannot change ZeroMQ route {topic!r} after connection"
            raise SetupError(msg)
        for other in self.routes.values():
            if other.endpoint != route.endpoint:
                continue
            if route != other:
                msg = "Topics sharing a ZeroMQ endpoint need identical transport configuration"
                raise SetupError(msg)
        self.routes[topic] = route

    def configure_endpoint(self, route: TransportConfig) -> None:
        for address, current in self.routes.items():
            if current.endpoint != route.endpoint:
                continue
            subscriber = (route.endpoint, "subscriber") in self._sockets
            publisher = (route.endpoint, "publisher") in self._sockets
            pattern_changed = current.pattern != route.pattern
            subscriber_changed = subscriber and (
                pattern_changed or current.subscriber_bind != route.subscriber_bind
            )
            publisher_changed = publisher and (
                pattern_changed or current.publisher_bind != route.publisher_bind
            )
            if subscriber_changed or publisher_changed:
                msg = "Cannot change ZeroMQ endpoint configuration after creating sockets"
                raise SetupError(msg)
            self.routes[address] = route

    def route(self, topic: Destination) -> TransportConfig:
        try:
            return self.routes[address_of(topic)]
        except KeyError as exc:
            msg = f"Unknown ZeroMQ endpoint: {topic!r}; configure endpoint_aliases first"
            raise SetupError(msg) from exc

    def _check_owner(self) -> None:
        if self.closed:
            msg = "ZeroMQ connection is closed"
            raise IncorrectState(msg)
        if (
            self._thread != threading.get_ident()
            or self._loop is not asyncio.get_running_loop()
        ):
            msg = "ZeroMQ sockets must stay in their owning thread and event loop"
            raise IncorrectState(msg)

    def socket(self, topic: Destination, role: Role) -> zmq.asyncio.Socket:
        self._check_owner()
        route = self.route(topic)
        key = (route.endpoint, role)
        kind = _SOCKET_TYPES[route.pattern][role == "subscriber"]
        if existing := self._sockets.get(key):
            if kind == zmq.SUB:
                self._subscribe(existing, route.endpoint, topic)
            return existing
        sock = self.context.socket(kind)
        try:
            options = self._options.copy()
            if kind in {zmq.PUSH, zmq.REQ}:
                options.setdefault(zmq.IMMEDIATE, 1)
            for option, value in options.items():
                sock.setsockopt(option, value)
            bind = route.subscriber_bind if role == "subscriber" else route.publisher_bind
            if bind:
                sock.bind(route.endpoint)
            else:
                sock.connect(route.endpoint)
            if kind == zmq.SUB:
                self._subscribe(sock, route.endpoint, topic)
        except BaseException:
            sock.close(linger=0)
            raise
        if role == "request":
            self._transient.add(sock)
        else:
            self._sockets[key] = sock
        return sock

    def _subscribe(
        self, socket: zmq.asyncio.Socket, endpoint: str, topic: Destination
    ) -> None:
        prefix = message_topic(topic).encode()
        key = (endpoint, prefix)
        if key not in self._subscriptions:
            socket.setsockopt(zmq.SUBSCRIBE, prefix)
            self._subscriptions.add(key)

    def listen(
        self, topic: Destination, callback: Callable[[list[bytes]], Awaitable[None]]
    ) -> None:
        socket = self.socket(topic, "subscriber")
        callbacks = self._listeners.setdefault(socket, {}).setdefault(
            message_topic(topic).encode(), []
        )
        if callback not in callbacks:
            callbacks.append(callback)
        if socket not in self._receive_tasks:
            self._receive_tasks[socket] = asyncio.create_task(self._dispatch(topic))

    async def _dispatch(self, receiver_topic: Destination) -> None:
        route = self.route(receiver_topic)
        while not self.closed:
            socket = self._sockets[route.endpoint, "subscriber"]
            listeners = self._listeners.get(socket, {})
            if not listeners:
                return
            try:
                frames = await socket.recv_multipart()
            except zmq.Again:
                await asyncio.sleep(0)
                continue
            callbacks = [
                callback
                for prefix, handlers in listeners.items()
                if route.pattern != ZMQPattern.PUB_SUB
                or (frames and frames[0].startswith(prefix))
                for callback in handlers
            ]
            if route.pattern != ZMQPattern.PUB_SUB and callbacks:
                offset = self._delivery_offsets.get(socket, 0)
                self._delivery_offsets[socket] = offset + 1
                callbacks = [callbacks[offset % len(callbacks)]]
            for callback in callbacks:
                await callback(frames)

    async def unlisten(
        self, topic: Destination, callback: Callable[[list[bytes]], Awaitable[None]]
    ) -> None:
        endpoint = self.route(topic).endpoint
        socket = self._sockets.get((endpoint, "subscriber"))
        if socket is None:
            return
        listeners = self._listeners.get(socket, {})
        prefix = message_topic(topic).encode()
        callbacks = listeners.get(prefix, [])
        if callback in callbacks:
            callbacks.remove(callback)
        if not callbacks:
            listeners.pop(prefix, None)
            if (endpoint, prefix) in self._subscriptions:
                self._subscriptions.remove((endpoint, prefix))
                if not socket.closed:
                    socket.setsockopt(zmq.UNSUBSCRIBE, prefix)
        if not listeners:
            self._listeners.pop(socket, None)
            task = self._receive_tasks.pop(socket, None)
            if task and task is not asyncio.current_task():
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)

    def recover_receiver(self, topic: Destination) -> zmq.asyncio.Socket:
        route = self.route(topic)
        old = self._sockets.pop((route.endpoint, "subscriber"))
        if route.subscriber_bind and not old.closed:
            old.unbind(old.getsockopt_string(zmq.LAST_ENDPOINT))
        old.close(linger=0)
        new = self.socket(topic, "subscriber")
        self._delivery_offsets[new] = self._delivery_offsets.pop(old, 0)
        if old in self._listeners:
            self._listeners[new] = self._listeners.pop(old)
        if old in self._receive_tasks:
            self._receive_tasks[new] = self._receive_tasks.pop(old)
        return new

    def release(self, socket: zmq.asyncio.Socket) -> None:
        self._transient.discard(socket)
        socket.close(linger=0)

    def close(self) -> None:
        if self.closed:
            return
        self.closed = True
        for task in self._receive_tasks.values():
            task.cancel()
        self._receive_tasks.clear()
        self._listeners.clear()
        for socket in {*self._sockets.values(), *self._transient}:
            socket.close()
        self._sockets.clear()
        self._subscriptions.clear()
        self._delivery_offsets.clear()
        self._transient.clear()
        if self.owns_context:
            self.context.term()
