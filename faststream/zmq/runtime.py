import asyncio
import math
import threading
from collections.abc import AsyncGenerator, Awaitable, Callable, Generator, Mapping
from contextlib import asynccontextmanager, contextmanager, suppress
from typing import Literal, TypeVar

import anyio
import zmq
import zmq.asyncio

from faststream.exceptions import IncorrectState, SetupError
from faststream.zmq.config import (
    Destination,
    RouteKey,
    TransportConfig,
    ZMQPattern,
    address_of,
    message_topic,
)

Role = Literal["publisher", "subscriber", "request"]
_T = TypeVar("_T")
_Callback = Callable[[list[bytes]], Awaitable[None]]
_StopSubscriber = Callable[[], Awaitable[None]]
_SOCKET_TYPES = {
    ZMQPattern.PUSH_PULL: (zmq.PUSH, zmq.PULL),
    ZMQPattern.PUB_SUB: (zmq.PUB, zmq.SUB),
    ZMQPattern.REQ_REP: (zmq.REQ, zmq.REP),
}


def validate_pattern(pattern: ZMQPattern, options: Mapping[int, int | bytes]) -> None:
    if pattern == ZMQPattern.PUB_SUB and options.get(zmq.CONFLATE):
        msg = "ZMQ_CONFLATE cannot preserve multipart PUB/SUB messages"
        raise SetupError(msg)


async def wait_for_socket(socket: zmq.asyncio.Socket, operation: Awaitable[_T]) -> _T:
    pending = asyncio.ensure_future(operation)
    try:
        if not pending.done():
            await asyncio.wait((pending,))
        if pending.cancelled() and socket.closed:
            msg = "ZeroMQ socket closed during operation"
            raise IncorrectState(msg)
        return pending.result()
    finally:
        pending.cancel()


class ZMQConnection:
    __slots__ = (
        "_addresses",
        "_bound",
        "_delivery_offsets",
        "_inproc_limit",
        "_inproc_requests",
        "_listeners",
        "_loop",
        "_manual_reads",
        "_manual_replies",
        "_options",
        "_pending_frames",
        "_pending_inproc",
        "_pending_requests",
        "_receive_tasks",
        "_recovering",
        "_request_trackers",
        "_sockets",
        "_subscribers",
        "_subscriptions",
        "_thread",
        "_transient",
        "closed",
        "context",
        "owns_context",
        "request_limiter",
        "routes",
    )

    def __init__(
        self,
        routes: Mapping[str, TransportConfig],
        *,
        context: zmq.asyncio.Context | None = None,
        socket_options: Mapping[int, int | bytes] | None = None,
        send_timeout: float = 5.0,
        max_requests: int = 100,
        pending_requests: list[tuple[str, zmq.MessageTracker]] | None = None,
    ) -> None:
        if send_timeout < 0 or not math.isfinite(send_timeout):
            msg = "ZeroMQ send_timeout must be finite and nonnegative"
            raise SetupError(msg)
        self.routes: dict[str, TransportConfig] = {}
        self._options: dict[int, int | bytes] = {
            zmq.SNDHWM: 1000,
            zmq.RCVHWM: 1000,
            zmq.SNDTIMEO: int(send_timeout * 1000),
            zmq.LINGER: 500,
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
        self.request_limiter = asyncio.Semaphore(max_requests)
        self._bound: set[zmq.asyncio.Socket] = set()
        self._delivery_offsets: dict[str, int] = {}
        self._sockets: dict[tuple[str, Role], zmq.asyncio.Socket] = {}
        self._manual_reads: set[str] = set()
        self._manual_replies: set[str] = set()
        self._pending_frames: dict[str, list[bytes]] = {}
        self._addresses: dict[str, set[str]] = {}
        self._subscriptions: set[tuple[str, bytes]] = set()
        self._listeners: dict[str, dict[bytes, list[_Callback]]] = {}
        self._receive_tasks: dict[str, asyncio.Task[None]] = {}
        self._recovering: dict[str, asyncio.Event] = {}
        self._subscribers: dict[str, set[_StopSubscriber]] = {}
        self._transient: dict[zmq.asyncio.Socket, str] = {}
        self._inproc_limit = min(
            max_requests, max(1, self.context.get(zmq.MAX_SOCKETS) // 4)
        )
        self._inproc_requests: dict[str, list[zmq.asyncio.Socket]] = {}
        self._pending_requests = pending_requests if pending_requests is not None else []
        self._request_trackers: dict[
            zmq.asyncio.Socket, tuple[str, zmq.MessageTracker]
        ] = {}
        self._pending_inproc: set[zmq.asyncio.Socket] = set()
        self._loop = asyncio.get_running_loop()
        self._thread = threading.get_ident()
        self.closed = False
        try:
            for topic, route in routes.items():
                self.add_route(topic, route)
        except BaseException:
            self.close()
            raise

    @contextmanager
    def _registering_routes(
        self, *, temporary: bool = False
    ) -> Generator[None, None, None]:
        self._check_open()
        routes = self.routes.copy()
        addresses = {key: value.copy() for key, value in self._addresses.items()}
        restore = True
        try:
            yield
            restore = temporary
        finally:
            if restore:
                self.routes = routes
                self._addresses = addresses

    def add_route(self, topic: str, route: TransportConfig) -> None:
        self._check_open()
        if topic in self.routes and self.routes[topic] != route:
            msg = f"Cannot change ZeroMQ route {topic!r} after connection"
            raise SetupError(msg)
        addresses = self._addresses.setdefault(route.endpoint, set())
        if addresses and self.routes[next(iter(addresses))] != route:
            msg = (
                "Topics sharing a ZeroMQ endpoint need identical transport configuration"
            )
            raise SetupError(msg)
        addresses.add(topic)
        self.routes[topic] = route

    def configure_endpoint(self, route: TransportConfig) -> None:
        self._check_open()
        for address in self._addresses.get(route.endpoint, ()):
            current = self.routes[address]
            subscriber = (
                route.endpoint,
                "subscriber",
            ) in self._sockets or route.endpoint in self._recovering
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
        address = address_of(topic)
        if address in self.routes:
            return self.routes[address]
        if aliases := self._addresses.get(address):
            return self.routes[next(iter(aliases))]
        msg = f"Unknown ZeroMQ endpoint: {topic!r}; configure endpoint_aliases first"
        raise SetupError(msg)

    def _check_open(self) -> None:
        if self.closed:
            msg = "ZeroMQ connection is closed"
            raise IncorrectState(msg)
        self._check_owner()

    def _check_owner(self) -> None:
        if (
            self._thread != threading.get_ident()
            or self._loop is not asyncio.get_running_loop()
        ):
            msg = "ZeroMQ sockets must stay in their owning thread and event loop"
            raise IncorrectState(msg)

    def socket(self, topic: Destination, role: Role) -> zmq.asyncio.Socket:
        self._check_open()
        route = self.route(topic)
        if role == "request":
            return self.request_socket(route)
        if role == "publisher" and route.pattern == ZMQPattern.REQ_REP:
            route.validate_request()
        key = (route.endpoint, role)
        if role == "subscriber" and route.endpoint in self._recovering:
            msg = f"ZeroMQ receiver at {route.endpoint!r} is recovering"
            raise IncorrectState(msg)
        if existing := self._sockets.get(key):
            if role == "subscriber" and isinstance(topic, RouteKey):
                self._subscribe(existing, route.endpoint, topic)
            return existing
        sock = self._open_socket(topic, role, route)
        self._sockets[key] = sock
        return sock

    def _check_pattern(self, endpoint: str, pattern: ZMQPattern) -> None:
        if pattern == ZMQPattern.REQ_REP:
            return
        validate_pattern(pattern, self._options)
        self._discard_completed_requests(endpoint)
        if endpoint in self._inproc_requests or endpoint in self._transient.values():
            msg = f"Cannot change the pattern at {endpoint!r} while a request is pending"
            raise SetupError(msg)

    def _discard_completed_requests(self, endpoint: str) -> None:
        if sockets := self._inproc_requests.get(endpoint):
            for socket in sockets.copy():
                if int(socket.getsockopt(zmq.EVENTS)) & (zmq.POLLIN | zmq.POLLOUT):
                    sockets.remove(socket)
                    self.release(socket)
            if not sockets:
                del self._inproc_requests[endpoint]

    async def _check_inproc_capacity(self, endpoint: str) -> None:
        while self._pending_requests:
            self._pending_requests[:] = [
                (address, tracker)
                for address, tracker in self._pending_requests
                if not tracker.done
            ]
            if not any(address == endpoint for address, _ in self._pending_requests):
                break
            await asyncio.sleep(0.01)
            self._check_open()
        available = (
            self._inproc_limit - len(self._pending_inproc) - len(self._pending_requests)
        )
        if sum(map(len, self._inproc_requests.values())) < available:
            return
        for address in tuple(self._inproc_requests):
            self._discard_completed_requests(address)
        if sum(map(len, self._inproc_requests.values())) < available:
            return
        msg = "Too many pending inproc requests. Start the REP peers before sending new requests."
        raise IncorrectState(msg)

    def _take_pending_request(self, endpoint: str) -> zmq.asyncio.Socket | None:
        self._discard_completed_requests(endpoint)
        if idle := self._inproc_requests.get(endpoint):
            socket = idle.pop()
            if not idle:
                del self._inproc_requests[endpoint]
            self._transient[socket] = endpoint
            return socket
        return None

    @asynccontextmanager
    async def _request(
        self, route: TransportConfig, frames: list[bytes]
    ) -> AsyncGenerator[zmq.asyncio.Socket, None]:
        self._check_open()
        endpoint = route.endpoint
        receiver = (endpoint, "subscriber")
        while recovery := self._recovering.get(endpoint):
            await recovery.wait()
            self._check_open()
            if receiver not in self._sockets and endpoint not in self._recovering:
                msg = f"ZeroMQ receiver at {endpoint!r} did not recover"
                raise IncorrectState(msg)
        external = endpoint.startswith("inproc://") and receiver not in self._sockets
        socket = self._take_pending_request(endpoint)
        if socket is None:
            if external:
                await self._check_inproc_capacity(endpoint)
            socket = self.request_socket(route, retry=external)
        if external:
            self._pending_inproc.add(socket)
        try:
            if (
                external
                and not self.owns_context
                and socket not in self._request_trackers
            ):
                frame = zmq.Frame(frames[0], copy=False, track=True)
                self._request_trackers[socket] = endpoint, frame.tracker
                await wait_for_socket(socket, socket.send_multipart([frame], copy=False))
                del frame
            else:
                await wait_for_socket(socket, socket.send_multipart(frames))
            if external and int(socket.getsockopt(zmq.EVENTS)) & zmq.POLLOUT:
                self._pending_inproc.discard(socket)
                self._request_trackers.pop(socket, None)
            yield socket
            self._request_trackers.pop(socket, None)
        except BaseException:
            if socket in self._pending_inproc and not socket.closed:
                self._inproc_requests.setdefault(endpoint, []).append(socket)
                self._transient.pop(socket, None)
            raise
        finally:
            self._pending_inproc.discard(socket)
            if socket in self._transient:
                self.release(socket)

    def request_socket(
        self, route: TransportConfig, *, retry: bool = False
    ) -> zmq.asyncio.Socket:
        self._check_open()
        route.validate_request()
        sock = self._open_socket(route.endpoint, "request", route, retry=retry)
        self._transient[sock] = route.endpoint
        return sock

    def reset_publisher(self, endpoint: str) -> None:
        self._check_open()
        address = (
            endpoint
            if endpoint.startswith("inproc://")
            else self.route(endpoint).endpoint
        )
        for idle in self._inproc_requests.pop(address, ()):
            self.release(idle)
        key: tuple[str, Role] = (address, "publisher")
        if (socket := self._sockets.get(key)) is None:
            return
        if address.startswith("inproc://") and socket in self._bound:
            msg = "Cannot reset a bound inproc publisher without disconnecting receivers"
            raise IncorrectState(msg)
        del self._sockets[key]
        self._close_socket(socket, linger=0)

    def _open_socket(
        self,
        topic: Destination,
        role: Role,
        route: TransportConfig,
        *,
        retry: bool = False,
    ) -> zmq.asyncio.Socket:
        self._check_pattern(route.endpoint, route.pattern)
        kind = _SOCKET_TYPES[route.pattern][role == "subscriber"]
        sock = self.context.socket(kind)
        try:
            options = self._options.copy()
            if kind in {zmq.PUSH, zmq.REQ}:
                options.setdefault(zmq.IMMEDIATE, 1)
            if retry:
                options[zmq.SNDHWM] = 1
                options[zmq.REQ_RELAXED] = 1
                options[zmq.REQ_CORRELATE] = 1
            for option, value in options.items():
                sock.setsockopt(option, value)
            bind = route.subscriber_bind if role == "subscriber" else route.publisher_bind
            if bind:
                sock.bind(route.endpoint)
                self._bound.add(sock)
            else:
                sock.connect(route.endpoint)
            if kind == zmq.SUB:
                self._subscribe(sock, route.endpoint, topic)
        except BaseException:
            self._close_socket(sock, linger=0)
            raise
        return sock

    def _close_socket(
        self, socket: zmq.asyncio.Socket, *, linger: int | None = None
    ) -> None:
        if (tracked := self._request_trackers.pop(socket, None)) and not tracked[1].done:
            self._pending_requests.append(tracked)
        if socket in self._bound:
            self._bound.remove(socket)
            if not socket.closed:
                with suppress(zmq.ZMQError):
                    socket.unbind(socket.getsockopt_string(zmq.LAST_ENDPOINT))
        socket.close(linger=linger)

    def _subscribe(
        self, socket: zmq.asyncio.Socket, endpoint: str, topic: Destination
    ) -> None:
        prefix = topic.topic.encode() if isinstance(topic, RouteKey) else b""
        key = (endpoint, prefix)
        if key not in self._subscriptions:
            socket.setsockopt(zmq.SUBSCRIBE, prefix)
            self._subscriptions.add(key)

    def _check_manual_reply(self, endpoint: str) -> None:
        self._check_open()
        if endpoint in self._manual_replies:
            socket = self._sockets.get((endpoint, "subscriber"))
            if (
                socket is not None
                and not socket.closed
                and int(socket.getsockopt(zmq.EVENTS)) & zmq.POLLOUT
            ):
                msg = "Send the pending REP reply or stop the manual subscriber first"
                raise SetupError(msg)
            self._manual_replies.discard(endpoint)

    def register_subscriber(
        self, topic: Destination, stop: _StopSubscriber
    ) -> zmq.asyncio.Socket:
        endpoint = self.route(topic).endpoint
        if endpoint in self._manual_reads:
            msg = "Cannot share a ZeroMQ receiver during a manual read"
            raise SetupError(msg)
        self._check_manual_reply(endpoint)
        socket = self.socket(topic, "subscriber")
        self._subscribers.setdefault(endpoint, set()).add(stop)
        return socket

    @contextmanager
    def manual_read(self, topic: Destination) -> Generator[None, None, None]:
        route = self.route(topic)
        endpoint = route.endpoint
        if len(self._subscribers[endpoint]) != 1 or endpoint in self._manual_reads:
            msg = "Manual PULL and REP reads require an exclusive receiver"
            raise SetupError(msg)
        self._check_manual_reply(endpoint)
        self._manual_reads.add(endpoint)
        try:
            yield
        finally:
            self._manual_reads.discard(endpoint)

    async def receive(self, topic: Destination) -> list[bytes] | None:
        route = self.route(topic)
        frames = await self._receive_frames(
            route, self.socket(topic, "subscriber"), manual=True
        )
        if frames is not None and route.pattern == ZMQPattern.REQ_REP:
            self._manual_replies.add(route.endpoint)
        return frames

    async def _receive_frames(
        self, route: TransportConfig, socket: zmq.asyncio.Socket, *, manual: bool = False
    ) -> list[bytes] | None:
        endpoint = route.endpoint
        if endpoint in self._pending_frames:
            return self._pending_frames.pop(endpoint)
        pending = asyncio.ensure_future(socket.recv_multipart())
        try:
            if not pending.done():
                await asyncio.wait((pending,))
            if pending.cancelled() and socket.closed:
                return None
            return pending.result()
        except asyncio.CancelledError:
            if (
                not socket.closed
                and pending.done()
                and not pending.cancelled()
                and pending.exception() is None
            ):
                if manual and route.pattern == ZMQPattern.REQ_REP:
                    with anyio.CancelScope(shield=True):
                        await self.recover_receiver(endpoint)
                else:
                    self._pending_frames[endpoint] = pending.result()
            raise
        finally:
            pending.cancel()

    def return_pending(self, topic: Destination, frames: list[bytes]) -> None:
        self._pending_frames[self.route(topic).endpoint] = frames

    def unregister_subscriber(self, topic: Destination, stop: _StopSubscriber) -> None:
        endpoint = self.route(topic).endpoint
        subscribers = self._subscribers.get(endpoint)
        if subscribers and stop in subscribers:
            subscribers.remove(stop)
            if not subscribers:
                del self._subscribers[endpoint]
                self._manual_replies.discard(endpoint)
                self._pending_frames.pop(endpoint, None)
                socket = self._sockets.pop((endpoint, "subscriber"), None)
                if socket is not None:
                    self._close_socket(socket)
                if endpoint.startswith("inproc://") and self.route(topic).subscriber_bind:
                    publisher = self._sockets.pop((endpoint, "publisher"), None)
                    if publisher is not None:
                        self._close_socket(publisher)
                self._subscriptions = {
                    key for key in self._subscriptions if key[0] != endpoint
                }

    def listen(self, topic: Destination, callback: _Callback) -> None:
        self.socket(topic, "subscriber")
        endpoint = self.route(topic).endpoint
        callbacks = self._listeners.setdefault(endpoint, {}).setdefault(
            message_topic(topic).encode(), []
        )
        if callback not in callbacks:
            callbacks.append(callback)
        if endpoint not in self._receive_tasks:
            self._receive_tasks[endpoint] = asyncio.create_task(self._dispatch(topic))

    async def _dispatch(self, receiver_topic: Destination) -> None:
        route = self.route(receiver_topic)
        try:
            await self._receive_loop(route)
        finally:
            if self._receive_tasks.get(route.endpoint) is asyncio.current_task():
                if self._listeners.get(route.endpoint):
                    await self._stop_subscribers(route.endpoint)
                else:
                    self._receive_tasks.pop(route.endpoint, None)

    async def _stop_subscribers(self, endpoint: str) -> None:
        self._delivery_offsets.pop(endpoint, None)
        self._receive_tasks.pop(endpoint, None)
        self._listeners.pop(endpoint, None)
        subscribers = tuple(self._subscribers.get(endpoint, ()))
        await asyncio.gather(*(stop() for stop in subscribers))

    async def _receive_loop(self, route: TransportConfig) -> None:
        while self._receive_tasks.get(route.endpoint) is asyncio.current_task():
            socket = self._sockets.get((route.endpoint, "subscriber"))
            if socket is None:
                return
            listeners = self._listeners.get(route.endpoint, {})
            if not listeners:
                return
            try:
                if route.pattern == ZMQPattern.PUB_SUB:
                    frames = await socket.recv_multipart()
                else:
                    received = await self._receive_frames(route, socket)
                    if received is None:
                        return
                    if not listeners:
                        self._pending_frames[route.endpoint] = received
                        return
                    frames = received
            except zmq.Again:
                await asyncio.sleep(0.01)
                continue
            callbacks = [
                callback
                for prefix, handlers in listeners.items()
                if route.pattern != ZMQPattern.PUB_SUB
                or (frames and frames[0].startswith(prefix))
                for callback in handlers
            ]
            if route.pattern != ZMQPattern.PUB_SUB and callbacks:
                offset = self._delivery_offsets.get(route.endpoint, 0)
                self._delivery_offsets[route.endpoint] = offset + 1
                callbacks = [callbacks[offset % len(callbacks)]]
            for callback in callbacks:
                await callback(frames.copy() if len(callbacks) > 1 else frames)
            if route.pattern == ZMQPattern.PUB_SUB:
                await asyncio.sleep(0)

    def unlisten(self, topic: Destination, callback: _Callback) -> None:
        endpoint = self.route(topic).endpoint
        listeners = self._listeners.get(endpoint)
        if not listeners:
            return
        prefix = message_topic(topic).encode()
        callbacks = listeners.get(prefix, [])
        if callback in callbacks:
            callbacks.remove(callback)
        if not callbacks:
            listeners.pop(prefix, None)
            if (endpoint, prefix) in self._subscriptions:
                self._subscriptions.remove((endpoint, prefix))
                socket = self._sockets.get((endpoint, "subscriber"))
                if socket is not None and not socket.closed:
                    socket.setsockopt(zmq.UNSUBSCRIBE, prefix)

    def has_shared_receiver(self, topic: Destination) -> bool:
        endpoint = self.route(topic).endpoint
        return endpoint in self._receive_tasks and bool(self._subscribers.get(endpoint))

    async def stop_listener(self, topic: Destination) -> None:
        endpoint = self.route(topic).endpoint
        if not self._listeners.get(endpoint):
            self._listeners.pop(endpoint, None)
            self._delivery_offsets.pop(endpoint, None)
            task = self._receive_tasks.pop(endpoint, None)
            if task and task is not asyncio.current_task():
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)

    async def recover_receiver(self, topic: Destination) -> zmq.asyncio.Socket | None:
        route = self.route(topic)
        endpoint = route.endpoint
        key: tuple[str, Role] = (endpoint, "subscriber")
        self._check_open()
        old = self._sockets.pop(key)
        self._manual_replies.discard(endpoint)
        recovery = self._recovering[endpoint] = asyncio.Event()
        try:
            self._close_socket(old, linger=0)
            new = await self._reopen_receiver(topic, route)
        except zmq.ZMQError:
            await self._stop_subscribers(endpoint)
            raise
        else:
            if new is not None:
                self._sockets[key] = new
            return new
        finally:
            self._recovering.pop(endpoint, None)
            recovery.set()

    async def _reopen_receiver(
        self, topic: Destination, route: TransportConfig
    ) -> zmq.asyncio.Socket | None:
        deadline = self._loop.time() + 0.1
        while route.endpoint in self._subscribers:
            self._check_open()
            try:
                return self._open_socket(topic, "subscriber", route)
            except zmq.ZMQError as exc:
                if (
                    not route.subscriber_bind
                    or exc.errno != zmq.EADDRINUSE
                    or self._loop.time() >= deadline
                ):
                    raise
                await asyncio.sleep(0.005)
        return None

    def release(self, socket: zmq.asyncio.Socket) -> None:
        self._check_owner()
        self._transient.pop(socket, None)
        self._close_socket(socket, linger=0)

    async def aclose(self) -> None:
        if self._close_sockets() and self.owns_context:
            await asyncio.to_thread(self.context.term)

    def close(self) -> None:
        if self._close_sockets() and self.owns_context:
            self.context.term()

    def _close_sockets(self) -> bool:
        if self.closed:
            return False
        self._check_owner()
        self.closed = True
        for task in self._receive_tasks.values():
            task.cancel()
        self._receive_tasks.clear()
        for recovery in self._recovering.values():
            recovery.set()
        self._recovering.clear()
        self._manual_replies.clear()
        self._subscribers.clear()
        self._pending_frames.clear()
        self._listeners.clear()
        for sockets in self._inproc_requests.values():
            for socket in sockets:
                self._close_socket(socket, linger=0)
        self._inproc_requests.clear()
        self._pending_inproc.clear()
        for socket in {*self._sockets.values(), *self._transient}:
            self._close_socket(socket)
        self._sockets.clear()
        self._subscriptions.clear()
        self._delivery_offsets.clear()
        self._transient.clear()
        return True
