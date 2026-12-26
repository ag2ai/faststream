from typing import Any

from dirty_equals import IsStr

from .basic import AsyncAPI300Factory


class RouterTestcase(AsyncAPI300Factory):
    broker_class: Any
    router_class: Any
    publisher_class: Any
    route_class: Any

    def test_route_reply_address_description(self) -> None:
        async def handler() -> str: ...

        route = self.route_class(
            handler, "requests", title="RPC", reply_address_description="Caller inbox"
        )
        router = self.router_class(handlers=(route,))
        broker = self.broker_class(routers=(router,))

        doc = self.get_spec(broker).to_jsonable()
        reply = doc["operations"]["RPC"]["reply"]
        address = reply.get("address", doc["channels"]["RPC:Reply"])
        assert address["description"] == "Caller inbox"

    def test_delay_subscriber(self) -> None:
        broker = self.broker_class()

        async def handle(msg: Any) -> None: ...

        router = self.router_class(
            handlers=(self.route_class(handle, "test"),),
        )

        broker.include_router(router)

        schema = self.get_spec(broker).to_jsonable()

        payload = schema["components"]["schemas"]
        key = list(payload.keys())[0]  # ruff: ignore[unnecessary-iterable-allocation-for-first-element]
        assert payload[key]["title"] == key == "Handle:Message:Payload"

    def test_delay_publisher(self) -> None:
        broker = self.broker_class()

        async def handle(msg: Any) -> None: ...

        router = self.router_class(
            handlers=(
                self.route_class(
                    handle,
                    "test",
                    publishers=(self.publisher_class("test2", schema=int),),
                ),
            ),
        )

        broker.include_router(router)

        schema = self.get_spec(broker).to_jsonable()
        schemas = schema["components"]["schemas"]
        del schemas["Handle:Message:Payload"]

        for i, j in schemas.items():
            assert (
                i == j["title"] == IsStr(regex=r"test2[\w:]*:Publisher:Message:Payload")
            )
            assert j["type"] == "integer"

    def test_not_include(self) -> None:
        broker = self.broker_class()
        router = self.router_class(include_in_schema=False)

        @router.subscriber("test")
        @router.publisher("test")
        async def handle(msg: Any) -> None: ...

        broker.include_router(router)

        schema = self.get_spec(broker).to_jsonable()
        assert schema["channels"] == {}, schema["channels"]

    def test_not_include_in_method(self) -> None:
        broker = self.broker_class()
        router = self.router_class()

        @router.subscriber("test")
        @router.publisher("test")
        async def handle(msg: Any) -> None: ...

        broker.include_router(router, include_in_schema=False)

        schema = self.get_spec(broker).to_jsonable()
        assert schema["channels"] == {}, schema["channels"]

    def test_respect_subrouter(self) -> None:
        broker = self.broker_class()
        router = self.router_class()
        router2 = self.router_class(include_in_schema=False)

        @router2.subscriber("test")
        @router2.publisher("test")
        async def handle(msg: Any) -> None: ...

        router.include_router(router2)
        broker.include_router(router)

        schema = self.get_spec(broker).to_jsonable()

        assert schema["channels"] == {}, schema["channels"]

    def test_not_include_subrouter(self) -> None:
        broker = self.broker_class()
        router = self.router_class(include_in_schema=False)
        router2 = self.router_class()

        @router2.subscriber("test")
        @router2.publisher("test")
        async def handle(msg: Any) -> None: ...

        router.include_router(router2)
        broker.include_router(router)

        schema = self.get_spec(broker).to_jsonable()

        assert schema["channels"] == {}

    def test_not_include_subrouter_by_method(self) -> None:
        broker = self.broker_class()
        router = self.router_class()
        router2 = self.router_class()

        @router2.subscriber("test")
        @router2.publisher("test")
        async def handle(msg: Any) -> None: ...

        router.include_router(router2, include_in_schema=False)
        broker.include_router(router)

        schema = self.get_spec(broker).to_jsonable()

        assert schema["channels"] == {}

    def test_all_nested_routers_by_method(self) -> None:
        broker = self.broker_class()
        router = self.router_class()
        router2 = self.router_class()

        @router2.subscriber("test")
        @router2.publisher("test")
        async def handle(msg: Any) -> None: ...

        router.include_router(router2)
        broker.include_router(router, include_in_schema=False)

        schema = self.get_spec(broker).to_jsonable()

        assert schema["channels"] == {}

    def test_include_subrouter(self) -> None:
        broker = self.broker_class()
        router = self.router_class()
        router2 = self.router_class()

        @router2.subscriber("test")
        @router2.publisher("test")
        async def handle(msg: Any) -> None: ...

        router.include_router(router2)
        broker.include_router(router)

        schema = self.get_spec(broker).to_jsonable()

        assert len(schema["channels"]) == 3
