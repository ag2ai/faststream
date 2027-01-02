import asyncio


def pytest_asyncio_loop_factories() -> dict[str, type[asyncio.SelectorEventLoop]]:
    return {"selector": asyncio.SelectorEventLoop}
