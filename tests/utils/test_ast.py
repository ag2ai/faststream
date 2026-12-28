from typing import Any

import pytest
from typing_extensions import Self

from faststream._internal.testing.ast import is_contains_context_name


class Context:
    def __enter__(self) -> Self:
        return self

    def __exit__(self, *args: Any) -> None:
        pass

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *args: Any) -> None:
        pass


class A(Context):
    def __init__(self) -> None:
        self.contains = is_contains_context_name(self.__class__.__name__, B.__name__)


class B(Context):
    def __init__(self) -> None:
        pass


class SubA(A):
    """Mirrors a concrete ``TestBroker`` subclass that delegates to ``super``.

    The extra ``__init__`` frame must not break context-name detection.
    """

    def __init__(self) -> None:
        super().__init__()


def test_base() -> None:
    with A() as a, B():
        assert a.contains


@pytest.mark.asyncio()
async def test_base_async() -> None:
    async with A() as a, B():
        assert a.contains


def test_nested() -> None:
    with A() as a, B():
        assert a.contains


@pytest.mark.asyncio()
async def test_nested_async() -> None:
    async with A() as a, B():
        assert a.contains


@pytest.mark.asyncio()
async def test_async_A() -> None:  # ruff: ignore[non-lowercase-function-name]
    async with A() as a:
        with B():
            assert a.contains


@pytest.mark.asyncio()
async def test_async_B() -> None:  # ruff: ignore[non-lowercase-function-name]
    with A() as a:
        async with B():
            assert a.contains


def test_base_invalid() -> None:
    with B(), B(), A() as a:
        assert not a.contains


def test_nested_invalid() -> None:
    with B(), A() as a:
        assert not a.contains


def test_subclass_init_chain() -> None:
    with SubA() as a, B():
        assert a.contains


@pytest.mark.asyncio()
async def test_subclass_init_chain_async() -> None:
    async with SubA() as a, B():
        assert a.contains


def test_subclass_init_chain_invalid() -> None:
    with B(), SubA() as a:
        assert not a.contains


def test_not_broken() -> None:
    with A() as a, B():
        assert a.contains

        # test ast processes another context correctly
        with pytest.raises(ValueError):  # ruff: ignore[pytest-raises-too-broad]
            raise ValueError
