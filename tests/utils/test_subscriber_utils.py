import asyncio
import gc

import pytest

from faststream._internal.endpoint.subscriber.utils import MultiCancelScope, weak_method


@pytest.mark.asyncio()
class TestMultiCancelScope:
    async def test_cancels_active_scopes(self) -> None:
        multi = MultiCancelScope()
        entered = [asyncio.Event(), asyncio.Event()]
        exited: list[int] = []

        async def worker(idx: int) -> None:
            with multi():
                entered[idx].set()
                await asyncio.Event().wait()
            exited.append(idx)

        tasks = [asyncio.create_task(worker(0)), asyncio.create_task(worker(1))]
        await asyncio.gather(*(e.wait() for e in entered))
        assert len(multi.scopes) == 2

        multi.cancel()
        await asyncio.wait_for(asyncio.gather(*tasks), timeout=1.0)

        assert sorted(exited) == [0, 1]
        assert multi.cancelled
        assert not multi.scopes

    async def test_cancels_scope_entered_after_cancel(self) -> None:
        multi = MultiCancelScope()
        multi.cancel()

        reached_after_await = False
        with multi():
            await asyncio.sleep(10)
            reached_after_await = True

        assert not reached_after_await
        assert not multi.scopes


@pytest.mark.asyncio()
class TestWeakMethod:
    async def test_calls_bound_method(self) -> None:
        class Receiver:
            async def echo(self, value: int, *, factor: int = 1) -> int:
                return value * factor

        receiver = Receiver()
        wrapped = weak_method(receiver.echo)

        assert await wrapped(3, factor=4) == 12

    async def test_raises_reference_error_after_gc(self) -> None:
        class Receiver:
            async def ping(self) -> str:
                return "pong"

        receiver = Receiver()
        wrapped = weak_method(receiver.ping)

        del receiver
        gc.collect()

        with pytest.raises(ReferenceError):
            await wrapped()
