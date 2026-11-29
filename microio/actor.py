r"""Thread-safe mailboxes, priority queues with pause floors, and serialized async actor loops.

`Mailbox` wraps a channel pair (`late_send="drop"`) behind a single object, `PriorityMailbox` adds priority ordering and a pause `floor`, and `ActorCore` drives an async handler over a mailbox with optional per-message concurrency.

```{python}
seen = []
async def handle(msg, release):
    seen.append(msg)
    release()

actor = ActorCore(handle, concurrent=True)
actor.submit("a"); actor.submit("b"); actor.close()
await actor.run()
assert seen == ["a", "b"]
```
"""
# - order: 4
# - title: Mailboxes and actors

from __future__ import annotations

import heapq, inspect
from typing import Literal

from .channel import create_channel
from .scope import EndOfStream
from .task import create_task_group

__all__ = ["Mailbox", "PriorityMailbox", "ActorCore"]

_poke = object()
_nothing = object()


class Mailbox:
    'Single-object wrapper around a thread-safe object channel pair (`late_send="drop"` by default).'

    def __init__(
        self,
        *,
        late_send: Literal["raise", "drop"] = "drop", # Behavior when submitting after close or loop shutdown
    ):
        self.send, self.receive = create_channel(late_send=late_send)

    def bind(
        self,
        loop=None, # Event loop to attach (defaults to current running loop)
    ) -> None:
        "Bind the underlying receive channel to an event loop and flush pending items."
        self.receive.bind(loop)

    def submit(
        self,
        item, # Message to enqueue from any thread
    ) -> int | None: # Cumulative sent count, or `None` when dropped
        "Queue `item` from any thread (also aliased as `put`)."
        return self.send.send_nowait(item)

    put = submit

    async def get(self):
        "Await and return the next queued item, raising `EndOfStream` when closed."
        return await self.receive.receive()

    def close(self) -> bool:
        "Close the mailbox once and wake a waiting consumer."
        return self.send.close()

    def fail(
        self,
        exc: BaseException, # Exception delivered to the consumer
    ) -> bool: # `True` if this call closed the mailbox
        "Fail the mailbox with `exc` and wake a waiting consumer."
        return self.send.fail(exc)

    def drain_nowait(
        self,
        max_items: int | None = None, # Maximum items to drain (`None` drains all)
    ) -> list: # Drained items in FIFO order
        "Drain currently queued items without awaiting."
        return self.receive.drain_nowait(max_items=max_items)

    def __aiter__(self): return self.receive.__aiter__()


class PriorityMailbox(Mailbox):
    """Mailbox yielding the highest-priority item first (FIFO within a level), with a `floor` that parks lower-priority items.

    Items pass through `gate(item)` in arrival order before entering the priority heap; returning `False` consumes and discards the item.
    """

    def __init__(
        self,
        key=None,  # `key(item)` returns numeric priority (default `0`); higher values are served first
        gate=None, # Optional `gate(item)` predicate called in arrival order; `False` drops the item
        **kw,      # Forwarded to `Mailbox.__init__` (e.g. `late_send`)
    ):
        super().__init__(**kw)
        self.key = key or (lambda item: 0)
        self.gate = gate
        self._heap, self._seq, self._floor = [], 0, None

    @property
    def floor(self):
        "Minimum exclusive priority threshold; items with `key(item) <= floor` stay parked until `floor` is lowered or set to `None`."
        return self._floor

    @floor.setter
    def floor(self, v):
        "Yield only items with priority strictly above `v` (`None` lifts the floor). Set from the receive loop's own thread."
        self._floor = v
        self.send.send_nowait(_poke)  # wake a parked `get`; drops silently if closed

    def _push(self, item):
        if item is _poke: return
        if self.gate is not None and not self.gate(item): return
        self._seq += 1
        heapq.heappush(self._heap, (-self.key(item), self._seq, item))

    def _pop(self):
        if not self._heap: return _nothing
        prio = -self._heap[0][0]
        if self._floor is not None and prio <= self._floor: return _nothing
        return heapq.heappop(self._heap)[2]

    async def get(self):
        "Await and return the highest-priority item strictly above `floor`."
        while True:
            for item in self.receive.drain_nowait(): self._push(item)
            if (got := self._pop()) is not _nothing: return got
            self._push(await self.receive.receive())

    def drain_nowait(
        self,
        max_items: int | None = None, # Maximum items to drain (`None` drains all)
    ) -> list: # Drained items in priority order
        "Drain queued items in priority order, ignoring `floor` for teardown and aborts."
        for item in self.receive.drain_nowait(): self._push(item)
        out = []
        while self._heap and (max_items is None or len(out) < max_items): out.append(heapq.heappop(self._heap)[2])
        return out

    def __aiter__(self): return self

    async def __anext__(self):
        try: return await self.get()
        except EndOfStream: raise StopAsyncIteration from None


class ActorCore:
    """Serialized async handler loop over a `Mailbox`.

    By default, `run` awaits `handler(item)` one message at a time. With `concurrent=True`, each item runs in a `TaskGroup` task as `handler(item, release)` so the handler can preserve ordering during setup and call `release()` to let the next item start before slow I/O finishes.
    """

    def __init__(
        self,
        handler,                        # Sync or async `handler(item)`, or `handler(item, release)` when `concurrent=True`
        *,
        mailbox: Mailbox | None = None, # Backing `Mailbox` or `PriorityMailbox` (creates a default `Mailbox` when `None`)
        concurrent: bool = False,       # Run each item in a task; `release()` lets the next item start early
    ):
        self.handler = handler
        self.concurrent = concurrent
        self.mailbox = mailbox or Mailbox()

    def bind(
        self,
        loop=None, # Event loop to attach (defaults to current running loop)
    ) -> None:
        "Bind the actor's mailbox to an event loop."
        self.mailbox.bind(loop)

    def submit(
        self,
        item, # Message to enqueue from any thread
    ) -> int | None: # Cumulative sent count, or `None` when dropped
        "Submit `item` to the actor's mailbox from any thread."
        return self.mailbox.submit(item)

    def close(self) -> bool:
        "Close the mailbox so `run` exits after draining queued items."
        return self.mailbox.close()

    def fail(
        self,
        exc: BaseException, # Exception delivered to `run`
    ) -> bool: # `True` if this call closed the mailbox
        "Fail the mailbox with `exc`."
        return self.mailbox.fail(exc)

    def drain_nowait(
        self,
        max_items: int | None = None, # Maximum items to drain (`None` drains all)
    ) -> list: # Drained items
        "Drain queued items from the mailbox without awaiting."
        return self.mailbox.drain_nowait(max_items=max_items)

    async def run(
        self,
        *,
        bind: bool = True, # Bind the mailbox to the running loop before consuming
    ) -> None:
        "Consume items from `mailbox` until it closes, invoking `handler` for each."
        if bind: self.bind()
        if not self.concurrent:
            async for item in self.mailbox: await self.handle(item)
            return
        async with create_task_group() as tg:
            async for item in self.mailbox: await tg.start(self._handle_release, item)

    async def _handle_release(self, item, *, task_status):
        "Run `handler(item, release)`; the next item is processed once `release()` is called or the handler returns."
        def release():
            if not task_status.started_called: task_status.started()
        try:
            res = self.handler(item, release)
            if inspect.isawaitable(res): await res
        finally: release()

    async def handle(
        self,
        item, # Message to pass to `handler`
    ) -> None:
        "Invoke `handler(item)`, awaiting the return value when awaitable."
        res = self.handler(item)
        if inspect.isawaitable(res): await res
