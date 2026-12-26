r"""Thread-safe object channels moving Python values from any thread into an `asyncio` event loop.

Call `create_channel` to get a matched `(ObjectSendChannel, ObjectReceiveChannel)` pair. Producers can call `send_nowait` from any thread even before the event loop starts; items buffer in a queue and flush automatically when `bind` or the first `receive` attaches a loop.

```{python}
import threading

send, recv = create_channel()
def producer():
    for i in range(3): send.send_nowait(i)
    send.close()

t = threading.Thread(target=producer); t.start()
got = [item async for item in recv]
t.join()
assert got == [0, 1, 2]
```

Both endpoints expose `closed` and `stats()`. The first `close()` or `fail(exc)` returns `True` and wakes the receiver. After buffered items, `receive()` raises `EndOfStream` for a close or `exc` for a failure. Sending an exception with `send_nowait` delivers it as data.

With `late_send="raise"` (default), sending after `close` raises `ClosedResourceError` and sending after the receiver loop closes raises `BrokenResourceError`. With `late_send="drop"`, the channel counts and discards late sends. Invalid `late_send` values raise `ValueError`.
"""
# - order: 3
# - title: Object channels

from __future__ import annotations

import asyncio, threading
from dataclasses import dataclass
from typing import Literal

from .scope import BrokenResourceError, ClosedResourceError, EndOfStream
from .task import checkpoint_if_cancelled

__all__ = ["create_channel", "ObjectSendChannel", "ObjectReceiveChannel", "ChannelStats"]

_closed = object()


class _ChannelState:
    def __init__(self, late_send: str = "raise"):
        if late_send not in {"raise", "drop"}: raise ValueError("late_send must be 'raise' or 'drop'")
        self.late_send = late_send
        self.loop = None
        self.q = None
        self.pending = []
        self.lock = threading.Lock()
        self.terminal = None
        self.sent = 0
        self.received = 0
        self.dropped = 0

    def enqueue(self, item):
        "Schedule under the state lock so close cannot overtake a send."
        if self.q is None: self.pending.append(item)
        else: self.loop.call_soon_threadsafe(self.q.put_nowait, item)

    def requeue_terminal(self, item):
        if item is not _closed: return
        self.q.put_nowait(item)
        return self.terminal

    def stats(self) -> ChannelStats:
        with self.lock:
            queued = self.q.qsize() if self.q is not None else len(self.pending)
            return ChannelStats(self.sent, self.received, self.dropped, queued, self.terminal is not None)


def create_channel(*, late_send: Literal["raise", "drop"] = "raise") -> tuple[ObjectSendChannel, ObjectReceiveChannel]:
    "Create a thread-safe `(ObjectSendChannel, ObjectReceiveChannel)` pair (`late_send` controls sends after close)."
    state = _ChannelState(late_send=late_send)
    return ObjectSendChannel(state), ObjectReceiveChannel(state)


class _ChannelEnd:
    def __init__(self, state: _ChannelState): self._state = state

    def close(self) -> bool:
        "Close the channel once and wake the receiver with `EndOfStream`."
        return self._close(EndOfStream)

    def fail(self, exc: BaseException) -> bool:
        "Close the channel with a failure exception and wake the receiver. Return `True` if this call closed it."
        return self._close(exc)

    def _close(self, exc):
        st = self._state
        with st.lock:
            if self.closed: return False
            st.terminal = exc
            try: st.enqueue(_closed)
            except RuntimeError: pass
        return True

    @property
    def closed(self) -> bool: return self._state.terminal is not None
    def stats(self) -> ChannelStats: return self._state.stats()


class ObjectSendChannel(_ChannelEnd):
    "Thread-safe sender endpoint paired with an `ObjectReceiveChannel`."

    def send_nowait(self, item) -> int | None:
        "Queue `item` from any thread without blocking, returning cumulative sent count (or `None` if dropped under `late_send='drop'`)."
        st = self._state
        with st.lock:
            if self.closed:
                st.dropped += 1
                if st.late_send == "drop": return None
                raise ClosedResourceError("send on closed channel")
            try: st.enqueue(item)
            except RuntimeError:
                st.dropped += 1
                if st.late_send == "drop": return None
                raise BrokenResourceError("receiver loop is closed")
            st.sent += 1
            return st.sent


class ObjectReceiveChannel(_ChannelEnd):
    "Async single-consumer receiver endpoint for objects sent from other threads or tasks."

    def bind(self, loop: asyncio.AbstractEventLoop | None = None) -> None:
        "Attach the channel to `loop` (default current running loop) and flush any pre-bind pending items."
        st = self._state
        if loop is None: loop = asyncio.get_running_loop()
        with st.lock:
            if st.q is not None: return
            st.loop = loop
            st.q = asyncio.Queue()
            for item in st.pending: st.q.put_nowait(item)
            st.pending.clear()

    async def receive(self):
        "Await and return the next item, raising `EndOfStream` when closed or re-raising a `fail` exception."
        st = self._state
        if st.q is None: self.bind()
        checkpoint_if_cancelled()
        item = await st.q.get()
        exc = st.requeue_terminal(item)
        if exc is not None: raise exc
        with st.lock: st.received += 1
        return item

    def drain_nowait(self, max_items: int | None = None) -> list:
        "Drain up to `max_items` queued items without awaiting, preserving any close or failure sentinel."
        st = self._state
        if st.q is None: return []
        out = []
        while max_items is None or len(out) < max_items:
            try: item = st.q.get_nowait()
            except asyncio.QueueEmpty: break
            if st.requeue_terminal(item) is not None: break
            out.append(item)
        return out

    def __aiter__(self): return self

    async def __anext__(self):
        try: return await self.receive()
        except EndOfStream: raise StopAsyncIteration


@dataclass
class ChannelStats:
    "Point-in-time counters for an object channel."
    sent: int = 0     # Total items accepted by `send_nowait`
    received: int = 0 # Total items returned by `receive`
    dropped: int = 0  # Total late sends dropped or rejected
    queued: int = 0   # Items currently buffered in the queue
    closed: bool = False # Whether the channel has been closed or failed
