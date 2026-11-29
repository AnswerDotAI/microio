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

With `late_send="raise"` (default), sending after `close` raises `ClosedResourceError` and sending after the receiver loop closes raises `BrokenResourceError`; `late_send="drop"` counts and discards late sends. Invalid `late_send` values raise `ValueError`. Closing the channel causes `receive` to raise `EndOfStream` (ending `async for`), and `fail(exc)` delivers `exc` to the receiver.
"""
# - order: 3
# - title: Object channels

from __future__ import annotations

import asyncio, logging, threading
from collections import deque
from dataclasses import dataclass
from typing import Literal

from .scope import BrokenResourceError, ClosedResourceError, EndOfStream
from .task import checkpoint_if_cancelled

__all__ = ["create_channel", "ObjectSendChannel", "ObjectReceiveChannel", "ChannelStats"]

log = logging.getLogger("microio")
_closed = object()


class _ChannelState:
    def __init__(self, late_send: str = "raise"):
        if late_send not in {"raise", "drop"}: raise ValueError("late_send must be 'raise' or 'drop'")
        self.late_send = late_send
        self.loop = None
        self.q = None
        self.pending = deque()
        self.lock = threading.Lock()
        self.closed = False
        self.sent = 0
        self.received = 0
        self.dropped = 0

    def stats(self) -> ChannelStats:
        with self.lock:
            queued = self.q.qsize() if self.q is not None else len(self.pending)
            return ChannelStats(self.sent, self.received, self.dropped, queued, self.closed)


def create_channel(
    *,
    late_send: Literal["raise", "drop"] = "raise", # Behavior when sending after close or loop shutdown
) -> tuple[ObjectSendChannel, ObjectReceiveChannel]: # Matched `(send, receive)` channel endpoints
    "Create a thread-safe `(ObjectSendChannel, ObjectReceiveChannel)` pair."
    state = _ChannelState(late_send=late_send)
    return ObjectSendChannel(state), ObjectReceiveChannel(state)


class ObjectSendChannel:
    "Thread-safe sender endpoint paired with an `ObjectReceiveChannel`."

    def __init__(
        self,
        state: _ChannelState, # Shared internal channel state (create via `create_channel`)
    ):
        self._state = state

    def send_nowait(
        self,
        item, # Python object to enqueue for the receiver
    ) -> int | None: # Cumulative sent count, or `None` when dropped under `late_send="drop"`
        "Queue `item` from any thread without blocking, buffering until a loop is bound."
        st = self._state
        with st.lock:
            if st.closed:
                st.dropped += 1
                if st.late_send == "drop": return None
                raise ClosedResourceError("send on closed channel")
            st.sent += 1
            loop, q = st.loop, st.q
            if loop is None or q is None:
                st.pending.append(item)
                return st.sent
        try: loop.call_soon_threadsafe(q.put_nowait, item)
        except RuntimeError:
            with st.lock:
                st.dropped += 1
                if st.late_send == "drop": return None
            raise BrokenResourceError("receiver loop is closed")
        return st.sent

    def close(self) -> bool:
        "Close the channel once and wake the receiver with `EndOfStream`."
        return self._close(_closed)

    def fail(
        self,
        exc: BaseException, # Exception delivered to the receiver on its next `receive`
    ) -> bool: # `True` if this call closed the channel
        "Close the channel with a failure exception and wake the receiver."
        return self._close(exc)

    def _close(self, item):
        st = self._state
        with st.lock:
            if st.closed: return False
            st.closed = True
            loop, q = st.loop, st.q
            if loop is None or q is None:
                st.pending.append(item)
                return True
        try: loop.call_soon_threadsafe(q.put_nowait, item)
        except RuntimeError: pass
        return True

    @property
    def closed(self) -> bool:
        "Return `True` once the channel has been closed or failed."
        return self._state.closed

    def stats(self) -> ChannelStats:
        "Return a thread-safe `ChannelStats` snapshot of channel counters."
        return self._state.stats()


class ObjectReceiveChannel:
    "Async single-consumer receiver endpoint for objects sent from other threads or tasks."

    def __init__(
        self,
        state: _ChannelState, # Shared internal channel state (create via `create_channel`)
    ):
        self._state = state

    def bind(
        self,
        loop: asyncio.AbstractEventLoop | None = None, # Event loop to bind (defaults to current running loop)
    ) -> None:
        "Attach the channel to an event loop and flush any pre-bind pending items."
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
        checkpoint_if_cancelled()
        if item is _closed:
            st.q.put_nowait(_closed)
            raise EndOfStream
        if isinstance(item, BaseException):
            st.q.put_nowait(item)
            raise item
        with st.lock: st.received += 1
        return item

    def drain_nowait(
        self,
        max_items: int | None = None, # Maximum items to drain (`None` drains all currently queued items)
    ) -> list: # Drained items in FIFO order, stopping before any close/failure sentinel
        "Drain currently queued items without awaiting, preserving any close or failure sentinel."
        st = self._state
        if st.q is None: return []
        out = []
        while max_items is None or len(out) < max_items:
            try: item = st.q.get_nowait()
            except asyncio.QueueEmpty: return out
            if item is _closed:
                st.q.put_nowait(_closed)
                return out
            if isinstance(item, BaseException):
                st.q.put_nowait(item)
                return out
            out.append(item)
        return out

    def close(self) -> bool:
        "Close the channel from the receiver side."
        return ObjectSendChannel(self._state).close()

    def fail(
        self,
        exc: BaseException, # Exception delivered to any subsequent `receive`
    ) -> bool: # `True` if this call closed the channel
        "Fail the channel from the receiver side."
        return ObjectSendChannel(self._state).fail(exc)

    def __aiter__(self): return self

    async def __anext__(self):
        try: return await self.receive()
        except EndOfStream: raise StopAsyncIteration

    @property
    def closed(self) -> bool:
        "Return `True` once the channel has been closed or failed."
        return self._state.closed

    def stats(self) -> ChannelStats:
        "Return a thread-safe `ChannelStats` snapshot of channel counters."
        return self._state.stats()


@dataclass
class ChannelStats:
    "Point-in-time counters for an object channel."
    sent: int = 0     # Total items accepted by `send_nowait`
    received: int = 0 # Total items returned by `receive`
    dropped: int = 0  # Total late sends dropped or rejected
    queued: int = 0   # Items currently buffered in the queue
    closed: bool = False # Whether the channel has been closed or failed
