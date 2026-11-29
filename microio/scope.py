r"""Thread-safe one-shot close/failure state (`CloseScope`), in-flight work tracking (`WorkTracker`), and shared resource exceptions.

```{python}
scope = CloseScope()
assert scope.close("done") and not scope.close("again")
assert scope.closed and scope.reason == "done"

work = WorkTracker()
with work.track(): assert work.busy.is_set() and work.count == 1
assert not work.busy.is_set()
```
"""
# - order: 2
# - title: Close state and work tracking

import threading
from contextlib import contextmanager

__all__ = ["CloseScope", "WorkTracker", "ClosedResourceError", "BrokenResourceError", "EndOfStream"]


class CloseScope:
    """Thread-safe one-shot cooperative close and failure state.

    Only the first `close` or `fail` call records `reason` and `exc` and wakes threads blocked in `wait`.
    """

    def __init__(self):
        self._event = threading.Event()
        self._lock = threading.Lock()
        self.reason = None
        self.exc = None

    @property
    def closed(self) -> bool:
        "Return `True` once `close` or `fail` has been called."
        return self._event.is_set()

    @property
    def failed(self) -> bool:
        "Return `True` when the scope was closed with an exception."
        return self.exc is not None

    def close(
        self,
        reason: str | None = None,          # Optional human-readable close reason
        exc: BaseException | None = None,   # Optional failure exception causing the close
    ) -> bool: # `True` for the first caller that transitions the scope to closed
        "Close the scope once and wake all threads blocked in `wait`."
        with self._lock:
            if self._event.is_set(): return False
            self.reason = reason
            self.exc = exc
            self._event.set()
            return True

    def fail(
        self,
        exc: BaseException,        # Failure exception to record
        reason: str | None = None, # Optional reason (defaults to `str(exc)`)
    ) -> bool: # `True` for the first caller that transitions the scope to closed
        "Close the scope with a failure exception."
        return self.close(reason=reason or str(exc), exc=exc)

    def wait(
        self,
        timeout: float | None = None, # Maximum seconds to wait (`None` waits indefinitely)
    ) -> bool: # `True` if closed before timeout, else `False`
        "Block until the scope is closed or `timeout` expires."
        return self._event.wait(timeout=timeout)

    def raise_if_closed(self) -> None:
        "Raise `BrokenResourceError` if failed or `ClosedResourceError` if closed cleanly."
        if not self.closed: return
        if self.exc is not None: raise BrokenResourceError(self.reason or str(self.exc)) from self.exc
        raise ClosedResourceError(self.reason or "closed")


class WorkTracker:
    """Thread-safe in-flight work counter with a `busy` `threading.Event` view.

    `busy` stays set while `count > 0` and clears when `count` returns to zero.
    """

    def __init__(self):
        self._lock = threading.Lock()
        self.count = 0
        self.busy = threading.Event()

    @contextmanager
    def track(self):
        "Track one unit of in-flight work for the duration of the `with` block."
        self.add()
        try: yield
        finally: self.done()

    def add(self) -> None:
        "Increment the in-flight work count and set `busy`."
        with self._lock:
            self.count += 1
            self.busy.set()

    def done(self) -> None:
        "Decrement the in-flight work count and clear `busy` when it reaches zero."
        with self._lock:
            self.count -= 1
            if self.count == 0: self.busy.clear()


"""## Exceptions"""


class ClosedResourceError(RuntimeError):
    "Raised when an operation targets a closed channel or `CloseScope`."


class BrokenResourceError(RuntimeError):
    "Raised when an operation targets a failed `CloseScope` or a channel whose receiver loop closed."


class EndOfStream(Exception):
    "Raised by `ObjectReceiveChannel.receive` once the channel is closed and drained."
