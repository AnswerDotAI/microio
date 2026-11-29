r"""Thread-safe request/reply waiter tracking that wakes blocked callers on response, timeout, or transport failure.

Use `RequestRegistry.request` from a calling thread to register a key, invoke `send(reply)`, and block for the answer. From the reader or handler thread, call `resolve`, `fail`, or `fail_all` (on transport loss) so waiting threads never hang.

```{python}
import threading

reg = RequestRegistry()
def responder(reply): threading.Thread(target=lambda: reply.resolve("ok")).start()
assert reg.request("req-1", responder, timeout=2.0) == "ok"
```

`register` raises `KeyError` when `key` is already pending, and `wait` raises `TimeoutError` if no reply arrives before `timeout` (or re-raises any exception delivered via `fail` or `fail_all`).
"""
# - order: 6
# - title: Request registry

from __future__ import annotations

import queue, threading
from collections.abc import Hashable

__all__ = ["RequestRegistry", "ReplyHandle"]


class RequestRegistry:
    "Map pending request keys to single-slot `queue.Queue` waiters across threads."

    def __init__(self):
        self._lock = threading.Lock()
        self._pending = {}

    def __len__(self) -> int:
        with self._lock: return len(self._pending)

    def __contains__(self, key: Hashable) -> bool:
        with self._lock: return key in self._pending

    @property
    def pending(self) -> dict:
        "Snapshot dict mapping currently pending keys to their waiter queues."
        with self._lock: return dict(self._pending)

    def request(
        self,
        key: Hashable,                # Unique correlation key for the request
        send,                         # Callable invoked as `send(reply)` after registration
        timeout: float | None = None, # Maximum seconds to wait for a response (`None` waits indefinitely)
    ): # Resolved response value
        "Register `key`, call `send(reply)`, and block for the response; unregisters `key` if `send` raises."
        reply = self.reply(key)
        try: send(reply)
        except BaseException:
            reply.pop()
            raise
        return reply.wait(timeout=timeout)

    def resolve(
        self,
        key: Hashable, # Pending request key to complete
        value,         # Response value (or `BaseException` to raise in the waiter)
    ) -> bool: # `True` if a pending waiter was woken, else `False`
        "Complete one pending request with `value`, returning `False` if `key` is no longer pending."
        waiter = self.pop(key)
        if waiter is None: return False
        waiter.put(value)
        return True

    def fail(
        self,
        key: Hashable,      # Pending request key to fail
        exc: BaseException, # Exception raised in the blocked waiter
    ) -> bool: # `True` if a pending waiter was woken, else `False`
        "Fail one pending request by delivering `exc` to its waiter."
        return self.resolve(key, exc)

    def fail_all(
        self,
        exc: BaseException, # Exception delivered to every blocked waiter
    ) -> int: # Number of pending waiters woken
        "Fail and clear every pending request, returning how many waiters were woken."
        with self._lock:
            waiters = list(self._pending.values())
            self._pending.clear()
        for waiter in waiters: waiter.put(exc)
        return len(waiters)

    def register(
        self,
        key: Hashable, # Unique correlation key to register
    ) -> queue.Queue: # Single-slot waiter queue bound to `key`
        "Register `key` and return its single-slot waiter queue."
        waiter = queue.Queue(maxsize=1)
        with self._lock:
            if key in self._pending: raise KeyError(f"request already pending: {key!r}")
            self._pending[key] = waiter
        return waiter

    def reply(
        self,
        key: Hashable, # Unique correlation key to register
    ) -> ReplyHandle: # Bound handle for resolving, failing, popping, or waiting on `key`
        "Register `key` and return a bound `ReplyHandle`."
        return ReplyHandle(self, key, self.register(key))

    def wait(
        self,
        key: Hashable,                # Registered request key
        waiter: queue.Queue,          # Queue returned by `register`
        timeout: float | None = None, # Maximum seconds to wait (`None` waits indefinitely)
    ): # Resolved response value
        "Wait for `waiter`, unregistering `key` on timeout or delivery and raising if the result is a `BaseException`."
        try: result = waiter.get(timeout=timeout)
        except queue.Empty as exc:
            self.pop(key, waiter=waiter)
            raise TimeoutError(f"timed out waiting for request {key!r}") from exc
        self.pop(key, waiter=waiter)
        if isinstance(result, BaseException): raise result
        return result

    def pop(
        self,
        key: Hashable, # Request key to remove
        waiter=None,   # If given, remove only when `key` still maps to this exact queue
    ): # Removed `queue.Queue`, or `None` if absent or mismatched
        "Remove `key` from the pending table, optionally guarded by `waiter` identity."
        with self._lock:
            if waiter is not None and self._pending.get(key) is not waiter: return None
            return self._pending.pop(key, None)


class ReplyHandle:
    "Bound handle to resolve, fail, unregister, or wait on one `RequestRegistry` entry."

    def __init__(
        self,
        registry: RequestRegistry, # Owning `RequestRegistry`
        key: Hashable,             # Registered request key
        waiter: queue.Queue,       # Waiter queue created for `key`
    ):
        self.registry = registry
        self.key = key
        self.waiter = waiter

    def resolve(
        self,
        value, # Response value to deliver
    ) -> bool: # `True` if the entry was still pending
        "Resolve this entry with `value`."
        return self.registry.resolve(self.key, value)

    def fail(
        self,
        exc: BaseException, # Exception raised in the waiting caller
    ) -> bool: # `True` if the entry was still pending
        "Fail this entry with `exc`."
        return self.registry.fail(self.key, exc)

    def wait(
        self,
        timeout: float | None = None, # Maximum seconds to wait (`None` waits indefinitely)
    ): # Resolved response value
        "Wait for this entry's response."
        return self.registry.wait(self.key, self.waiter, timeout=timeout)

    def pop(self):
        "Remove this entry from the registry if it still points to this waiter."
        return self.registry.pop(self.key, waiter=self.waiter)
