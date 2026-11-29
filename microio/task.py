r"""Trio-style cancellation scopes, level-triggered checkpoints, and structured task groups on top of `asyncio`.

`CancelScope` groups awaits under one cancellation state that any thread can cancel; `move_on_after` and `fail_after` add deadlines, `ScopeGroup` cancels a set of active scopes across tasks or threads, and `TaskGroup` adds `start()` readiness reporting and thread-safe group cancellation on top of `asyncio.TaskGroup`.

```{python}
with move_on_after(0.02) as scope:
    await sleep(5.0)
assert scope.timed_out and scope.cancelled_caught
```

Exiting a `CancelScope` in a different task, calling `TaskStatus.started` twice, or spawning tasks on an inactive `TaskGroup` raises `RuntimeError`. `fail_after` raises `TimeoutError` on deadline expiry.
"""
# - order: 1
# - title: Tasks and cancellation

from __future__ import annotations

import asyncio, contextvars, inspect, threading
from contextlib import contextmanager

__all__ = [
    "CancelScope", "move_on_after", "fail_after", "ScopeGroup",
    "sleep", "checkpoint", "checkpoint_if_cancelled", "current_cancel_scope",
    "create_task_group", "TaskGroup", "TaskStatus",
]

_scope_stack = contextvars.ContextVar("microio_cancel_scopes", default=())


class _TaskGroupCancelled(Exception): pass


async def _raise_task_group_cancel(): raise _TaskGroupCancelled


def _current_task():
    try: return asyncio.current_task()
    except RuntimeError: return None


def _cancel_task(task, *, wake: bool = False):
    if task is None or task.done(): return
    loop = task.get_loop()
    try: running = asyncio.get_running_loop()
    except RuntimeError: running = None
    try:
        if wake or running is not loop: loop.call_soon_threadsafe(task.cancel)
        else: task.cancel()
    except RuntimeError: pass


def _uncancel_task(task):
    if task is not None and hasattr(task, "uncancel") and task.cancelling(): task.uncancel()


class CancelScope:
    """Async cancellation region with optional deadline that any thread can cancel.

    Exiting the `with` block suppresses `asyncio.CancelledError` caused by this scope (setting `cancelled_caught = True`) and retracts any issued-but-undelivered cancellation so later awaits are unaffected.
    """

    def __init__(
        self,
        *,
        deadline: float | None = None, # Absolute `loop.time()` deadline
        delay: float | None = None,    # Relative timeout in seconds armed on first entry
        raise_timeout: bool = False,   # Raise `TimeoutError` on deadline expiry instead of returning silently
    ):
        self.deadline = deadline
        self.delay = delay
        self.raise_timeout = raise_timeout
        self.reason = None
        self.cancel_called = False
        self.cancelled_caught = False
        self.timed_out = False
        self._lock = threading.RLock()
        self._tasks = set()
        self._entries = []
        self._callbacks = []
        self._timeout_handle = None
        self._pending_cancels = {}  # task -> undelivered cancellations issued by this scope

    @property
    def cancelled(self) -> bool:
        "Return `True` once `cancel` has been called or the deadline expired."
        with self._lock: return self.cancel_called

    @property
    def active(self) -> bool:
        "Return `True` while at least one task is currently inside this scope."
        with self._lock: return bool(self._entries)

    def _add_cancel_callback(self, cb):
        with self._lock:
            if not self.cancel_called:
                self._callbacks.append(cb)
                return
        cb()

    def cancel(
        self,
        reason: str | None = None, # Optional reason stored on `self.reason`
        *,
        wake: bool = False,        # Schedule cancellation via `call_soon_threadsafe` even from the same loop
    ) -> bool: # `True` for the first call that transitions the scope to cancelled
        "Cancel all tasks currently inside this scope from any thread."
        with self._lock:
            if self.cancel_called: return False
            self.cancel_called = True
            self.reason = reason
            timeout_handle = self._timeout_handle
            self._timeout_handle = None
            tasks = list(self._tasks)
            callbacks = list(self._callbacks)
        if timeout_handle is not None: timeout_handle.cancel()
        for task in tasks: self._issue_cancel(task, wake=wake)
        for cb in callbacks: cb()
        return True

    def _issue_cancel(self, task, *, wake: bool = False):
        "Cancel `task`, recording the issue so an undelivered cancellation can be retracted at scope exit."
        if task is None or task.done(): return
        with self._lock: self._pending_cancels[task] = self._pending_cancels.get(task, 0) + 1
        _cancel_task(task, wake=wake)

    def _retract_pending(self, task):
        "Withdraw undelivered cancellations this scope issued to `task`."
        if task is None: return
        with self._lock: n = self._pending_cancels.pop(task, 0)
        for _ in range(n): _uncancel_task(task)

    def _arm_deadline(self):
        loop = asyncio.get_running_loop()
        def _timeout():
            with self._lock: self.timed_out = True
            self.cancel("deadline")
        with self._lock:
            if self._timeout_handle is not None or (self.deadline is None and self.delay is None): return
            if self.deadline is None: self.deadline = loop.time() + self.delay
            self._timeout_handle = loop.call_soon(_timeout) if self.deadline <= loop.time() else loop.call_at(self.deadline, _timeout)

    def __enter__(self):
        token = _scope_stack.set(_scope_stack.get() + (self,))
        task = _current_task()
        with self._lock:
            if task is not None: self._tasks.add(task)
            self._entries.append((task, token))
            first = len(self._entries) == 1
            cancelled = self.cancel_called
        if first: self._arm_deadline()
        if cancelled: self._issue_cancel(task)
        return self

    def _pop_entry(self, task):
        with self._lock:
            for i in range(len(self._entries) - 1, -1, -1):
                if self._entries[i][0] is task:
                    _, token = self._entries.pop(i)
                    break
            else: raise RuntimeError("CancelScope exited in a different task")
            if task is not None: self._tasks.discard(task)
            timeout_handle = self._timeout_handle if not self._entries else None
            if timeout_handle is not None: self._timeout_handle = None
        return token, timeout_handle

    def _suppress_cancelled(self, task, exc) -> bool:
        with self._lock:
            if not self.cancel_called: return False
            self.cancelled_caught = True
            raise_timeout, timed_out = self.raise_timeout, self.timed_out
            if task is not None and self._pending_cancels.get(task, 0) > 0: self._pending_cancels[task] -= 1
        _uncancel_task(task)
        if raise_timeout and timed_out: raise TimeoutError("operation timed out") from exc
        return True

    def __exit__(self, exc_type, exc, tb):
        task = _current_task()
        token, timeout_handle = self._pop_entry(task)
        _scope_stack.reset(token)
        if timeout_handle is not None: timeout_handle.cancel()
        if exc_type is not None and issubclass(exc_type, asyncio.CancelledError): return self._suppress_cancelled(task, exc)
        self._retract_pending(task)
        return False


def move_on_after(
    delay: float, # Timeout in seconds
) -> CancelScope: # Scope that cancels silently on expiry (`scope.timed_out == True`)
    "Return a `CancelScope` that cancels silently after `delay` seconds."
    return CancelScope(delay=delay)


def fail_after(
    delay: float, # Timeout in seconds
) -> CancelScope: # Scope that raises `TimeoutError` on expiry
    "Return a `CancelScope` that raises `TimeoutError` after `delay` seconds."
    return CancelScope(delay=delay, raise_timeout=True)


class ScopeGroup:
    """Registry of live `CancelScope` instances cancellable together from any thread.

    Reads the registered tuple without a lock; individual scope cancellations still acquire locks, so signal handlers should schedule `cancel` via `loop.call_soon_threadsafe`.
    """

    def __init__(self):
        self._scopes = ()        # copy-on-write: written by entering tasks, read lock-free from signal/control paths
        self.cancelling = False  # latch: scopes entered while set are cancelled on entry

    @contextmanager
    def scope(self):
        "Enter a fresh `CancelScope` registered with this group (cancelled immediately if latched)."
        s = CancelScope()
        self._scopes += (s,)
        if self.cancelling: s.cancel("cancelled")
        try:
            with s: yield s
        finally: self._scopes = tuple(x for x in self._scopes if x is not s)

    def cancel(
        self,
        reason: str | None = None, # Optional cancellation reason
        *,
        wake: bool = False,        # Schedule cancellation via `call_soon_threadsafe` even on the same loop
        latch: bool = False,       # Also cancel scopes entered later until `clear` is called
    ) -> bool: # `True` if any registered scope was active/cancelled
        "Cancel all registered scopes; with `latch=True`, also cancel scopes entered later until `clear`."
        if latch: self.cancelling = True
        ok = False
        for s in self._scopes: ok = (s.cancelled or s.cancel(reason, wake=wake)) or ok
        return ok

    def clear(self) -> None:
        "Reset the `latch` flag so newly entered scopes are not cancelled on entry."
        self.cancelling = False

    @property
    def active(self) -> bool:
        "Return `True` while at least one scope is currently registered."
        return bool(self._scopes)


"""## Checkpoints

Plain `asyncio` awaits only observe edge-triggered cancellations. Use `sleep`, `checkpoint`, or `checkpoint_if_cancelled` so loops honor cancelled `CancelScope` regions immediately.
"""


async def sleep(
    delay: float, # Duration in seconds
    result=None,  # Optional value returned when the sleep completes
): # `result`
    "`asyncio.sleep` with `CancelScope` checkpoints before and after awaiting."
    checkpoint_if_cancelled()
    res = await asyncio.sleep(delay, result)
    checkpoint_if_cancelled()
    return res


async def checkpoint() -> None:
    "Yield once to the event loop and raise `asyncio.CancelledError` if an active scope is cancelled."
    checkpoint_if_cancelled()
    await asyncio.sleep(0)
    checkpoint_if_cancelled()


def checkpoint_if_cancelled() -> None:
    "Raise `asyncio.CancelledError` immediately if any active enclosing `CancelScope` is cancelled."
    if current_cancel_scope() is not None: raise asyncio.CancelledError


def current_cancel_scope() -> CancelScope | None:
    "Return the innermost cancelled active `CancelScope`, or `None`."
    for scope in reversed(_scope_stack.get()):
        if scope.cancelled: return scope
    return None


"""## Task groups

`TaskGroup` wraps `asyncio.TaskGroup` with a thread-cancellable `CancelScope`, `start_soon`, and readiness handshakes through `await tg.start(...)` and `task_status.started(value)`.
"""


class TaskGroup:
    "Structured concurrency wrapper around `asyncio.TaskGroup` with a thread-cancellable `CancelScope`."

    def __init__(self):
        self.cancel_scope = CancelScope()
        self.cancel_scope._add_cancel_callback(self._cancel_group)
        self._tg = None
        self._loop = None
        self._owner_task = None

    async def __aenter__(self):
        self._loop = asyncio.get_running_loop()
        self._owner_task = asyncio.current_task()
        self._tg = asyncio.TaskGroup()
        await self._tg.__aenter__()
        if self.cancel_scope.cancelled: self._cancel_group()
        return self

    async def __aexit__(self, exc_type, exc, tb):
        res = False
        cancelled = False
        try: res = await self._tg.__aexit__(exc_type, exc, tb)
        except* _TaskGroupCancelled: cancelled = True
        finally:
            self._tg = None
            self._loop = None
            self._owner_task = None
        if cancelled: _uncancel_task(_current_task())
        return res

    def _cancel_group(self):
        if self._tg is None or self._loop is None: return
        if _current_task() is self._owner_task: return
        def _create_cancel_task(): self._tg.create_task(_raise_task_group_cancel())
        try: running = asyncio.get_running_loop()
        except RuntimeError: running = None
        try:
            if running is self._loop: _create_cancel_task()
            else: self._loop.call_soon_threadsafe(_create_cancel_task)
        except RuntimeError: pass

    def start_soon(
        self,
        fn,                     # Sync or async callable to run in a child task
        *args,                  # Positional arguments forwarded to `fn`
        name: str | None = None,# Optional `asyncio.Task` name
        **kwargs,               # Keyword arguments forwarded to `fn`
    ) -> asyncio.Task: # Created child task
        "Spawn `fn(*args, **kwargs)` as a child task inside this group."
        if self._tg is None: raise RuntimeError("TaskGroup is not active")
        return self.create_task(self._call(fn, *args, **kwargs), name=name)

    async def start(
        self,
        fn,                     # Callable accepting keyword `task_status: TaskStatus`
        *args,                  # Positional arguments forwarded to `fn`
        name: str | None = None,# Optional `asyncio.Task` name
        **kwargs,               # Keyword arguments forwarded to `fn`
    ): # Value passed to `task_status.started(value)`
        "Spawn `fn` with a `task_status` keyword argument and await its `task_status.started(value)` signal."
        if self._loop is None: raise RuntimeError("TaskGroup is not active")
        task_status = TaskStatus(self._loop.create_future())
        self.create_task(self._call_started(fn, args, kwargs, task_status), name=name)
        return await task_status._fut

    def cancel(
        self,
        reason: str | None = None, # Optional cancellation reason
    ) -> bool: # `True` for the first cancel call
        "Cancel this group's `cancel_scope` and all child tasks from any thread."
        return self.cancel_scope.cancel(reason=reason)

    def create_task(
        self,
        coro,                   # Coroutine to wrap in `self.cancel_scope`
        *,
        name: str | None = None,# Optional `asyncio.Task` name
    ) -> asyncio.Task: # Created child task
        "Create a child task running `coro` inside `self.cancel_scope`."
        if self._tg is None: raise RuntimeError("TaskGroup is not active")
        return self._tg.create_task(self._run(coro), name=name)

    async def _run(self, coro):
        with self.cancel_scope:
            checkpoint_if_cancelled()
            return await coro

    async def _call(self, fn, *args, **kwargs):
        res = fn(*args, **kwargs)
        return await res if inspect.isawaitable(res) else res

    async def _call_started(self, fn, args, kwargs, task_status: TaskStatus):
        try:
            res = fn(*args, task_status=task_status, **kwargs)
            if inspect.isawaitable(res): await res
            if not task_status.started_called: task_status._fail(RuntimeError("task exited without calling task_status.started()"))
        except BaseException as exc:
            task_status._fail(exc)
            raise


class TaskStatus:
    "Readiness handle passed as `task_status=` to `TaskGroup.start` children."

    def __init__(
        self,
        fut: asyncio.Future, # Future resolved when `started` is called
    ):
        self._fut = fut
        self.started_called = False

    def started(
        self,
        value=None, # Value returned to the caller awaiting `TaskGroup.start`
    ) -> None:
        "Signal that initialization succeeded and return `value` to `TaskGroup.start`."
        if self._fut.done(): raise RuntimeError("task_status.started() called twice")
        self.started_called = True
        self._fut.set_result(value)

    def _fail(self, exc: BaseException):
        if not self._fut.done(): self._fut.set_exception(exc)


def create_task_group() -> TaskGroup:
    """Create a new `TaskGroup`.

    ```{python}
    async def worker(name, *, task_status):
        task_status.started(f"{name}-ready")

    async with create_task_group() as tg:
        status = await tg.start(worker, "api")
    assert status == "api-ready"
    ```
    """
    return TaskGroup()
