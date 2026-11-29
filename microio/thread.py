r"""Supervised worker threads (`ServiceThread`), background `asyncio` loop threads (`LoopServiceThread`), and service groups (`ServiceGroup`).

Subclass `LoopServiceThread` and override `run_async` (calling `self.started()` once initialization finishes) to run a dedicated `asyncio.Runner` in a background thread. Other threads can schedule work via `submit`, `call_soon`, or `call_sync`.

```{python}
class Worker(LoopServiceThread):
    async def run_async(self):
        self.started()
        while not self.scope.closed: await sleep(0.05)

svc = Worker(name="worker")
svc.start()
svc.wait_started(timeout=2.0)
assert svc.call_sync(lambda: 40 + 2, timeout=2.0) == 42
svc.stop()
assert svc.join_or_log(timeout=2.0)
```

`wait_started` raises `RuntimeError` chained to any startup exception (or `TimeoutError` if readiness times out); `submit`, `call_soon`, and `call_sync` raise `RuntimeError` when the loop is not running.
"""
# - order: 5
# - title: Service threads

from __future__ import annotations

import asyncio, concurrent.futures, logging, threading, time
from collections.abc import Awaitable, Callable

from .scope import CloseScope
from .task import create_task_group, sleep

__all__ = ["ServiceThread", "LoopServiceThread", "ServiceGroup"]

log = logging.getLogger("microio")


class ServiceThread(threading.Thread):
    """Supervised `threading.Thread` with explicit readiness, chained startup errors, and cooperative stop state.

    Subclass and override `run_service`, or pass `target=fn` (invoked as `fn(self)`). Call `self.started()` once initialization succeeds so `wait_started` returns in the parent thread.
    """

    def __init__(
        self,
        *,
        name: str | None = None,                                 # Thread name used in logs and error messages
        target: Callable[[ServiceThread], None] | None = None,   # Optional `fn(service)` callable instead of overriding `run_service`
        daemon: bool = True,                                     # Whether the thread is a daemon thread
        reraise: bool = False,                                   # Re-raise unhandled exceptions after recording failure
    ):
        super().__init__(name=name, daemon=daemon)
        self._target_func = target
        self.reraise = reraise
        self.ready = threading.Event()
        self.failed = threading.Event()
        self.stopped = threading.Event()
        self.scope = CloseScope()
        self.exc = None

    def started(self) -> None:
        "Mark the service ready so `wait_started` returns."
        self.ready.set()

    def wait_started(
        self,
        timeout: float | None = None, # Maximum seconds to wait for readiness (`None` waits indefinitely)
    ) -> None:
        "Block until the service marks itself ready, raising `RuntimeError` chained to any startup failure or `TimeoutError`."
        deadline = None if timeout is None else time.monotonic() + timeout
        while True:
            if self.failed.is_set(): raise RuntimeError(f"{self.name} failed") from self.exc
            if self.ready.wait(timeout=0.01): return
            if deadline is not None and time.monotonic() >= deadline: raise TimeoutError(f"{self.name} did not become ready")

    def fail(
        self,
        exc: BaseException, # Failure exception to record
    ) -> None:
        "Record a failure exception, fail `self.scope`, and wake `wait_started`."
        self.exc = exc
        self.scope.fail(exc)
        self.failed.set()
        self.ready.set()

    def stop(
        self,
        reason: str | None = "stop", # Cooperative stop reason stored on `self.scope`
    ) -> bool: # `True` for the first stop call
        "Request a cooperative stop by closing `self.scope`."
        return self.scope.close(reason=reason)

    def join_or_log(
        self,
        timeout: float | None = None, # Maximum seconds to wait for thread exit
    ) -> bool: # `True` if the thread exited (or was never started), `False` if still alive
        "Join the thread and log an error if it is still alive after `timeout`."
        if self.ident is None and not self.is_alive(): return True
        self.join(timeout=timeout)
        if not self.is_alive(): return True
        log.error("thread did not stop: %s", self.name)
        return False

    def run_service(self) -> None:
        "Service body; override in subclasses or pass `target=` to `__init__`."
        if self._target_func is None: raise NotImplementedError("override run_service() or pass target=")
        self._target_func(self)

    def run(self) -> None:
        "Execute `run_service`, recording failures and setting `stopped` and `ready` on exit."
        try: self.run_service()
        except BaseException as exc:
            self.fail(exc)
            if self.reraise: raise
        finally:
            self.stopped.set()
            self.ready.set()


class LoopServiceThread(ServiceThread):
    """`ServiceThread` that owns an `asyncio.Runner` and runs `run_async` inside a `TaskGroup`.

    Calling `stop` closes `self.scope` and cancels the loop's task group from any thread.
    """

    def __init__(
        self,
        *,
        name: str | None = None, # Thread name
        daemon: bool = True,     # Whether the thread is a daemon thread
        reraise: bool = False,   # Re-raise unhandled exceptions after recording failure
    ):
        super().__init__(name=name, daemon=daemon, reraise=reraise)
        self.loop = None
        self.task_group = None
        self._runner_task = None

    def run_service(self) -> None:
        "Create an `asyncio.Runner` and drive `_run_main` until stopped."
        with asyncio.Runner() as runner:
            self.loop = runner.get_loop()
            try: runner.run(self._run_main())
            except asyncio.CancelledError:
                if not self.scope.closed: raise
            finally: self.loop = None

    async def _run_main(self):
        self._runner_task = asyncio.current_task()
        try:
            async with create_task_group() as tg:
                self.task_group = tg
                tg.start_soon(self.run_async, name=f"{self.name}-main")
        finally:
            self.task_group = None
            self._runner_task = None

    async def run_async(self) -> None:
        "Async service body; override in subclasses and call `self.started()` once ready."
        self.started()
        while not self.scope.closed: await sleep(0.05)

    def submit(
        self,
        coro: Awaitable, # Coroutine to schedule on the service's event loop
    ) -> concurrent.futures.Future: # Thread-safe future resolving to the coroutine's result
        "Schedule coroutine `coro` on the service's event loop from any thread."
        loop = self.loop
        if loop is None: raise RuntimeError("loop is not running")
        return asyncio.run_coroutine_threadsafe(coro, loop)

    def call_soon(
        self,
        fn: Callable, # Synchronous callback to run on the loop thread
        *args,        # Positional arguments forwarded to `fn`
    ) -> None:
        "Schedule `fn(*args)` on the service's event loop thread via `call_soon_threadsafe`."
        loop = self.loop
        if loop is None: raise RuntimeError("loop is not running")
        loop.call_soon_threadsafe(fn, *args)

    def call_sync(
        self,
        fn: Callable,                 # Synchronous function to execute on the loop thread
        *args,                        # Positional arguments forwarded to `fn`
        timeout: float | None = None, # Maximum seconds to wait when called from another thread
        **kwargs,                     # Keyword arguments forwarded to `fn`
    ): # Return value of `fn(*args, **kwargs)`
        "Run `fn` on the loop thread and return its result (runs inline if already on the loop thread)."
        loop = self.loop
        if loop is None: raise RuntimeError("loop is not running")
        try: running = asyncio.get_running_loop()
        except RuntimeError: running = None
        if running is loop: return fn(*args, **kwargs)
        fut = concurrent.futures.Future()
        def _run():
            if not fut.set_running_or_notify_cancel(): return
            try: fut.set_result(fn(*args, **kwargs))
            except BaseException as exc: fut.set_exception(exc)
        loop.call_soon_threadsafe(_run)
        return fut.result(timeout=timeout)

    def stop(
        self,
        reason: str | None = "stop", # Stop reason stored on `self.scope`
    ) -> bool: # `True` for the first stop call
        "Close `self.scope` and cancel the loop's task group from any thread."
        first = super().stop(reason=reason)
        if self.task_group is not None:
            self.task_group.cancel(reason)
            return first
        loop, task = self.loop, self._runner_task
        if loop is not None and task is not None and not task.done():
            try:
                try: running = asyncio.get_running_loop()
                except RuntimeError: running = None
                if running is loop and asyncio.current_task() is task: loop.call_soon(task.cancel)
                else: loop.call_soon_threadsafe(task.cancel)
            except RuntimeError: pass
        return first


class ServiceGroup:
    "Manage startup, readiness waiting, stopping, and joining for multiple `ServiceThread` instances together."

    def __init__(
        self,
        *services, # Initial `ServiceThread` instances (`None` entries are ignored)
    ):
        self.services = [svc for svc in services if svc is not None]

    def add(
        self,
        *services, # Additional `ServiceThread` instances (`None` entries are ignored)
    ) -> ServiceGroup: # `self` for chaining
        "Append services to the group and return `self`."
        self.services.extend(svc for svc in services if svc is not None)
        return self

    def start(self) -> ServiceGroup:
        "Start all services in the group and return `self`."
        for svc in self.services: svc.start()
        return self

    def wait_started(
        self,
        timeout: float | None = None, # Shared overall timeout in seconds across all services
    ) -> ServiceGroup: # `self` for chaining
        "Wait for every service in the group to become ready within a shared `timeout`."
        deadline = None if timeout is None else time.monotonic() + timeout
        for svc in self.services:
            rem = None if deadline is None else max(0.0, deadline - time.monotonic())
            svc.wait_started(timeout=rem)
        return self

    def stop(self) -> ServiceGroup:
        "Request a cooperative stop on all services and return `self`."
        for svc in self.services: svc.stop()
        return self

    def join_or_log(
        self,
        timeout: float | None = None, # Per-service join timeout in seconds
    ) -> bool: # `True` if every service exited within `timeout`
        "Join all services, logging an error for any that fail to exit."
        ok = True
        for svc in self.services: ok = svc.join_or_log(timeout=timeout) and ok
        return ok

    def stop_join(
        self,
        timeout: float | None = None, # Per-service join timeout in seconds
    ) -> bool: # `True` if every service exited within `timeout`
        "Stop all services and join them with `join_or_log`."
        self.stop()
        return self.join_or_log(timeout=timeout)
