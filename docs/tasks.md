---
title: Tasks and Scopes
description: Cancellation scopes, timeouts, structured task groups, and cooperative shutdown state
order: 1
module: microio.task
---

`microio.task` adds Trio-style cancellation scopes, checkpoints, and task groups on top of `asyncio`. `microio.scope` provides thread-safe close and in-flight work tracking shared with channels and service threads.

## Cancellation scopes

`CancelScope` groups one or more awaits under a single cancellation state that any thread can trigger. Entering a scope tracks the active task; exiting suppresses `asyncio.CancelledError` caused by that scope and sets `cancelled_caught = True`.

```python
async def fetch():
    with move_on_after(2.0) as scope:
        await sleep(5.0)
    return scope.timed_out  # True
```

{{< doc CancelScope >}}

{{< doc CancelScope.cancel >}}

{{< doc CancelScope.cancelled >}}

{{< doc CancelScope.active >}}

`move_on_after` cancels silently at the deadline. `fail_after` raises `TimeoutError` when the deadline expires.

{{< doc move_on_after >}}

{{< doc fail_after >}}

## Cancelling across tasks and threads

`ScopeGroup` holds every live `CancelScope` entered through `scope()` in a copy-on-write tuple, so control threads or signal handlers can cancel all active regions without locking. Pass `latch=True` to `cancel()` to cancel any scope entered later until `clear()` resets the latch.

```python
scopes = ScopeGroup()

async def job():
    with scopes.scope():
        await sleep(10.0)

# From another thread:
scopes.cancel("shutdown", wake=True)
```

{{< doc ScopeGroup >}}

{{< doc ScopeGroup.scope >}}

{{< doc ScopeGroup.cancel >}}

{{< doc ScopeGroup.clear >}}

## Checkpoints

Plain `asyncio` calls do not observe a cancelled `CancelScope` until a cancellation is delivered to the task. Use `sleep`, `checkpoint`, or `checkpoint_if_cancelled` so loops honor active scope cancellation immediately.

{{< doc sleep >}}

{{< doc checkpoint >}}

{{< doc checkpoint_if_cancelled >}}

{{< doc current_cancel_scope >}}

## Task groups

`TaskGroup` wraps `asyncio.TaskGroup` with a `CancelScope` that can be cancelled from any thread. Use `start_soon` for fire-and-forget children, or `await tg.start(fn, ...)` to wait until the child signals readiness through `task_status.started(value)`.

```python
async def worker(name, *, task_status):
    task_status.started(f"{name}-ready")
    await serve()

async with create_task_group() as tg:
    status = await tg.start(worker, "api")
```

{{< doc create_task_group >}}

{{< doc TaskGroup >}}

{{< doc TaskGroup.start_soon >}}

{{< doc TaskGroup.start >}}

{{< doc TaskGroup.cancel >}}

{{< doc TaskStatus >}}

{{< doc TaskStatus.started >}}

## Close state and work tracking

`CloseScope` coordinates one-shot shutdown or failure across threads. Calling `close()` or `fail(exc)` wakes every thread blocked in `wait()`, and `raise_if_closed()` raises `ClosedResourceError` or `BrokenResourceError`.

{{< doc microio.scope.CloseScope >}}

{{< doc microio.scope.CloseScope.close >}}

{{< doc microio.scope.CloseScope.fail >}}

{{< doc microio.scope.CloseScope.wait >}}

{{< doc microio.scope.CloseScope.raise_if_closed >}}

`WorkTracker` counts in-flight operations across threads and exposes a `busy` `threading.Event` that stays set while `count > 0`.

{{< doc microio.scope.WorkTracker >}}

{{< doc microio.scope.WorkTracker.track >}}

## Helpers

{{< doc TaskGroup.create_task >}}

{{< doc microio.scope.WorkTracker.add >}}

{{< doc microio.scope.WorkTracker.done >}}

{{< doc microio.scope.ClosedResourceError >}}

{{< doc microio.scope.BrokenResourceError >}}

{{< doc microio.scope.EndOfStream >}}
