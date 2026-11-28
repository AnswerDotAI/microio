---
title: Service Threads and Request Registry
description: Supervised threads, background asyncio loops, and thread-safe request waiters
order: 3
module: microio.thread
---

`microio.thread` supervises background worker threads and threads running dedicated `asyncio` event loops. `microio.registry` tracks synchronous request/reply waiters across threads so disconnects and crashes never leave callers hanging.

## Supervised threads

Subclass `ServiceThread` and override `run_service()` (or pass `target=fn`), calling `self.started()` once initialization finishes. Calling `wait_started(timeout=...)` blocks until the service marks itself ready, or raises `RuntimeError` chained to any exception raised during startup.

{{< doc ServiceThread >}}

{{< doc ServiceThread.started >}}

{{< doc ServiceThread.wait_started >}}

{{< doc ServiceThread.fail >}}

{{< doc ServiceThread.stop >}}

{{< doc ServiceThread.join_or_log >}}

{{< doc ServiceThread.run_service >}}

## Background event loops

`LoopServiceThread` owns an `asyncio.Runner` and runs `run_async()` inside a `TaskGroup`. Other threads schedule work through `submit()`, `call_soon()`, or `call_sync()`. Calling `stop()` cancels the task group and exits the loop cleanly.

```python
class Worker(LoopServiceThread):
    async def run_async(self):
        self.started()
        while not self.scope.closed:
            await sleep(0.1)

svc = Worker(name="worker")
svc.start()
svc.wait_started(timeout=5.0)
svc.stop()
svc.join_or_log(timeout=5.0)
```

{{< doc LoopServiceThread >}}

{{< doc LoopServiceThread.run_async >}}

{{< doc LoopServiceThread.submit >}}

{{< doc LoopServiceThread.call_soon >}}

{{< doc LoopServiceThread.call_sync >}}

{{< doc LoopServiceThread.stop >}}

## Managing multiple services

`ServiceGroup` starts, waits on, stops, and joins a collection of `ServiceThread` instances together.

{{< doc ServiceGroup >}}

{{< doc ServiceGroup.add >}}

{{< doc ServiceGroup.start >}}

{{< doc ServiceGroup.wait_started >}}

{{< doc ServiceGroup.stop_join >}}

## Request and reply tracking

`RequestRegistry` maps request keys to single-slot `queue.Queue` waiters. Use `request(key, send, timeout=...)` to register a waiter, invoke `send(reply)`, and block for the answer; if `send` raises, the entry is unregistered automatically. From the reader or handler thread, call `resolve(key, value)`, `fail(key, exc)`, or `fail_all(exc)` on transport loss to wake every blocked caller immediately.

```python
reg = RequestRegistry()

# Calling thread:
answer = reg.request("req-1", lambda reply: send_frame("req-1"), timeout=5.0)

# Reader thread on reply or disconnect:
reg.resolve("req-1", payload)
reg.fail_all(ConnectionError("socket closed"))
```

{{< doc microio.registry.RequestRegistry >}}

{{< doc microio.registry.RequestRegistry.request >}}

{{< doc microio.registry.RequestRegistry.resolve >}}

{{< doc microio.registry.RequestRegistry.fail >}}

{{< doc microio.registry.RequestRegistry.fail_all >}}

{{< doc microio.registry.ReplyHandle >}}

## Helpers

{{< doc ServiceGroup.stop >}}

{{< doc ServiceGroup.join_or_log >}}

{{< doc microio.registry.RequestRegistry.register >}}

{{< doc microio.registry.RequestRegistry.reply >}}

{{< doc microio.registry.RequestRegistry.wait >}}

{{< doc microio.registry.RequestRegistry.pop >}}

{{< doc microio.registry.RequestRegistry.pending >}}
