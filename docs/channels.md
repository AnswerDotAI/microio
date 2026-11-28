---
title: Channels and Actors
description: Thread-safe object channels, priority mailboxes, and serialized async actors
order: 2
module: microio.channel
---

Channels move Python objects from any thread into an `asyncio` event loop. Mailboxes and `ActorCore` layer priority ordering and serialized message handling on top of a channel.

## Object channels

`create_channel()` returns a matched `(ObjectSendChannel, ObjectReceiveChannel)` pair. Producers can call `send_nowait()` from any thread even before the event loop starts; items buffer in a queue and flush automatically when `bind()` or the first `receive()` attaches a loop.

Set `late_send="raise"` (default) to raise `ClosedResourceError` on sends after close, or `late_send="drop"` to count and discard them. Closing the channel makes `receive()` raise `EndOfStream` (stopping `async for`), and `fail(exc)` delivers `exc` to the receiver.

```python
import threading

send, recv = create_channel()

def producer():
    for i in range(3): send.send_nowait(i)
    send.close()

threading.Thread(target=producer).start()

async def consume():
    async for item in recv:
        print(item)
```

{{< doc create_channel >}}

{{< doc ObjectSendChannel >}}

{{< doc ObjectSendChannel.send_nowait >}}

{{< doc ObjectSendChannel.close >}}

{{< doc ObjectSendChannel.fail >}}

{{< doc ObjectReceiveChannel >}}

{{< doc ObjectReceiveChannel.bind >}}

{{< doc ObjectReceiveChannel.receive >}}

{{< doc ObjectReceiveChannel.drain_nowait >}}

## Mailboxes

`Mailbox` wraps a channel pair with `late_send="drop"` as a single object with `submit()`/`put()`, `get()`, `close()`, `fail()`, and `drain_nowait()`.

`PriorityMailbox` orders queued items by `key(item)` (higher values first, FIFO within a priority level) and optionally filters incoming items in arrival order with `gate(item)`. Assigning `mailbox.floor = level` from the receive loop thread parks items with priority `<= level` until `floor` is lowered or set to `None`. `drain_nowait()` ignores `floor` so teardown and aborts can inspect all queued items.

{{< doc microio.actor.Mailbox >}}

{{< doc microio.actor.PriorityMailbox >}}

{{< doc microio.actor.PriorityMailbox.floor >}}

{{< doc microio.actor.PriorityMailbox.get >}}

{{< doc microio.actor.PriorityMailbox.drain_nowait >}}

## Actors

`ActorCore` runs an async loop over a `Mailbox`, calling `handler(item)` one item at a time. With `concurrent=True`, each item runs in a `TaskGroup` task and receives `(item, release)`; calling `release()` lets the next queued item start before the current handler finishes.

```python
async def handle(msg, release):
    if msg["allow_parallel"]: release()
    await process(msg)

actor = ActorCore(handle, concurrent=True)
actor.submit({"allow_parallel": True})
```

{{< doc microio.actor.ActorCore >}}

{{< doc microio.actor.ActorCore.run >}}

{{< doc microio.actor.ActorCore.submit >}}

{{< doc microio.actor.ActorCore.handle >}}

## Helpers

{{< doc ChannelStats >}}

{{< doc ObjectSendChannel.stats >}}

{{< doc ObjectReceiveChannel.stats >}}

{{< doc microio.actor.Mailbox.submit >}}

{{< doc microio.actor.Mailbox.get >}}

{{< doc microio.actor.Mailbox.close >}}

{{< doc microio.actor.Mailbox.fail >}}
