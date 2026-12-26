import asyncio, threading
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager

import pytest

from microio import (ActorCore, BrokenResourceError, CancelScope, ClosedResourceError, EndOfStream, LoopServiceThread, PriorityMailbox,
    RequestRegistry, ScopeGroup, ServiceGroup, ServiceThread, WorkTracker, checkpoint, create_channel, create_task_group, fail_after, move_on_after, sleep)


@contextmanager
def running(service):
    group = ServiceGroup(service).start()
    try:
        group.wait_started(timeout=2)
        yield service
    finally: assert group.stop_join(timeout=2)


def test_service_requests_failure_and_shutdown():
    class Server(LoopServiceThread):
        def __init__(self):
            super().__init__(name="requests")
            self.requests, self.work = RequestRegistry(), WorkTracker()
            self.entered = threading.Event()
            self.actor = ActorCore(self.handle)

        async def handle(self, item):
            reply, value = item
            with self.work.track():
                if value == "wait":
                    self.entered.set()
                    await sleep(10)
                elif isinstance(value, Exception): reply.fail(value)
                else: reply.resolve(value + 1)

        async def run_async(self):
            self.started()
            try: await self.actor.run()
            finally: self.requests.fail_all(RuntimeError("service stopped"))

        def request(self, key, value):
            return self.requests.request(key, lambda reply: self.actor.submit((reply, value)), timeout=2)

    with running(Server()) as server:
        assert server.request("answer", 41) == 42
        assert server.call_sync(threading.get_ident, timeout=2) == server.ident != threading.get_ident()
        assert server.submit(asyncio.sleep(0, result=42)).result(timeout=2) == 42
        with pytest.raises(ValueError, match="bad request"): server.request("error", ValueError("bad request"))
        assert server.request("retry", 0) == 1 and len(server.requests) == 0
        held = server.requests.reply("timeout")
        with pytest.raises(TimeoutError): held.wait(timeout=0)
        assert not held.resolve("late") and len(server.requests) == 0
        def bad_send(reply): raise ValueError("send failed")
        with pytest.raises(ValueError, match="send failed"): server.requests.request("unsent", bad_send)
        assert len(server.requests) == 0
        with ThreadPoolExecutor(1) as callers:
            pending = callers.submit(server.request, "pending", "wait")
            try:
                assert server.entered.wait(2) and server.work.busy.is_set() and server.work.count == 1
            finally: server.stop("shutdown")
            with pytest.raises(RuntimeError, match="service stopped"): pending.result(timeout=2)
        assert server.join_or_log(timeout=2)
        assert not server.work.busy.is_set() and server.work.count == len(server.requests) == 0
        assert not server.stop("again") and server.scope.reason == "shutdown"
        with pytest.raises(ClosedResourceError, match="shutdown"): server.scope.raise_if_closed()

    def fails(service): raise ValueError("startup failed")
    failed = ServiceThread(name="bad-start", target=fails)
    with pytest.raises(RuntimeError) as error:
        with running(failed): pass
    assert error.value.__cause__ is failed.exc and isinstance(failed.exc, ValueError)
    assert failed.stopped.is_set() and not failed.scope.close("overwrite")
    with pytest.raises(BrokenResourceError) as error: failed.scope.raise_if_closed()
    assert error.value.__cause__ is failed.exc


@pytest.mark.parametrize("failure", [False, True])
def test_cross_thread_channel_lifecycle(failure):
    send, recv = create_channel()
    send.send_nowait("before-bind")
    recovered = ValueError("non-fatal")
    send.send_nowait(recovered)
    receiving = threading.Event()
    def producer():
        assert receiving.wait(2)
        send.send_nowait("from-thread")
        if failure: send.fail(ValueError("connection lost"))
        else: send.close()
    thread = threading.Thread(target=producer)
    async def consume():
        recv.bind()
        assert recv.drain_nowait(max_items=1) == ["before-bind"]
        assert await recv.receive() is recovered
        receiving.set()
        assert await recv.receive() == "from-thread"
        with pytest.raises(ValueError if failure else EndOfStream): await recv.receive()
        assert recv.drain_nowait() == [] and not send.close()
        if not failure: assert [item async for item in recv] == []
    thread.start()
    if failure:
        receiving.set()
        thread.join(timeout=2)  # a startup failure is already queued when the loop binds
    try: asyncio.run(asyncio.wait_for(consume(), timeout=3))
    finally:
        receiving.set()
        thread.join(timeout=2)
    assert not thread.is_alive()
    with pytest.raises(ClosedResourceError): send.send_nowait("late")
    send, recv = create_channel(late_send="drop")
    send.close()
    assert send.send_nowait("late") is None and send.stats().dropped == 1


def test_actor_priority_release_and_teardown():
    async def story():
        order = []
        first, proceed, finished, parked = [asyncio.Event() for _ in range(4)]
        async def handle(item, release):
            priority, label = item
            order.append(("start", label))
            if label == "first":
                first.set()
                await proceed.wait()  # no release: preparation remains serialized
            if label == "overlap":
                release()
                await finished.wait()
            order.append(("end", label))
            if label == "last": finished.set()
            if label == "parked": parked.set()
        mailbox = PriorityMailbox(key=lambda item: item[0])
        actor = ActorCore(handle, mailbox=mailbox, concurrent=True)
        actor.submit((0, "first"))
        async with create_task_group() as tasks:
            worker = tasks.start_soon(actor.run)
            await first.wait()
            mailbox.floor = 0
            for item in [(0, "parked"), (1, "last"), (2, "overlap"), (2, "peer")]: actor.submit(item)
            proceed.set()
            await finished.wait()
            await checkpoint()
            assert order == [("start", "first"), ("end", "first"), ("start", "overlap"), ("start", "peer"),
                ("end", "peer"), ("start", "last"), ("end", "last"), ("end", "overlap")]
            assert not parked.is_set()
            mailbox.floor = None
            await parked.wait()
            assert order[-2:] == [("start", "parked"), ("end", "parked")]
            mailbox.floor = 0
            actor.submit((0, "stranded"))
            await checkpoint()
            assert actor.drain_nowait() == [(0, "stranded")]
            first.clear()
            proceed.clear()
            actor.submit((1, "first"))
            await first.wait()
            worker.cancel()
            assert actor.close()
        assert worker.cancelled() and actor.submit((1, "late")) is None
    asyncio.run(asyncio.wait_for(story(), timeout=3))


def test_cross_thread_cancellation_and_recovery():
    async def story():
        scopes, stopped = ScopeGroup(), []
        interrupted = asyncio.Event()
        assert not scopes.cancel("nothing")
        async def work(label, *, task_status):
            with scopes.scope() as scope:
                task_status.started(label)
                await sleep(10)
            assert scope.cancelled_caught and scope.reason == "interrupt"
            stopped.append(label)
            if len(stopped) == 2: interrupted.set()
        async def unrelated(*, task_status):
            try:
                task_status.started("unrelated")
                await sleep(10)
            finally: stopped.append("unrelated")
        async with create_task_group() as tasks:
            assert await tasks.start(work, "a") == "a"
            assert await tasks.start(work, "b") == "b"
            assert await tasks.start(unrelated) == "unrelated"
            assert scopes.active
            assert await asyncio.to_thread(scopes.cancel, "interrupt", latch=True)
            await interrupted.wait()
            assert sorted(stopped) == ["a", "b"] and not scopes.active
            with scopes.scope() as late: assert late.cancelled  # exit before delivering the pending cancellation
            await checkpoint()  # cancellation must not escape into subsequent work
            with CancelScope() as deferred: deferred.cancel(wake=True)
            await checkpoint()
            scopes.clear()
            with scopes.scope() as fresh:
                await checkpoint()
                assert not fresh.cancelled
            assert tasks.cancel("shutdown")
        assert sorted(stopped) == ["a", "b", "unrelated"]

        with CancelScope() as scope:
            scope.cancel()
            await checkpoint()
            pytest.fail("cancelled work continued")
        assert scope.cancelled_caught
        scope = CancelScope()
        scope.cancel("before entry")
        with scope: await asyncio.sleep(0)
        assert scope.cancelled_caught
        with move_on_after(0.01) as timeout: await sleep(10)
        assert timeout.timed_out and timeout.cancelled_caught
        with pytest.raises(TimeoutError):
            with fail_after(0.01): await sleep(10)
        await checkpoint()  # timeouts must also leave the parent task usable
        def broken(): raise ValueError("child failed")
        with pytest.raises(ExceptionGroup) as error:
            async with create_task_group() as tasks: tasks.start_soon(broken)
        assert [(type(e), str(e)) for e in error.value.exceptions] == [(ValueError, "child failed")]
    asyncio.run(asyncio.wait_for(story(), timeout=3))
