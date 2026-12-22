import time
from collections import deque
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
from typing import Any
from unittest.mock import patch
from uuid import uuid4

import pytest
from anyio import (
    CancelScope,
    Event,
    TaskHandle,
    create_task_group,
    sleep,
    wait_all_tasks_blocked,
)

from streaq.constants import REDIS_GROUP
from streaq.task import TaskStatus
from streaq.types import ReturnCoroutine, StreaqCancelled, StreaqError, StreaqRetry
from streaq.worker import Worker
from tests.conftest import run_worker, wait_for

pytestmark = pytest.mark.anyio


async def test_result_stream_multiple_readers(redis_url: str):
    worker = Worker(redis_url=redis_url, queue_name=uuid4().hex)
    other = Worker(redis_url=redis_url, queue_name=worker.queue_name)
    release = Event()

    @worker.task(ttl=None)
    async def answer() -> int:
        await release.wait()
        return 42

    async with run_worker(worker), other:
        task = await answer.enqueue()
        async with create_task_group() as tg:
            first = tg.start_soon(task.result, 3)
            second = tg.start_soon(other.result_by_id, task.id, 3)
            await wait_all_tasks_blocked()
            release.set()
            assert (
                (await first)
                == (await second)
                == (await other.result_by_id(task.id, 3))
            )
            assert first.return_value.result == 42
        key = worker._results_key + task.id
        assert await worker.redis.xlen(key) == 1
        assert await worker.redis.pttl(key) == -1


async def test_results_for_mixed_readers(worker: Worker):
    release = Event()

    @worker.task
    async def echo(value: int) -> int:
        if value == 2:
            await release.wait()
        return value

    async with run_worker(worker):
        ready = await echo.enqueue(1)
        await ready.result(3)
        pending = await echo.enqueue(2)
        async with create_task_group() as tg:
            batch = tg.start_soon(worker.results_for, [pending, ready, pending], 3)
            await wait_all_tasks_blocked()
            release.set()
            assert [r.result for r in await batch] == [2, 1, 2]
        assert await worker.results_for([]) == []


async def test_result_timeout(worker: Worker):
    @worker.task
    async def foobar() -> None:
        await sleep(5)

    async with run_worker(worker):
        task = await foobar.enqueue()
        with pytest.raises(TimeoutError):
            await task.result(3)


async def test_run_local(worker: Worker):
    @worker.task(timeout=3)
    async def foobar() -> bool:
        return True

    assert await foobar()


async def test_task_timeout(worker: Worker):
    @worker.task(timeout=timedelta(seconds=1))
    async def foobar() -> None:
        await sleep(5)

    async with run_worker(worker):
        task = await foobar.enqueue()
        res = await task.result(3)
        assert not res.success
        assert isinstance(res.exception, TimeoutError)


async def test_task_timeout_retries(worker: Worker):
    @worker.task(timeout=1, retry_timeouts=True)
    async def foobar() -> int:
        if foobar.context.tries == 1:
            await sleep(5)
        return foobar.context.tries

    async with run_worker(worker):
        task = await foobar.enqueue()
        res = await task.result(6)
        assert res.success
        assert res.result == 2


async def test_task_status(worker: Worker):
    @worker.task
    async def foobar() -> None:
        await sleep(2)

    async with worker:
        task = foobar.enqueue()
        assert await task.status() is None
        await task.start()
        assert await task.status() == TaskStatus.QUEUED
        task2 = await foobar.enqueue().start(delay=30)

    async with run_worker(worker):
        await wait_for(task.status, TaskStatus.RUNNING)
        await task.result(3)
        assert await task.status() == TaskStatus.DONE
        assert await task2.status() == TaskStatus.SCHEDULED


async def test_task_cron(worker: Worker):
    task_id = ""

    @worker.cron("30 9 1 1 *")
    async def cron1() -> bool:
        return True

    @worker.cron("* * * * * *")  # once/second
    async def cron2() -> None:
        nonlocal task_id
        task_id = cron2.context.task_id
        await sleep(0)

    schedule = worker._next_datetime(cron1.crontab)  # type: ignore
    assert schedule.day == 1 and schedule.month == 1
    async with run_worker(worker):
        # the cron job should fire and still be executing
        await wait_for(lambda: task_id)


async def test_task_info(worker: Worker):
    @worker.task
    async def foobar() -> None:
        pass

    async with worker:
        task = await foobar.enqueue().start(delay=5)
        task2 = await foobar.enqueue()
        info = await task.info()
        info2 = await task2.info()
        assert info and info.scheduled is not None
        assert info2 and info2.scheduled is None
        task.id = "fake"
        info3 = await task.info()
        assert info3 is None


async def test_task_retry(worker: Worker):
    @worker.task(timeout=10)
    async def foobar() -> int:
        if foobar.context.tries < 3:
            raise StreaqRetry("Retrying!")
        return foobar.context.tries

    async with run_worker(worker):
        task = await foobar.enqueue()
        res = await task.result(10)
        assert res.success
        assert res.result == 3


async def test_task_retry_with_delay(worker: Worker):
    @worker.task
    async def foobar() -> int:
        if foobar.context.tries == 1:
            raise StreaqRetry("Retrying!", delay=timedelta(seconds=3))
        return foobar.context.tries

    async with run_worker(worker):
        task = await foobar.enqueue()
        res = await task.result(5)
        assert res is not None
        assert res.success
        assert res.result == 2


async def test_task_retry_with_schedule(worker: Worker):
    @worker.task
    async def foobar() -> int:
        if foobar.context.tries == 1:
            raise StreaqRetry(
                "Retrying!", schedule=datetime.now() + timedelta(seconds=2)
            )
        return foobar.context.tries

    async with run_worker(worker):
        task = await foobar.enqueue()
        res = await task.result(6)
        assert res is not None
        assert res.success
        assert res.result == 2


async def test_task_failure(worker: Worker):
    @worker.task
    async def foobar() -> None:
        raise Exception("That wasn't supposed to happen!")

    async with run_worker(worker):
        task = await foobar.enqueue()
        res = await task.result(3)
        assert not res.success
        assert isinstance(res.exception, Exception)
        with pytest.raises(StreaqError):
            _ = res.result


async def test_task_retry_no_delay(worker: Worker):
    @worker.task
    async def foobar() -> bool:
        if foobar.context.tries == 1:
            raise StreaqRetry("Retrying!", delay=0)
        return True

    async with run_worker(worker):
        task = await foobar.enqueue()
        res = await task.result(3)
        assert res is not None
        assert res.success
        assert res.result


async def test_task_max_retries(worker: Worker):
    @worker.task
    async def foobar() -> None:
        raise StreaqRetry("Retrying!", delay=0)

    async with run_worker(worker):
        task = await foobar.enqueue()
        res = await task.result(3)
        assert res is not None
        assert not res.success
        assert isinstance(res.exception, StreaqError)


async def test_task_failed_abort(worker: Worker):
    @worker.task
    async def foobar() -> bool:
        return True

    async with run_worker(worker):
        task = await foobar.enqueue()
        result = await task.result(3)
        assert result.success
        assert result.result
        assert not await task.abort()


async def test_task_dependency(worker: Worker):
    @worker.task
    async def foobar() -> int:
        await sleep(1)
        return 1

    @worker.task
    async def double(val: int) -> int:
        return val * 2

    async with run_worker(worker):
        task = foobar.enqueue().start(delay=1)
        task2 = await task.then(double)()
        assert await task2.status() == TaskStatus.DEPENDS
        await task.result(3)
        result = await task2.result(3)
        assert result.success
        with pytest.raises(StreaqError):
            _ = result.exception


async def test_task_dependency_failed(worker: Worker):
    @worker.task
    async def foobar() -> int:
        raise Exception("Oh no!")

    @worker.task
    async def do_nothing(val: int) -> None:
        pass

    async with run_worker(worker):
        task = await foobar.enqueue().then(do_nothing)()
        res = await task.result(3)
        assert not res.success
        assert isinstance(res.exception, StreaqError)


async def test_task_dependency_aborted(worker: Worker):
    @worker.task
    async def foobar(val: int) -> int:
        return val + 1

    async with worker:
        task = await foobar.enqueue(1).then(foobar)()
        await task.abort(timeout=0)
    async with run_worker(worker):
        res = await task.result(3)
        assert not res.success
        assert isinstance(res.exception, StreaqError)


async def test_sync_task(worker: Worker):
    @worker.task
    def foobar() -> None:
        time.sleep(2)

    async with run_worker(worker):
        task = await foobar.enqueue()
        task2 = await foobar.enqueue()
        # this would time out if these were running sequentially
        handles: list[TaskHandle[Any]] = []
        async with create_task_group() as tg:
            handles.append(tg.create_task(task.result(3)))
            handles.append(tg.create_task(task2.result(3)))
        assert all(h.return_value.success for h in handles)


async def test_unsafe_enqueue(worker: Worker):
    @worker.task
    async def foobar(ret: int) -> int:
        return ret

    async with run_worker(worker):
        task = await worker.enqueue_unsafe(foobar.fn_name, 42)
        res = await task.result(3)
        assert res.success
        assert res.result == 42


async def test_chained_failed_dependencies(worker: Worker):
    @worker.task
    async def foobar() -> None:
        raise Exception("Oh no!")

    @worker.task
    async def child() -> None:
        pass

    async with run_worker(worker):
        task = foobar.enqueue().start(delay=timedelta(seconds=3))
        dep1 = task.then(child, forward=False)()
        dep2 = await dep1.then(child, forward=False)()
        await sleep(1)
        assert await task.abort(3)
        res1 = await dep1.result(3)
        res2 = await dep2.result(3)
        assert not res1.success and isinstance(res1.exception, StreaqError)
        assert not res2.success and isinstance(res2.exception, StreaqError)


async def test_task_priorities(redis_url: str):
    worker = Worker(
        redis_url=redis_url,
        queue_name=uuid4().hex,
        concurrency=4,
        priorities=["low", "high"],
    )

    @worker.task
    async def foobar() -> None:
        await sleep(1)

    async with worker:
        low = [foobar.enqueue().start(priority="low") for _ in range(4)]
        high = [foobar.enqueue().start(priority="high") for _ in range(4)]
        await worker.enqueue_many(low + high)

    async with run_worker(worker):
        results: list[TaskHandle[Any]] = []
        statuses: list[TaskHandle[Any]] = []
        async with create_task_group() as tg:
            for task in high:
                results.append(tg.start_soon(task.result, 3))
        async with create_task_group() as tg:
            for task in low:
                statuses.append(tg.start_soon(task.status))
        assert all(res.return_value.success for res in results)
        assert all(status.return_value != TaskStatus.DONE for status in statuses)


async def test_scheduled_task(worker: Worker):
    @worker.task
    async def foobar() -> None:
        pass

    dt = datetime.now() + timedelta(seconds=1)
    async with run_worker(worker):
        task = await foobar.enqueue().start(schedule=dt)
        assert await task.status() == TaskStatus.SCHEDULED
        res = await task.result(3)
        assert res.success


async def test_deadline_across_idle_timeouts(redis_url: str):
    worker = Worker(
        redis_url=redis_url,
        queue_name=uuid4().hex,
        priorities=["low", "high"],
        idle_timeout=0.2,
    )

    @worker.task
    async def foobar() -> None: ...

    async with worker:
        later = await foobar.enqueue().start(delay=60, priority="high")
    with patch.object(
        worker, "_enqueue_scheduled_tasks", wraps=worker._enqueue_scheduled_tasks
    ) as promote:
        async with run_worker(worker):
            await wait_for(lambda: worker.redis.xlen(worker._schedule_key), 0)
            earlier = await foobar.enqueue().start(delay=1, priority="low")
            assert (await earlier.result(3)).success
            assert await later.status() == TaskStatus.SCHEDULED
            # Startup and the earlier deadline only, not each idle timeout.
            assert promote.await_count == 2


async def test_bad_start_params(worker: Worker):
    @worker.task
    async def foobar() -> None:
        pass

    async with worker:
        with pytest.raises(StreaqError):
            await foobar.enqueue().start(delay=1, schedule=datetime.now())


@pytest.mark.parametrize("wait", [1, 0])
async def test_failed_abort(worker: Worker, wait: int):
    @worker.task(ttl=0)
    async def foobar() -> None:
        pass

    async with run_worker(worker):
        task = await foobar.enqueue().start()
        # finished without a stored result
        await wait_for(task.status, None)
        assert not await task.abort(wait)
        assert not await worker.redis.sismember(worker._abort_key, task.id)


async def test_sync_cron(worker: Worker):
    task_id = ""

    @worker.cron("* * * * * *")
    def cronjob() -> None:
        nonlocal task_id
        task_id = cronjob.context.task_id
        time.sleep(3)

    async with run_worker(worker):
        await wait_for(lambda: task_id)


async def test_cron_multiple_runs(worker: Worker):
    val = 0

    @worker.cron("* * * * * *")
    async def cronjob() -> None:
        nonlocal val
        val += 1

    async with run_worker(worker):
        await sleep(5)
        assert val > 1
        await wait_for(lambda: worker.redis.xlen(worker._schedule_key), 0)


async def test_middleware(worker: Worker):
    @worker.task
    async def foobar() -> int:
        return 2

    @worker.middleware
    def double(task: ReturnCoroutine) -> ReturnCoroutine:
        async def wrapper(*args: Any, **kwargs: Any) -> Any:
            result = await task(*args, **kwargs)
            return result * 2

        return wrapper

    async with run_worker(worker):
        task = await foobar.enqueue()
        res = await task.result(3)
        assert res.success
        assert res.result == 4


async def test_middleware_with_dependencies(redis_url: str):
    @asynccontextmanager
    async def lifespan() -> AsyncGenerator[int]:
        yield 1

    worker = Worker(redis_url=redis_url, queue_name=uuid4().hex, lifespan=lifespan)

    @worker.task
    async def foobar() -> int:
        return 2

    @worker.middleware
    def retry(task: ReturnCoroutine) -> ReturnCoroutine:
        async def wrapper(*args: Any, **kwargs: Any) -> Any:
            res: int = await task(*args, **kwargs)
            if worker.context + retry.context.tries <= res:
                raise StreaqRetry("Not enough!")
            return res

        return wrapper

    with pytest.raises(StreaqError):
        print(retry.context)

    async with run_worker(worker):
        task = await foobar.enqueue()
        res = await task.result(3)
        assert res.success
        assert res.result == 2


async def test_task_pipeline(worker: Worker):
    @worker.task
    async def double(val: int) -> int:
        return val * 2

    @worker.task
    async def is_even(val: int) -> bool:
        return val % 2 == 0

    async with run_worker(worker):
        task = await double.enqueue(1).then(double)().then(is_even)()
        res = await task.result(3)
        assert res.result and res.success


async def test_task_with_custom_name(worker: Worker):
    @worker.task(name="bar")
    async def foo() -> int:
        return 42

    async def foobar() -> None:
        return

    assert foo.fn_name == "bar"
    with pytest.raises(StreaqError):
        worker.task(name="bar")(foobar)

    @worker.task
    async def bar() -> int:
        return 10

    async with run_worker(worker):
        task1 = await worker.enqueue_unsafe("bar")
        task2 = await worker.enqueue_unsafe(bar.fn_name)
        task3 = await worker.enqueue_unsafe(foo.fn.__qualname__)
        handles: list[TaskHandle[Any]] = []
        async with create_task_group() as tg:
            handles.append(tg.start_soon(task1.result, 3))
            handles.append(tg.start_soon(task2.result, 3))
            handles.append(tg.start_soon(task3.result, 3))
        assert handles[0].return_value.result == 42
        assert handles[1].return_value.result == 10
        assert not handles[2].return_value.success


async def test_cron_with_custom_name(worker: Worker):
    task_id = ""

    @worker.cron("* * * * * *", name="foo")
    async def cronjob() -> None:
        nonlocal task_id
        task_id = cronjob.context.task_id
        await sleep(3)

    async def cronjob1() -> None:
        pass

    assert cronjob.fn_name == "foo"
    with pytest.raises(StreaqError):
        worker.cron("* * * * * *", name="foo")(cronjob1)

    async with run_worker(worker):
        await wait_for(lambda: task_id)
        assert await worker.status_by_id(task_id) == TaskStatus.RUNNING


@pytest.mark.parametrize("ttl", [60, 0])
@pytest.mark.parametrize("wait", [1, 0])
async def test_abort(worker: Worker, ttl: int, wait: int):
    @worker.task(ttl=ttl)
    async def foobar() -> None:
        await sleep(5)

    async with run_worker(worker):
        task = await foobar.enqueue()
        await sleep(wait)
        if ttl:
            assert await task.abort(3)
        else:
            # Cancellation still works, but there is no result to confirm it.
            assert not await task.abort(timeout=timedelta(milliseconds=100))
            await wait_for(task.status, None, timeout=3)
            assert worker.counters["aborted"] == 1


async def test_abort_unknown_id(worker: Worker):
    @worker.task
    async def foobar() -> None:
        pass

    async with run_worker(worker):
        assert not await worker.abort_by_id("missing")
        assert not await worker.redis.xlen(worker._schedule_key)
        assert not await worker.redis.sismember(worker._abort_key, "missing")
        task = await foobar.enqueue().start(id="missing")
        assert (await task.result(3)).success


async def test_abort_on_another_worker(redis_url: str):
    queue = uuid4().hex
    # Separate priorities ensure each worker owns exactly one task.
    first = Worker(redis_url=redis_url, queue_name=queue, priorities=["first"])
    second = Worker(redis_url=redis_url, queue_name=queue, priorities=["second"])

    async def sleeper() -> None:
        await sleep(10)

    async with create_task_group() as tg:
        local = first.task()(sleeper)
        remote = second.task()(sleeper)
        await tg.start(first.run_async)
        await tg.start(second.run_async)
        a = await local.enqueue()
        b = await remote.enqueue()
        await wait_for(first.running, 1)
        await wait_for(second.running, 1)
        assert await first.abort_by_id(b.id, timeout=3)
        await wait_for(lambda: first._notify_cursor != "0-0")
        assert first.running() == 1
        # A blocked reader must also see the first abort after the stream expires.
        await first.redis.pexpire(first._notify_key, 1)
        await wait_for(lambda: first.redis.exists([first._notify_key]), 0)
        assert await second.abort_by_id(a.id, timeout=3)
        tg.cancel_scope.cancel()


async def test_abort_notification_trimming(worker: Worker):
    async with worker:
        key = worker._notify_key
        # Approximate trimming only removes entire stream nodes.
        async with worker.redis.pipeline(transaction=False) as pipe:
            for i in range(1, 201):
                pipe.xadd(key, {"task_id": "old"}, identifier=f"{i}-0")
            pipe.xadd(key, {"task_id": "recent"})
        await worker.abort_by_id("missing", timeout=0)
        entries = await worker.redis.xrange(key)
        assert len(entries) < 201
        assert entries[-1].field_values["task_id"] == "recent"


async def test_abort_burst(worker: Worker, monkeypatch: pytest.MonkeyPatch):
    worker.idle_timeout = 10_500
    # Keep the listener paused until all notifications have been written.
    listen = worker.listen_for_aborts
    ready = Event()

    async def paused_listener() -> None:
        await ready.wait()
        await listen()

    monkeypatch.setattr(worker, "listen_for_aborts", paused_listener)

    release = Event()

    @worker.task
    async def sleeper() -> None:
        await release.wait()

    async with run_worker(worker):
        # A notification from before this ID was assigned must not cancel it.
        await worker.abort_by_id("reused", timeout=0)
        survivor = await sleeper.enqueue().start(id="reused")
        tasks = [await sleeper.enqueue() for _ in range(2)]
        await wait_for(worker.running, 3)
        for task in tasks:
            await task.abort(timeout=0)
        entries = await worker.redis.xrange(worker._notify_key)
        assert [e.field_values["task_id"] for e in entries] == [t.id for t in tasks]
        assert 0 < await worker.redis.pttl(worker._notify_key) <= worker.idle_timeout
        ready.set()
        for task in tasks:
            assert isinstance((await task.result(3)).exception, StreaqCancelled)
        release.set()
        assert (await survivor.result(3)).success


async def test_abort_during_claim(worker: Worker, monkeypatch: pytest.MonkeyPatch):
    claimed, resume = Event(), Event()
    deserialize = worker.deserialize

    async def paused_deserialize(data: Any) -> Any:
        claimed.set()
        await resume.wait()
        return await deserialize(data)

    monkeypatch.setattr(worker, "deserialize", paused_deserialize)

    @worker.task
    async def foobar() -> None:
        pytest.fail("aborted task ran")

    async with run_worker(worker):
        task = await foobar.enqueue()
        await wait_for(claimed.is_set)
        scope = worker._cancel_scopes[task.id]
        with patch.object(worker.redis, "sismember", side_effect=AssertionError):
            await task.abort(timeout=0)
            await wait_for(lambda: scope.cancel_called)
            resume.set()
            assert isinstance((await task.result(3)).exception, StreaqCancelled)
        assert task.id not in worker._cancel_scopes


async def test_abort_during_retry(worker: Worker):
    @worker.task
    async def retry() -> None:
        assert retry.context.tries == 1
        # Let the retry be scheduled before the abort can cancel the task.
        with CancelScope(shield=True):
            await worker.abort_by_id(retry.context.task_id, timeout=0)
            raise StreaqRetry(delay=1)

    async with run_worker(worker):
        task = await retry.enqueue()
        assert isinstance((await task.result(3)).exception, StreaqCancelled)


async def test_schedule_notifications(worker: Worker):
    @worker.task
    async def foobar() -> None: ...

    async with worker:
        start = int(time.time()) + 60
        for offset in (10, 20, 10, 0):
            await foobar.enqueue().start(
                schedule=datetime.fromtimestamp(start + offset)
            )
        entries = await worker.redis.xrange(worker._schedule_key)
        assert [int(e.field_values["timestamp"]) for e in entries] == [
            (start + 10) * 1000,
            start * 1000,
        ]

        priority = worker.priorities[-1]
        queue = worker._queue_key + priority
        stream = worker._stream_key + priority
        promote = worker._lib.publish_delayed_tasks
        assert await promote(queue, stream, start * 1000) == (start + 10) * 1000
        assert await promote(queue, stream, (start + 10) * 1000) == (start + 20) * 1000
        assert await promote(queue, stream, (start + 20) * 1000) is None
        assert await worker.redis.xlen(stream) == 4


async def test_delayed_batch_shared_deadline(worker: Worker):
    async with worker:
        priority = worker.priorities[-1]
        queue = worker._queue_key + priority
        stream = worker._stream_key + priority
        due = [str(i) for i in range(2001)]
        await worker.redis.zadd(queue, {task_id: 100 for task_id in due})
        await worker.redis.zadd(queue, {"later": 200})

        promote = worker._lib.publish_delayed_tasks
        assert await promote(queue, stream, 100) == 100
        assert await worker.redis.xlen(stream) == 1000
        with patch("streaq.worker.now_ms", return_value=100):
            assert await worker._enqueue_scheduled_tasks() == 100
            assert await worker._enqueue_scheduled_tasks() == 200
        entries = await worker.redis.xrange(stream)
        assert [e.field_values["task_id"] for e in entries] == sorted(due)
        assert await worker.redis.zcard(queue) == 1


async def test_abort_after_retry(worker: Worker):
    @worker.task
    async def retry() -> None:
        raise StreaqRetry(delay=60)

    async with run_worker(worker):
        task = await retry.enqueue()
        await wait_for(task.status, TaskStatus.SCHEDULED)
        groups = await worker.redis.xinfo_groups(worker._schedule_key)
        assert [group["name"] for group in groups] == [REDIS_GROUP]
        await wait_for(lambda: worker.redis.xlen(worker._schedule_key), 0)
        assert await task.abort(3)
        await wait_for(lambda: worker.redis.xlen(worker._schedule_key), 0)
        assert isinstance((await task.result(3)).exception, StreaqCancelled)


async def test_abort_delayed(worker: Worker):
    @worker.task
    async def foobar() -> None:
        pytest.fail("aborted delayed task ran")

    async with run_worker(worker):
        task = await foobar.enqueue().start(delay=10)
        assert await task.abort(3)
        assert isinstance((await task.result(3)).exception, StreaqCancelled)


async def test_task_expired(worker: Worker):
    @worker.task(expire=1)
    async def foobar() -> None:
        pass

    async with worker:
        task = await foobar.enqueue()
        await sleep(1)

    async with run_worker(worker):
        res = await task.result(3)
        assert not res.success and isinstance(res.exception, StreaqError)
        await wait_for(lambda: task.id not in worker._cancel_scopes)


@pytest.mark.parametrize("anyio_backend", ["asyncio"])
async def test_asyncio_enqueue(anyio_backend: str, worker: Worker):
    @worker.task
    async def foobar(val: int) -> int:
        return 0

    import asyncio

    async with worker:
        await asyncio.gather(*[foobar.enqueue(i) for i in range(5)])


async def test_dynamic_cron(worker: Worker):
    vals: list[int] = []

    @worker.task
    async def foobar(val: int) -> None:
        vals.append(val)

    async with run_worker(worker):
        task = await foobar.enqueue(1).start(schedule="* * * * * *")
        await wait_for(lambda: len(vals) >= 2)
        await task.unschedule()
        await sleep(2)
        last_len = len(vals)
        await sleep(2)
        assert last_len == len(vals)


async def test_bad_depends_task(worker: Worker):
    @worker.task
    async def foobar(val: int) -> None: ...

    with pytest.raises(StreaqError):
        print(foobar.context)


async def test_sync_direct(worker: Worker):
    @worker.task
    def sync_sleep() -> bool:
        time.sleep(1)
        return True

    with pytest.raises(StreaqError):
        await sync_sleep.enqueue()

    assert sync_sleep()


async def test_otherwise_fallback(worker: Worker):
    @worker.task
    async def maybe_fail(val: int) -> int:
        if val % 2 != 0:
            raise ValueError("odd")
        return val * 2

    @worker.task
    async def halve(val: int) -> int:
        return val // 2

    async with run_worker(worker):
        task = await maybe_fail.enqueue(1).otherwise(halve)()
        res = await task.result(3)
        assert res.success and res.result == 0


async def test_otherwise_skipped_on_success(worker: Worker):
    @worker.task
    async def maybe_fail(val: int) -> int:
        if val % 2 != 0:
            raise ValueError("odd")
        return val * 2

    @worker.task
    async def halve(val: int) -> int:
        return val // 2

    async with run_worker(worker):
        task = await maybe_fail.enqueue(2).otherwise(halve)()
        res = await task.result(3)
        assert res.success and res.result == 4


async def test_otherwise_then_after_fail(worker: Worker):
    @worker.task
    async def fail_task(val: int) -> int:
        raise ValueError("nope")

    @worker.task
    async def fallback(val: int) -> int:
        return val + 100

    @worker.task
    async def add_one(val: int) -> int:
        return val + 1

    async with run_worker(worker):
        task = await fail_task.enqueue(5).otherwise(fallback)().then(add_one)()
        res = await task.result(3)
        assert res.success
        assert res.result == 106  # fallback(5)+1


async def test_otherwise_then_after_success(worker: Worker):
    @worker.task
    async def ok(val: int) -> int:
        return val * 2

    @worker.task
    async def fallback(val: int) -> int:
        return val + 100

    @worker.task
    async def add_one(val: int) -> int:
        return val + 1

    async with run_worker(worker):
        task = await ok.enqueue(5).otherwise(fallback)().then(add_one)()
        res = await task.result(3)
        assert res.success and res.result == 11


async def test_otherwise_after_then_fails(worker: Worker):
    @worker.task
    async def produce(val: int) -> int:
        return val * 2

    @worker.task
    async def fail_consumer(val: int) -> int:
        raise ValueError("nope")

    @worker.task
    async def fallback(val: int) -> int:
        return val + 1

    async with run_worker(worker):
        task = await produce.enqueue(5).then(fail_consumer)().otherwise(fallback)()
        res = await task.result(3)
        assert res.success and res.result == 11


async def test_otherwise_after_then_succeeds(worker: Worker):
    @worker.task
    async def produce(val: int) -> int:
        return val * 2

    @worker.task
    async def consume(val: int) -> int:
        return val + 100

    @worker.task
    async def fallback(val: int) -> int:
        return val + 1

    async with run_worker(worker):
        task = await produce.enqueue(5).then(consume)().otherwise(fallback)()
        res = await task.result(3)
        assert res.success and res.result == 110


async def test_chained_otherwise_first_fails(worker: Worker):
    @worker.task
    async def fail_task(val: int) -> int:
        raise ValueError

    @worker.task
    async def ok(val: int) -> int:
        return val + 1

    @worker.task
    async def never(val: int) -> int:
        return -999

    async with run_worker(worker):
        task = await fail_task.enqueue(5).otherwise(ok)().otherwise(never)()
        res = await task.result(3)
        assert res.success and res.result == 6


async def test_chained_otherwise_all_fail(worker: Worker):
    @worker.task
    async def fail1(val: int) -> int:
        raise ValueError("1")

    @worker.task
    async def fail2(val: int) -> int:
        raise ValueError("2")

    @worker.task
    async def final(val: int) -> int:
        return val * 10

    async with run_worker(worker):
        task = await fail1.enqueue(5).otherwise(fail2)().otherwise(final)()
        res = await task.result(3)
        assert res.success and res.result == 50


async def test_otherwise_retries_exhaust(worker: Worker):
    @worker.task(max_tries=2)
    async def always_fail(val: int) -> int:
        raise StreaqRetry("nope", delay=0)

    @worker.task
    async def fallback(val: int) -> int:
        return val + 1

    async with run_worker(worker):
        task = await always_fail.enqueue(5).otherwise(fallback)()
        res = await task.result(5)
        assert res.success and res.result == 6


async def test_otherwise_retry_eventually_succeeds(worker: Worker):
    @worker.task
    async def flaky(val: int) -> int:
        if flaky.context.tries < 2:
            raise StreaqRetry("retry", delay=0)
        return val * 2

    @worker.task
    async def fallback(val: int) -> int:
        return -1

    async with run_worker(worker):
        task = await flaky.enqueue(5).otherwise(fallback)()
        res = await task.result(5)
        assert res.success and res.result == 10


async def test_otherwise_fallback_fails(worker: Worker):
    @worker.task
    async def fail(val: int) -> int:
        raise ValueError

    async with run_worker(worker):
        task = await fail.enqueue(5).otherwise(fail)()
        res = await task.result(3)
        assert not res.success


async def test_map(worker: Worker):
    @worker.task
    async def double(val: int) -> int:
        return val * 2

    async with run_worker(worker):
        task = await double.map([0, 1, 2])()
        res = await task.result(5)
        assert res.success and res.result == [0, 2, 4]


async def test_map_empty(worker: Worker):
    @worker.task
    async def double(val: int) -> int:
        return val * 2

    data: list[int] = []
    async with run_worker(worker):
        task = await double.map(data)()
        res = await task.result(5)
        assert res.success and res.result == []


async def test_map_sync_task(worker: Worker):
    @worker.task
    def triple(val: int) -> int:
        return val * 3

    async with run_worker(worker):
        task = await triple.map([1, 2])()
        res = await task.result(5)
        assert res.success and res.result == [3, 6]


async def test_map_kwargs(worker: Worker):
    @worker.task
    async def scale(val: int, factor: int) -> int:
        return val * factor

    async with run_worker(worker):
        task = await scale.map([1, 2, 3])(factor=3)
        res = await task.result(5)
        assert res.success and res.result == [3, 6, 9]


async def test_map_child_fails(worker: Worker):
    @worker.task(max_tries=1)
    async def boom(val: int) -> int:
        raise ValueError("nope")

    async with run_worker(worker):
        task = await boom.map([1, 2])()
        res = await task.result(5)
        assert not res.success


async def test_filter(worker: Worker):
    @worker.task
    async def is_even(val: int) -> bool:
        return val % 2 == 0

    async with run_worker(worker):
        task = await is_even.filter([0, 1, 2, 3])()
        res = await task.result(5)
        assert res.success and res.result == [0, 2]


async def test_filter_kwargs(worker: Worker):
    @worker.task
    async def divisible(val: int, by: int) -> bool:
        return val % by == 0

    async with run_worker(worker):
        task = await divisible.filter([1, 2, 3, 4, 5, 6])(by=3)
        res = await task.result(5)
        assert res.success and res.result == [3, 6]


async def test_map_then_filter(worker: Worker):
    @worker.task
    async def double(val: int) -> int:
        return val * 2

    @worker.task
    async def over_two(val: int) -> bool:
        return val > 2

    async with run_worker(worker):
        task = await double.map([0, 1, 2, 3])().filter(over_two)()
        res = await task.result(5)
        assert res.success and res.result == [4, 6]


async def test_filter_then_map(worker: Worker):
    @worker.task
    async def double(val: int) -> int:
        return val * 2

    @worker.task
    async def is_even(val: int) -> bool:
        return val % 2 == 0

    async with run_worker(worker):
        task = await is_even.filter([0, 1, 2, 3])().map(double)()
        res = await task.result(5)
        assert res.success and res.result == [0, 4]


async def test_map_over_set(worker: Worker):
    @worker.task
    async def uniques() -> set[int]:
        return {1, 2, 3}

    @worker.task
    async def double(val: int) -> int:
        return val * 2

    async with run_worker(worker):
        task = await uniques.enqueue().map(double)()
        res = await task.result(5)
        assert res.success and sorted(res.result) == [2, 4, 6]


async def test_map_over_deque(worker: Worker):
    @worker.task
    async def queued() -> deque[int]:
        return deque([1, 2, 3])

    @worker.task
    async def double(val: int) -> int:
        return val * 2

    async with run_worker(worker):
        task = await queued.enqueue().map(double)()
        res = await task.result(5)
        assert res.success and res.result == [2, 4, 6]


async def test_map_over_dict_keys(worker: Worker):
    @worker.task
    async def tally() -> dict[int, str]:
        return {1: "a", 2: "b"}

    @worker.task
    async def double(val: int) -> int:
        return val * 2

    async with run_worker(worker):
        task = await tally.enqueue().map(double)()
        res = await task.result(5)
        assert res.success and sorted(res.result) == [2, 4]


async def test_then_extra_args(worker: Worker):
    @worker.task
    async def double(val: int) -> int:
        return val * 2

    @worker.task
    async def combine(val: int, offset: int, *, scale: int = 1) -> int:
        return (val + offset) * scale

    async with run_worker(worker):
        task = await double.enqueue(2).then(combine)(1, scale=3)
        res = await task.result(5)
        assert res.success and res.result == 15


async def test_then_tuple_not_unpacked(worker: Worker):
    @worker.task
    async def pair() -> tuple[int, int]:
        return 1, 2

    @worker.task
    async def total(vals: tuple[int, int]) -> int:
        return sum(vals)

    async with run_worker(worker):
        task = await pair.enqueue().then(total)()
        res = await task.result(5)
        assert res.success and res.result == 3


async def test_then_forward_false(worker: Worker):
    @worker.task
    async def double(val: int) -> int:
        return val * 2

    async with run_worker(worker):
        ignored = await double.enqueue(2).then(double, forward=False)(5)
        res = await ignored.result(5)
        assert res.success and res.result == 10


async def test_otherwise_forward_false(worker: Worker):
    @worker.task
    async def maybe_fail(val: int) -> int:
        if val % 2 != 0:
            raise ValueError("odd")
        return val * 2

    @worker.task
    async def constant(val: int) -> int:
        return val

    async with run_worker(worker):
        failed = await maybe_fail.enqueue(1).otherwise(constant, forward=False)(42)
        passed = await maybe_fail.enqueue(2).otherwise(constant, forward=False)(42)
        # parent failed, so the fallback runs with its own args
        res = await failed.result(5)
        assert res.success and res.result == 42
        # parent succeeded, so the fallback passes its result through
        res = await passed.result(5)
        assert res.success and res.result == 4


async def test_fallback_retry_runs_again(worker: Worker):
    @worker.task
    async def boom(val: int) -> int:
        raise ValueError("nope")

    @worker.task
    async def flaky(val: int) -> int:
        if flaky.context.tries < 2:
            raise StreaqRetry("retry", delay=0)
        return val * 3

    async with run_worker(worker):
        # retries arrive without the parent's status, so this must rerun, not skip
        task = await boom.enqueue(2).otherwise(flaky)()
        res = await task.result(5)
        assert res.success and res.result == 6


async def test_fallback_below_dependency_failure(worker: Worker):
    @worker.task
    async def boom() -> int:
        raise ValueError("nope")

    @worker.task
    async def double(val: int) -> int:
        return val * 2

    @worker.task
    async def rescue(val: int) -> int:
        return -1

    async with run_worker(worker):
        task = await boom.enqueue().then(double)().otherwise(rescue)()
        res = await task.result(5)
        assert not res.success
        assert "Dependency failed" in str(res.exception)


async def test_chain_identical_retry(worker: Worker):
    runs: list[int] = []

    @worker.task
    async def double(val: int) -> int:
        runs.append(val)
        await sleep(1)
        return val * 2

    async with run_worker(worker):
        first = await double.enqueue(1).start(id="root").then(double)()
        # identical retry while the chain is still running
        second = await double.enqueue(1).start(id="root").then(double)()
        assert second.id == first.id
        res = await second.result(5)
        assert res.success and res.result == 4
        # and again after it's finished
        third = await double.enqueue(1).start(id="root").then(double)()
        res = await third.result(5)
        assert res.success and res.result == 4
        assert runs == [1, 2]


async def test_chain_reenqueue_no_orphan(worker: Worker):
    @worker.task
    async def double(val: int) -> int:
        return val * 2

    async with run_worker(worker):
        first = await double.enqueue(1).start(id="root").then(double)()
        await first.result(5)
        # re-enqueue the finished chain, eg. a retried orchestrator
        second = await double.enqueue(1).start(id="root").then(double)()
        assert second.id == first.id
        assert await second.status() == TaskStatus.DONE


async def test_cron_chain_raises(worker: Worker):
    @worker.cron("* * * * *")
    async def cronjob() -> int:
        return 1

    @worker.task
    async def double(val: int) -> int:
        return val * 2

    async with worker:
        with pytest.raises(StreaqError, match="can't be pipelined"):
            await cronjob.enqueue().start(schedule="* * * * *").then(double)()


async def test_expire_chain_raises(worker: Worker):
    @worker.task(expire=1)
    async def expires() -> int:
        return 1

    @worker.task
    async def double(val: int) -> int:
        return val * 2

    async with worker:
        with pytest.raises(StreaqError, match="expire"):
            await expires.enqueue().then(double)()


async def test_registered_map_extra_args(worker: Worker):
    @worker.task
    async def scale(val: int, factor: int) -> int:
        return val * factor

    @worker.task
    async def above(val: int, threshold: int) -> bool:
        return val > threshold

    async with run_worker(worker):
        mapped = await scale.map([1, 2, 3])(3)
        filtered = await above.filter([1, 2, 3])(1)
        res = await mapped.result(5)
        assert res.success and res.result == [3, 6, 9]
        res = await filtered.result(5)
        assert res.success and res.result == [2, 3]


async def test_task_map_extra_args(worker: Worker):
    @worker.task
    async def numbers() -> list[int]:
        return [1, 2, 3]

    @worker.task
    async def scale(val: int, factor: int) -> int:
        return val * factor

    @worker.task
    async def above(val: int, threshold: int) -> bool:
        return val > threshold

    async with run_worker(worker):
        task = await numbers.enqueue().map(scale)(2).filter(above)(3)
        res = await task.result(5)
        assert res.success and res.result == [4, 6]


async def test_info_child(worker: Worker):
    @worker.task
    async def double(val: int) -> int:
        return val * 2

    async with worker:
        root = double.enqueue(1)
        child = await root.then(double)()
        info = await root.info()
        assert info and info.child == child.id
        info = await child.info()
        assert info and info.child is None


async def test_custom_id_dedup(worker: Worker):
    runs: list[int] = []

    @worker.task
    async def foobar(val: int) -> int:
        runs.append(val)
        await sleep(1)
        return val

    async with run_worker(worker):
        await foobar.enqueue(1).start(id="dedup")
        # duplicate while the first is still running, different args are ignored
        second = await foobar.enqueue(2).start(id="dedup")
        assert (await second.result(5)).result == 1
        # duplicate after it's finished, while the result is still stored
        third = await foobar.enqueue(3).start(id="dedup")
        assert (await third.result(5)).result == 1
        assert runs == [1]


async def test_custom_id_dedup_delayed(worker: Worker):
    runs: list[int] = []

    @worker.task
    async def foobar(val: int) -> int:
        runs.append(val)
        return val

    async with run_worker(worker):
        await foobar.enqueue(1).start(id="delayed", delay=1)
        # the payload exists, so this neither runs early nor replaces the first
        second = await foobar.enqueue(2).start(id="delayed")
        assert (await second.result(5)).result == 1
        assert runs == [1]


async def test_custom_id_failure_blocks_reenqueue(worker: Worker):
    runs: list[int] = []

    @worker.task
    async def boom() -> None:
        runs.append(1)
        raise ValueError("nope")

    async with run_worker(worker):
        await (await boom.enqueue().start(id="failed")).result(5)
        # a failed result still holds the ID, requeue is the way to rerun
        second = await boom.enqueue().start(id="failed")
        assert not (await second.result(5)).success
        await sleep(1)
        assert runs == [1]


async def test_custom_id_ttl_zero_not_idempotent(worker: Worker):
    runs: list[int] = []

    @worker.task(ttl=0)
    async def foobar() -> None:
        runs.append(1)

    async with run_worker(worker):
        await foobar.enqueue().start(id="no-result")
        # finished without a stored result
        await wait_for(lambda: worker.status_by_id("no-result"), None)
        # so nothing left to dedup against
        await foobar.enqueue().start(id="no-result")
        await wait_for(lambda: len(runs) == 2)
        assert runs == [1, 1]


async def test_start_non_first_link_raises(worker: Worker):
    @worker.task
    async def double(val: int) -> int:
        return val * 2

    with pytest.raises(StreaqError, match="first task in a chain"):
        double.enqueue(1).then(double)().start(delay=1)


async def test_await_non_last_link_raises(worker: Worker):
    @worker.task
    async def double(val: int) -> int:
        return val * 2

    root = double.enqueue(1)
    middle = root.then(double)()
    middle.then(double)()
    async with worker:
        for task in (root, middle):
            with pytest.raises(StreaqError, match="last task of a chain"):
                await task
        # nothing was enqueued
        assert await root.status() is None


async def test_info_queued(worker: Worker):
    @worker.task
    async def foobar() -> None:
        pass

    async with worker:
        task = await foobar.enqueue()
        info = await task.info()
        assert info and info.status == TaskStatus.QUEUED


async def test_depends_status(worker: Worker):
    @worker.task
    async def sleeper(time: int) -> int:
        await sleep(time)
        return time

    async with run_worker(worker):
        child = await sleeper.enqueue(1).then(sleeper)()
        assert await child.status() == TaskStatus.DEPENDS
        info = await child.info()
        assert info and info.status == TaskStatus.DEPENDS
        waiting = await worker.get_tasks_by_status(TaskStatus.DEPENDS)
        assert child.id in {t.task_id for t in waiting}
        assert (await child.result(5)).result == 1


async def test_unknown_priority_raises(worker: Worker):
    @worker.task
    async def foobar() -> None:
        pass

    with pytest.raises(StreaqError, match="Invalid priority"):
        foobar.enqueue().start(priority="nope")
