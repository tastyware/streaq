import json
import os
import pickle
import secrets
import signal
import sys
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta
from threading import Lock
from typing import Any
from unittest.mock import MagicMock, patch
from uuid import uuid4

import anyio.lowlevel
import pytest
from anyio import (
    CancelScope,
    Event,
    TaskHandle,
    create_task_group,
    fail_after,
    gather,
    open_process,
    sleep,
)
from coredis import ClusterConnectionPool, ConnectionPool, RedisCluster
from coredis.connection import TCPLocation

from streaq import StreaqError, StreaqRetry, TaskFailed, TaskStatus, Worker
from streaq.constants import REDIS_GROUP, REDIS_HEALTH
from streaq.task import Task, TaskResult
from streaq.types import Streaq
from tests.conftest import run_worker, wait_for

NAME_STR = "Freddy"
pytestmark = pytest.mark.anyio


async def test_worker_redis(worker: Worker[None]):
    async with worker:
        await worker.redis.ping()


@pytest.mark.parametrize("burst", [False, True])
async def test_deadline_crossed_during_probe(basic: Worker[None], burst: bool):
    basic.burst = burst
    with (
        patch("streaq.worker.now_ms", side_effect=[100, 100, 101, 101]),
        patch.object(
            basic, "_enqueue_scheduled_tasks", side_effect=[101, StopAsyncIteration]
        ),
        patch.object(basic, "_read_streams_legacy", return_value=None) as reader,
        pytest.raises(StopAsyncIteration),
    ):
        await basic.producer(MagicMock(), MagicMock(), MagicMock())
    reader.assert_awaited_once_with(basic.prefetch)


async def test_deadline_during_continuous_reads(basic: Worker[None]):
    stream = next(iter(basic._stream_priorities))
    queue = MagicMock()
    with (
        patch("streaq.worker.now_ms", side_effect=[100, 100, 101, 102]),
        patch.object(
            basic, "_enqueue_scheduled_tasks", side_effect=[102, StopAsyncIteration]
        ),
        patch.object(
            basic,
            "_read_streams_legacy",
            return_value={stream: [("1-0", {}, None, None)]},
        ) as reader,
        pytest.raises(StopAsyncIteration),
    ):
        await basic.producer(queue, MagicMock(), MagicMock())
    assert reader.await_count == queue.send_nowait.call_count == 2


async def test_competing_schedule_readers(redis_url: str):
    first = Worker(redis_url=redis_url, queue_name=uuid4().hex)
    second = Worker(redis_url=redis_url, queue_name=first.queue_name)
    async with first, second:
        await first._lib.create_groups(REDIS_GROUP, *first._streams)
        await first.redis.xadd(first._schedule_key, {"timestamp": 100})
        results = await gather(
            *(
                worker._read_streams_max_count(1, 300)
                if worker._supports_max_count
                else worker._read_streams_legacy(1, 300)
                for worker in (first, second)
            )
        )
        assert sum(map(bool, results)) == 1


async def test_read_schedule_stream(worker: Worker[None]):
    async with worker:
        await worker._lib.create_groups(REDIS_GROUP, *worker._streams)
        readers = [worker._read_streams_legacy]
        if worker._supports_max_count:
            readers.append(worker._read_streams_max_count)
        for reader in readers:
            await worker.redis.xadd(worker._schedule_key, {"timestamp": 100})
            entries = await reader(1)
            assert entries
            assert entries[worker._schedule_key][0].field_values["timestamp"] == "100"
            with fail_after(2):
                assert not await reader(1, block=10)


@dataclass
class WorkerContext:
    name: str


@asynccontextmanager
async def deps() -> AsyncGenerator[WorkerContext]:
    yield WorkerContext(NAME_STR)


async def test_lifespan(redis_url: str):
    worker = Worker(redis_url=redis_url, lifespan=deps, queue_name=uuid4().hex)

    @worker.task
    async def foobar() -> bool:
        return worker.context.name == NAME_STR

    async with run_worker(worker):
        task = await foobar.enqueue()
        res = await task.result(3)
        assert res.success and res.result


async def test_health_check(redis_url: str):
    worker = Worker(
        redis_url=redis_url,
        idle_timeout=1,
        redis_kwargs={"decode_responses": True},
        queue_name=uuid4().hex,
    )
    async with run_worker(worker):
        health_key = f"{worker._prefix}{REDIS_HEALTH}:{worker.id}"
        assert await worker.redis.exists([health_key])
        await sleep(1.1)
        assert await worker.redis.exists([health_key])


async def test_queue_size(worker: Worker[None]):
    async with worker:
        assert await worker.queue_size() == 0


def raise_error(*args: Any, **kwargs: Any) -> Any:
    raise Exception("Couldn't serialize/deserialize!")


async def test_bad_serializer(redis_url: str):
    worker = Worker(redis_url=redis_url, serializer=raise_error, queue_name=uuid4().hex)

    @worker.task
    async def foobar() -> None:
        print("This can't print!")

    async with worker:
        with pytest.raises(StreaqError):
            await foobar.enqueue()


async def test_bad_deserializer(redis_url: str):
    worker = Worker(
        redis_url=redis_url, deserializer=raise_error, queue_name=uuid4().hex
    )

    @worker.task
    async def foobar() -> None:
        print("This can't print!")

    async with run_worker(worker):
        task = await foobar.enqueue()
        with pytest.raises(StreaqError):
            await task.result(3)


@pytest.mark.parametrize("use_json", [False, True])
async def test_unserializable_result(basic: Worker[None], use_json: bool):
    if use_json:
        basic.serializer, basic.deserializer = json.dumps, json.loads

    @basic.task
    async def bad_result() -> Any:
        return Lock()

    @basic.task
    async def bad_exception() -> None:
        raise ValueError(Lock())

    @basic.task
    async def good() -> int:
        return 42

    async with run_worker(basic):
        result = await (await bad_result.enqueue()).result(3)
        with pytest.raises(TaskFailed, match="Failed to serialize data"):
            raise result.exception

        failed = await (await bad_exception.enqueue()).result(3)
        assert failed.exception.module == "builtins"
        assert failed.exception.name == "ValueError"
        assert "lock" in failed.exception.message
        with pytest.raises(TaskFailed, match="^ValueError: .*lock"):
            raise failed.exception

        assert (await (await good.enqueue()).result(3)).result == 42


async def test_task_failed_exception(basic: Worker[None]):
    class InvalidStatus(Exception):
        def __init__(self, status: int) -> None:
            self.status = status

        def __str__(self) -> str:
            return f"Unexpected status: {self.status}"

    @basic.task
    async def bad_status() -> None:
        raise InvalidStatus(503)

    @basic.task
    async def bad_encoding() -> None:
        b"\xff".decode()

    async with run_worker(basic):
        result = await (await bad_status.enqueue()).result(3)
        assert result.exception.module == __name__
        assert result.exception.name == InvalidStatus.__qualname__
        assert (
            str(result.exception)
            == f"{__name__}.{InvalidStatus.__qualname__}: Unexpected status: 503"
        )
        result = await (await bad_encoding.enqueue()).result(3)
        assert str(result.exception).startswith("UnicodeDecodeError: ")


async def test_custom_serializer(worker: Worker[None]):
    worker.serializer = json.dumps
    worker.deserializer = json.loads

    @worker.task
    async def foobar() -> None:
        pass

    async with run_worker(worker):
        task = await foobar.enqueue()
        assert (await task.result(3)).success


async def test_uninitialized_worker(worker: Worker[None]):
    @worker.task
    async def foobar() -> None:
        print(worker.context)

    with pytest.raises(StreaqError):
        await foobar()
    with pytest.raises(StreaqError):
        await worker.redis.ping()
    with pytest.raises(StreaqError):
        await foobar.enqueue()


async def test_active_tasks(worker: Worker[None]):
    @worker.task
    async def foo() -> None:
        await sleep(10)

    n_tasks = 5
    async with run_worker(worker):
        tasks = [foo.enqueue() for _ in range(n_tasks)]
        await worker.enqueue_many(tasks)
        await sleep(3)
        assert worker.running() >= n_tasks


async def test_reclaim_backed_up(redis_url: str):
    queue_name = uuid4().hex
    worker = Worker(
        concurrency=2, redis_url=redis_url, queue_name=queue_name, idle_timeout=1
    )
    worker2 = Worker(redis_url=redis_url, queue_name=queue_name, idle_timeout=1)

    async def foo() -> None:
        await sleep(3)

    registered = worker.task()(foo)
    worker2.task()(foo)

    async with create_task_group() as tg:
        # run first worker which will pick up all tasks
        await tg.start(worker.run_async)
        # enqueue tasks
        tasks = [registered.enqueue() for _ in range(4)]
        await worker.enqueue_many(tasks)
        # run second worker which will pick up prefetched tasks
        await tg.start(worker2.run_async)

        results: list[TaskHandle[TaskResult[None]]] = []
        async with create_task_group() as tg2:
            for task in tasks:
                results.append(tg2.start_soon(task.result, 5))
        assert any(r.return_value.worker_id == worker2.id for r in results)

        tg.cancel_scope.cancel()


async def test_reclaim_idle_task(redis_url: str):
    worker2 = Worker(redis_url=redis_url, queue_name=uuid4().hex, idle_timeout=3)

    @worker2.task(name="foo")
    async def foo() -> None:
        await sleep(3)

    # get task ID
    task = foo.enqueue()
    # run separate worker which will enqueue and pick up task
    async with (
        await open_process(
            [sys.executable, "tests/failure.py", redis_url, task.id, worker2.queue_name]
        ) as process,
        worker2,
    ):
        while not await task.status():
            await sleep(1)
        # kill worker abruptly to disallow cleanup
        os.kill(process.pid, signal.SIGKILL)
        await process.wait()

    async with run_worker(worker2):
        assert (await task.result(10)).success


async def test_competing_cron_schedulers(redis_url: str):
    first = Worker(redis_url=redis_url, queue_name=uuid4().hex)
    second = Worker(redis_url=redis_url, queue_name=first.queue_name)
    calls = 0

    @first.task
    async def job() -> None:
        nonlocal calls
        calls += 1

    async with first, second:
        await first.redis.set(
            first._cron_data_key + "job", await job.enqueue().serialize(1)
        )
        await first.redis.hset(first._cron_registry_key, {"job": "* * * * *"})
        await first.redis.zadd(first._cron_schedule_key, {"job": 1})
        # Both workers discover the same occurrence before either advances it.
        workers = (first, second)
        batches = [
            await w._lib.fetch_cron_jobs(w._cron_schedule_key, w._cron_registry_key, 1)
            for w in workers
        ]
        priority = first.priorities[-1]
        stream = first._stream_key + priority
        for worker, (_, ready, tabs) in zip(workers, batches, strict=True):
            assert ready == ["job"]
            async with worker.redis.pipeline(transaction=False) as pipe:
                with patch.object(worker, "next_run", return_value=100):
                    worker.schedule_cron_jobs(Streaq(pipe), ready, tabs)
            # Promote before the stale write so ZADD can't hide a duplicate task ID.
            await worker._lib.publish_delayed_tasks(
                worker._queue_key + priority, stream, 100
            )
        assert await first.redis.xlen(stream) == 1
        await first.unschedule_by_id("job")

    first.burst = True
    with fail_after(3):
        await first.run_async()
    assert calls == 1


async def test_change_cron_schedule(redis_url: str):
    async def foo() -> None:
        pass

    worker = Worker(redis_url=redis_url, queue_name=uuid4().hex)
    foo1 = worker.cron("0 0 1 1 *")(foo)
    async with run_worker(worker):
        await sleep(2)
        assert worker.next_run(foo1.crontab) == int(  # type: ignore
            (await worker.redis.zscore(worker._cron_schedule_key, foo1.fn_name)) or 0
        )

    worker2 = Worker(redis_url=redis_url, queue_name=worker.queue_name)
    worker2.cron("1 0 1 1 *")(foo)  # 1 minute later
    async with run_worker(worker2):
        await sleep(2)
        assert worker.next_run(foo1.crontab) != int(  # type: ignore
            (await worker2.redis.zscore(worker._cron_schedule_key, foo1.fn_name)) or 0
        )


async def test_signed_data(redis_url: str):
    worker = Worker(
        redis_url=redis_url,
        queue_name=uuid4().hex,
        signing_secret=secrets.token_urlsafe(32),
    )

    @worker.task
    async def foo() -> str:
        return "bar"

    async with run_worker(worker):
        task = await foo.enqueue()
        res = await task.result(3)
        assert res.success and res.result == "bar"


async def test_sign_non_binary_data(redis_url: str):
    worker = Worker(
        redis_url=redis_url,
        queue_name=uuid4().hex,
        signing_secret=secrets.token_urlsafe(32),
        serializer=json.dumps,
    )

    @worker.task
    async def foo() -> str:
        return "bar"

    async with worker:
        with pytest.raises(StreaqError):
            await foo.enqueue()


async def test_corrupt_signed_data(redis_url: str):
    worker = Worker(
        redis_url=redis_url,
        queue_name=uuid4().hex,
        handle_signals=False,
        signing_secret=secrets.token_urlsafe(32),
    )

    @worker.task
    async def foo() -> str:
        return "bar"

    async with worker:
        task = await foo.enqueue()
        await worker.redis.set(
            worker._task_key + task.id, pickle.dumps({"f": "This is an attack!"})
        )

    async with run_worker(worker):
        res = await task.result(5)
        assert not res.success and res.exception.name == StreaqError.__qualname__


async def test_enqueue_many(worker: Worker[None]):
    @worker.task
    async def foobar(val: int) -> int:
        await sleep(1)
        return val

    async with worker:
        tasks = [foobar.enqueue(i) for i in range(10)]
        delayed = foobar.enqueue(1).start(delay=1)
        cron = foobar.enqueue(1).start(schedule="0 0 1 1 *")
        tasks.extend([delayed, cron])
        await worker.enqueue_many(tasks)
        assert await worker.queue_size() >= 10


async def test_bad_depends_worker(worker: Worker[None]):
    with pytest.raises(StreaqError):
        print(worker.context)
    with pytest.raises(StreaqError):
        print(worker.context)


async def test_custom_worker_id(redis_url: str):
    worker_id = uuid4().hex
    worker = Worker(redis_url=redis_url, queue_name=uuid4().hex, id=worker_id)

    assert worker.id == worker_id


async def test_burst_deadline_at_consumer_exit(basic: Worker[None]):
    basic.burst = True
    basic._count = 1
    basic._stream_empty_until = 101
    queue, scope = MagicMock(), MagicMock()
    queue.__aiter__.return_value = [{"task_id": "last"}]
    with (
        patch("streaq.worker.now_ms", return_value=101),
        patch.object(basic, "run_task"),
    ):
        await basic.consumer(queue, MagicMock(), scope)
    scope.cancel.assert_not_called()


async def test_burst_future_notification(worker: Worker[None]):
    @worker.task
    async def later() -> None:
        pytest.fail("future task ran early")

    worker.burst = True
    async with worker:
        task = await later.enqueue().start(delay=60)
    with fail_after(3):
        await worker.run_async()
    async with worker:
        assert await task.status() == TaskStatus.SCHEDULED
        # The original entry was acknowledged and a fresh one is available.
        assert await worker.redis.xlen(worker._schedule_key) == 1
        assert not (await worker.redis.xinfo_groups(worker._schedule_key))[0]["pending"]


async def test_deadline_with_full_prefetch(redis_url: str):
    worker = Worker(redis_url=redis_url, queue_name=uuid4().hex, concurrency=1)
    release = Event()

    @worker.task
    async def sleeper() -> None:
        await release.wait()

    async with run_worker(worker):
        try:
            delayed = await sleeper.enqueue().start(delay=1)
            await wait_for(lambda: worker.redis.xlen(worker._schedule_key), 0)
            await worker.enqueue_many(
                [sleeper.enqueue() for _ in range(worker.prefetch)]
            )
            await wait_for(lambda: worker._count, worker.prefetch)
            assert await delayed.status() == TaskStatus.SCHEDULED
            await wait_for(delayed.status, TaskStatus.QUEUED, timeout=3)
        finally:
            release.set()


async def test_shutdown_wakes_scheduler(basic: Worker[None]):
    @basic.task
    async def later() -> None: ...

    async with run_worker(basic):
        await later.enqueue().start(delay=60)
        await wait_for(lambda: basic.redis.xlen(basic._schedule_key), 0)
    async with basic:
        entries = await basic.redis.xrange(basic._schedule_key)
        assert [entry.field_values["timestamp"] for entry in entries] == ["0"]


async def test_recover_overdue_cron(worker: Worker[None]):
    worker.idle_timeout = 100
    queue = worker._queue_key + worker.priorities[-1]
    async with worker:
        # The first job lost its registry entry during unscheduling.
        await worker.redis.zadd(worker._cron_schedule_key, {"removed": 1, "due": 2})
        await worker.redis.hset(worker._cron_registry_key, {"due": "0 0 1 1 *"})
        await worker.redis.set(worker._cron_data_key + "due", "payload")
        async with create_task_group() as tg:
            tg.start_soon(worker.housekeeping, CancelScope())
            await wait_for(lambda: worker.redis.zcard(queue), 1)
            tg.cancel_scope.cancel()
        assert await worker.redis.zscore(worker._cron_schedule_key, "removed") == 1
        assert await worker.redis.zscore(
            worker._cron_schedule_key, "due"
        ) == worker.next_run("0 0 1 1 *")


async def test_recover_lost_deadline(redis_url: str):
    worker = Worker(
        redis_url=redis_url, queue_name=uuid4().hex, concurrency=1, idle_timeout=0.3
    )
    worker.prefetch = 1
    health_key = f"{worker._prefix}{REDIS_HEALTH}:doomed"
    release = Event()

    @worker.task
    async def sleeper() -> None:
        await release.wait()

    async with run_worker(worker):
        try:
            # Only the subprocess can consume the notification while we're saturated.
            await sleeper.enqueue()
            await wait_for(worker.running, 1)
            async with await open_process(
                [sys.executable, "tests/failure.py", redis_url, worker.queue_name]
            ) as process:
                try:
                    await wait_for(lambda: worker.redis.exists([health_key]))
                    delayed = await sleeper.enqueue().start(delay=1)
                    await wait_for(lambda: worker.redis.xlen(worker._schedule_key), 0)
                    assert await delayed.status() == TaskStatus.SCHEDULED
                finally:
                    process.kill()
                    await process.wait()
            assert not await worker.redis.xlen(worker._schedule_key)
            # No producer knows the deadline. Housekeeping must promote it anyway.
            await wait_for(delayed.status, TaskStatus.QUEUED, timeout=3)
        finally:
            release.set()
        assert (await delayed.result(3)).success
        await wait_for(lambda: worker._count, 0)


async def test_burst_after_execution(worker: Worker[None]):
    @worker.task
    async def sleeper(time: int) -> None:
        await sleep(time)

    worker.burst = True
    async with worker:
        tasks = [sleeper.enqueue(1) for _ in range(10)]
        await worker.enqueue_many(tasks)
    with fail_after(3):
        await worker.run_async()
    async with worker:
        results: list[TaskHandle[TaskResult[None]]] = []
        async with create_task_group() as tg:
            for task in tasks:
                results.append(tg.start_soon(task.result, 3))
        assert all(r.return_value.success for r in results)


def test_connection_pool(redis_url: str):
    pool = ConnectionPool.from_url(redis_url, decode_responses=True)
    worker = Worker(redis_pool=pool, queue_name=uuid4().hex)
    worker2 = Worker(redis_pool=pool, queue_name=worker.queue_name)
    assert worker._redis.connection_pool is worker2._redis.connection_pool


def test_connection_pool_illegal(redis_url: str):
    pool = ConnectionPool.from_url(redis_url, decode_responses=False, max_connections=4)
    with pytest.raises(StreaqError):
        _ = Worker(redis_pool=pool, queue_name=uuid4().hex)


def test_cluster_connection_pool():
    pool = ClusterConnectionPool(
        startup_nodes=[TCPLocation("cluster-1", 7000)], decode_responses=True
    )
    worker = Worker(redis_pool=pool, queue_name=f"{{{uuid4().hex}}}")
    worker2 = Worker(redis_pool=pool, queue_name=worker.queue_name)
    assert worker._redis.connection_pool is worker2._redis.connection_pool


async def test_duplicate_tasks(worker: Worker[None]):
    @worker.task(name="foobar")
    async def foobar() -> None: ...

    with pytest.raises(StreaqError):

        @worker.task(name="foobar")
        async def barfoo() -> None: ...


async def test_include_worker(redis_url: str, worker: Worker[None]):
    if worker._sentinel:
        worker2 = Worker(
            sentinel_nodes=[
                ("localhost", 26379),
                ("localhost", 26380),
                ("localhost", 26381),
            ],
            sentinel_master="mymaster",
            queue_name=worker.queue_name,
        )
    elif isinstance(worker._redis, RedisCluster):
        worker2 = Worker(
            cluster_nodes=[("localhost", 7000)], queue_name=worker.queue_name
        )
    else:
        worker2 = Worker(redis_url=redis_url, queue_name=worker.queue_name)

    @worker2.task
    async def foobar() -> None:
        await anyio.lowlevel.checkpoint()

    worker.include(worker2)
    async with run_worker(worker):
        task = await foobar.enqueue()
        res = await task.result(3)
        assert res.success


async def test_include_duplicate(redis_url: str, worker: Worker):
    if worker._sentinel:
        worker2 = Worker(
            sentinel_nodes=[
                ("localhost", 26379),
                ("localhost", 26380),
                ("localhost", 26381),
            ],
            sentinel_master="mymaster",
            queue_name=worker.queue_name,
        )
    elif isinstance(worker._redis, RedisCluster):
        worker2 = Worker(
            cluster_nodes=[("localhost", 7000)], queue_name=worker.queue_name
        )
    else:
        worker2 = Worker(redis_url=redis_url, queue_name=worker.queue_name)

    @worker.task(name="foobar")
    async def foobar() -> None: ...

    @worker2.task(name="foobar")
    async def barfoo() -> None: ...

    with pytest.raises(StreaqError):
        worker.include(worker2)


async def test_grace_period(redis_url: str):
    pool = ConnectionPool.from_url(redis_url, decode_responses=True)
    worker = Worker(redis_pool=pool, queue_name=uuid4().hex, grace_period=5)

    @worker.task
    async def foobar() -> None:
        await sleep(3)

    async with pool, create_task_group() as tg:
        await tg.start(worker.run_async)
        task = await foobar.enqueue()
        await wait_for(task.status, TaskStatus.RUNNING)
        os.kill(os.getpid(), signal.SIGINT)
        res = await task.result(7)
        assert res.success


async def test_grace_period_no_new_tasks(redis_url: str):
    pool = ConnectionPool.from_url(redis_url, decode_responses=True)
    worker = Worker(redis_pool=pool, queue_name=uuid4().hex, grace_period=5)

    @worker.task
    async def foobar() -> None:
        await sleep(3)

    async with pool:
        task = foobar.enqueue().start(delay=1)
        async with create_task_group() as tg:
            await tg.start(worker.run_async)
            await foobar.enqueue()
            await sleep(1)
            await task
            os.kill(os.getpid(), signal.SIGINT)
        async with worker:
            assert await task.status() == TaskStatus.SCHEDULED


async def test_no_grace_period(worker: Worker):
    @worker.task()
    async def sleeper(time: int) -> None:
        await sleep(time)

    with fail_after(3):
        async with run_worker(worker):
            tasks = [sleeper.enqueue(5) for _ in range(48)]
            await worker.enqueue_many(tasks)
            await sleep(1)


async def test_get_tasks_by_status_scheduled(worker: Worker):

    @worker.task()
    async def delayed_task(x: int) -> int:
        return x * 2

    async with worker:
        # Schedule tasks for future execution
        task1 = await delayed_task.enqueue(1).start(delay=timedelta(hours=1))
        task2 = await delayed_task.enqueue(2).start(delay=timedelta(hours=2))

        # Retrieve scheduled tasks
        scheduled = await worker.get_tasks_by_status(TaskStatus.SCHEDULED)
        task_ids = [t.task_id for t in scheduled]
        assert task1.id in task_ids
        assert task2.id in task_ids

        # Check task properties
        task = next(t for t in scheduled if t.task_id == task1.id)
        assert "delayed_task" in task.fn_name
        assert task.args[0] == 1
        assert task.status == TaskStatus.SCHEDULED
        assert task.scheduled is not None


async def test_get_tasks_by_status_scheduled_with_limit(worker: Worker):

    @worker.task()
    async def delayed_task() -> None:
        pass

    async with worker:
        # Schedule multiple tasks
        for _ in range(5):
            await delayed_task.enqueue().start(delay=timedelta(hours=1))

        # Test limit
        scheduled = await worker.get_tasks_by_status(TaskStatus.SCHEDULED, limit=2)
        assert len(scheduled) <= 2


async def test_get_tasks_by_status_queued(worker: Worker):
    @worker.task()
    async def foobar() -> None: ...

    async with worker:
        tasks = [foobar.enqueue() for _ in range(4)]
        await worker.enqueue_many(tasks)
        queued = await worker.get_tasks_by_status(TaskStatus.QUEUED)
        assert len(queued) == 4


async def test_get_tasks_by_status_running(worker: Worker):
    @worker.task()
    async def slow_task() -> None:
        await sleep(10)

    async with run_worker(worker):
        task = await slow_task.enqueue()
        await wait_for(task.status, TaskStatus.RUNNING)

        running = await worker.get_tasks_by_status(TaskStatus.RUNNING)
        assert len(running) >= 1
        found = next(r for r in running if r.task_id == task.id)
        assert found.status == TaskStatus.RUNNING


async def test_get_tasks_by_status_done(worker: Worker):
    @worker.task()
    async def quick_task(x: int) -> int:
        return x * 2

    async with run_worker(worker):
        task = await quick_task.enqueue(5)
        await task.result(3)

        completed = await worker.get_tasks_by_status(TaskStatus.DONE)
        assert len(completed) >= 1

        result = next((r for r in completed if "quick_task" in r.fn_name), None)
        assert result is not None
        assert result.success
        assert result.result == 10


async def test_get_tasks_by_status_empty_scheduled(worker: Worker):
    async with worker:
        scheduled = await worker.get_tasks_by_status(TaskStatus.SCHEDULED)
        assert scheduled == []


async def test_get_tasks_by_status_empty_done(worker: Worker):
    async with worker:
        completed = await worker.get_tasks_by_status(TaskStatus.DONE)
        assert completed == []


async def test_expire_anchored_at_due_time(worker: Worker):
    @worker.cron("* * * * *", expire=1)
    async def every_minute() -> None: ...

    async with run_worker(worker):
        task = await every_minute.enqueue().start(delay=2)
        result = await task.result(5)
        assert result.success


async def test_expire_stale_run(worker: Worker):
    @worker.cron("* * * * *", expire=1)
    async def every_minute() -> None: ...

    async with worker:
        task = await every_minute.enqueue().start(delay=1)
    await sleep(3)
    async with run_worker(worker):
        result = await task.result(5)
        assert not result.success
        assert "expired" in str(result.exception)


async def test_cron_no_expire(worker: Worker):
    @worker.cron("* * * * *")
    async def every_minute() -> None: ...

    async with create_task_group() as tg:
        await tg.start(worker.run_async)
        # simulate previously enqueued with old timestamp
        task = await every_minute.enqueue().start(schedule=datetime(2022, 2, 22))
        result = await task.result(5)
        assert result.success
        tg.cancel_scope.cancel()


async def test_dlq_parks(worker: Worker):
    worker.dlq_ttl = 60

    @worker.task
    async def raises() -> None:
        raise ValueError("nope")

    @worker.task(timeout=1)
    async def times_out() -> None:
        await sleep(3)

    @worker.task(max_tries=1)
    async def retries() -> None:
        raise StreaqRetry("again", delay=0)

    async with run_worker(worker):
        tasks = [
            await raises.enqueue(),
            await times_out.enqueue(),
            await retries.enqueue(),
            await worker.enqueue_unsafe("missing"),
        ]
        for task in tasks:
            assert not (await task.result(5)).success
            assert await task.status() == TaskStatus.DEAD
            info = await task.info()
            assert info and info.status == TaskStatus.DEAD
        dead = await worker.get_tasks_by_status(TaskStatus.DEAD)
        assert {r.task_id for r in dead} == {t.id for t in tasks}


async def test_dlq_parks_bad_payload(worker: Worker):
    worker.dlq_ttl = 60

    @worker.task
    async def foobar() -> None:
        pass

    # write the payload in a format the worker can't read
    worker.serializer, worker.deserializer = json.dumps, json.loads
    async with worker:
        task = await foobar.enqueue()
    worker.serializer, worker.deserializer = pickle.dumps, pickle.loads
    async with run_worker(worker):
        res = await task.result(5)
        assert not res.success and res.exception.name == StreaqError.__qualname__
        assert await task.status() == TaskStatus.DEAD


async def test_bad_payload_releases_child(worker: Worker):
    @worker.task
    async def foobar() -> int:
        return 1

    # DLQ off, so the root isn't parked and must release its child itself
    worker.serializer, worker.deserializer = json.dumps, json.loads
    async with worker:
        child = await foobar.enqueue().then(foobar, forward=False)()
    worker.serializer, worker.deserializer = pickle.dumps, pickle.loads
    async with run_worker(worker):
        # the child's payload is unreadable too, but it fails instead of hanging
        assert not (await child.result(5)).success


async def test_dlq_doesnt_park(worker: Worker):
    worker.dlq_ttl = 60

    @worker.task(expire=1)
    async def expires() -> None:
        pass

    @worker.task
    async def sleeper(time: int) -> None:
        await sleep(time)

    @worker.task
    async def boom() -> None:
        raise ValueError("nope")

    async with worker:
        expired = await expires.enqueue()
    await sleep(2)
    async with run_worker(worker):
        running = await sleeper.enqueue(5)
        delayed = await sleeper.enqueue(0).start(delay=10)
        fails = boom.enqueue()
        fallback = await fails.otherwise(sleeper, forward=False)(0)
        await sleep(1)
        assert await running.abort(3)
        assert await delayed.abort(3)
        assert (await fallback.result(5)).success
        tasks: list[Task[..., None]] = [expired, running, delayed, fails]
        for task in tasks:
            assert not (await task.result(5)).success
            assert await task.status() == TaskStatus.DONE
        dead = await worker.get_tasks_by_status(TaskStatus.DEAD)
        assert not {r.task_id for r in dead} & {t.id for t in tasks}


async def test_dlq_holds_child(worker: Worker):
    worker.dlq_ttl = 60
    calls: list[int] = []

    @worker.task
    async def flaky() -> int:
        calls.append(1)
        if len(calls) == 1:
            raise ValueError("nope")
        return 1

    @worker.task
    async def double(val: int) -> int:
        return val * 2

    async with run_worker(worker):
        parent = flaky.enqueue()
        child = await parent.then(double)()
        await parent.result(5)
        assert await parent.status() == TaskStatus.DEAD
        assert await child.status() == TaskStatus.DEPENDS
        # requeueing the parent resumes the chain
        assert await worker.requeue_by_id(parent.id)
        assert (await child.result(5)).result == 2


async def test_dlq_purge_fails_child(worker: Worker):
    worker.dlq_ttl = 60

    @worker.task
    async def boom() -> int:
        raise ValueError("nope")

    @worker.task
    async def double(val: int) -> int:
        return val * 2

    async with run_worker(worker):
        parent = boom.enqueue()
        child = await parent.then(double)()
        await parent.result(5)
        assert await worker.purge_by_id(parent.id)
        res = await child.result(5)
        assert not res.success and "Dependency failed" in str(res.exception)


async def test_dlq_sweep_fails_child(worker: Worker):
    worker.dlq_ttl = 1
    worker.idle_timeout = 1000

    @worker.task
    async def boom() -> int:
        raise ValueError("nope")

    @worker.task
    async def double(val: int) -> int:
        return val * 2

    async with run_worker(worker):
        parent = boom.enqueue()
        child = await parent.then(double)()
        res = await child.result(5)
        assert not res.success and "Dependency failed" in str(res.exception)


async def test_failed_result_kept_for_dlq_ttl(worker: Worker):
    worker.dlq_ttl = 10

    @worker.task(ttl=1)
    async def boom() -> None:
        raise ValueError("nope")

    async with run_worker(worker):
        task = await boom.enqueue()
        await task.result(5)
        await sleep(2)
        assert await task.status() == TaskStatus.DEAD


async def test_failed_result_kept_for_ttl(worker: Worker):
    @worker.task(ttl=1)
    async def boom() -> None:
        raise ValueError("nope")

    async with run_worker(worker):
        task = await boom.enqueue()
        assert await task.status() is not None
        await task.result(5)
        await sleep(2)
        assert await task.status() is None


async def test_unparked_failure_uses_ttl(worker: Worker):
    worker.dlq_ttl = 60

    @worker.task(ttl=1)
    async def foobar() -> None:
        pass

    async with run_worker(worker):
        # aborted tasks aren't parked, so dlq_ttl shouldn't extend their result
        task = await foobar.enqueue().start(delay=10)
        assert await task.abort(3)
        await sleep(2)
        assert await task.status() is None


async def test_dlq_ttl_none_persists(worker: Worker):
    worker.dlq_ttl = None

    @worker.task(expire=1)
    async def boom() -> None:
        raise ValueError("nope")

    async with run_worker(worker):
        task = await boom.enqueue()
        await task.result(5)
        # payload would have expired here without the persist
        await sleep(2)
        assert await task.status() == TaskStatus.DEAD


async def test_dead_sweep(worker: Worker):
    worker.dlq_ttl = 1
    worker.idle_timeout = 1000

    @worker.task
    async def boom() -> None:
        raise ValueError("nope")

    async with run_worker(worker):
        task = await boom.enqueue()
        await task.result(5)
        assert await worker.get_tasks_by_status(TaskStatus.DEAD)
        await sleep(3)
        # the result outlives dlq_ttl, so only the sweep can empty the listing
        assert await task.status() == TaskStatus.DONE
        assert await worker.get_tasks_by_status(TaskStatus.DEAD) == []


async def test_get_tasks_by_status_dead_empty(worker: Worker):
    worker.dlq_ttl = 60
    async with worker:
        assert await worker.get_tasks_by_status(TaskStatus.DEAD) == []


async def test_requeue(worker: Worker):
    worker.dlq_ttl = 60
    calls: list[int] = []

    @worker.task
    async def flaky() -> int:
        calls.append(flaky.context.tries)
        if len(calls) == 1:
            raise ValueError("first time")
        return flaky.context.tries

    async with run_worker(worker):
        task = await flaky.enqueue()
        assert not (await task.result(5)).success
        assert await worker.requeue_by_id(task.id)
        res = await task.result(5)
        # retry count was reset
        assert res.success and res.result == 1
        assert await task.status() == TaskStatus.DONE


async def test_requeue_concurrent(worker: Worker):
    worker.dlq_ttl = 60
    calls: list[int] = []

    @worker.task
    async def flaky() -> None:
        calls.append(1)
        if len(calls) == 1:
            raise ValueError("first time")

    async with run_worker(worker):
        task = await flaky.enqueue()
        await task.result(5)
        handles: list[TaskHandle[bool]] = []
        async with create_task_group() as tg:
            for _ in range(2):
                handles.append(tg.start_soon(worker.requeue_by_id, task.id))
        assert sorted(h.return_value for h in handles) == [False, True]
        assert (await task.result(5)).success
        await sleep(1)
        assert len(calls) == 2


async def test_requeue_chained_link_keeps_args(worker: Worker):
    worker.dlq_ttl = 60
    calls: list[int] = []

    @worker.task
    async def double(val: int) -> int:
        return val * 2

    @worker.task
    async def flaky_add(val: int) -> int:
        calls.append(val)
        if len(calls) == 1:
            raise ValueError("first time")
        return val + 1

    async with run_worker(worker):
        child = await double.enqueue(2).then(flaky_add)()
        assert not (await child.result(5)).success
        assert await worker.requeue_by_id(child.id)
        res = await child.result(5)
        assert res.success and res.result == 5
        assert calls == [4, 4]


async def test_purge(worker: Worker):
    worker.dlq_ttl = 60

    @worker.task
    async def boom() -> None:
        raise ValueError("nope")

    async with run_worker(worker):
        task = await boom.enqueue()
        await task.result(5)
        assert await worker.purge_by_id(task.id)
        assert await task.status() is None
        assert await worker.get_tasks_by_status(TaskStatus.DEAD) == []


async def test_requeue_purge_not_dead(worker: Worker):
    worker.dlq_ttl = 60

    @worker.task
    async def foobar() -> None:
        pass

    async with run_worker(worker):
        task = await foobar.enqueue()
        assert (await task.result(5)).success
        for task_id in (task.id, "nonexistent"):
            assert not await worker.requeue_by_id(task_id)
            assert not await worker.purge_by_id(task_id)
        assert await task.status() == TaskStatus.DONE


async def test_abort_and_failure_counters(worker: Worker):
    @worker.task
    async def boom() -> None:
        raise StreaqError("Task aborted by user!")

    @worker.task
    async def sleeper(time: int) -> None:
        await sleep(time)

    async with run_worker(worker):
        failed = await boom.enqueue()
        running = await sleeper.enqueue(5)
        delayed = await sleeper.enqueue(0).start(delay=10)
        assert not (await failed.result(5))._aborted
        await sleep(1)
        assert await running.abort(3)
        assert await delayed.abort(3)
        assert worker.counters["failed"] == 1
        assert worker.counters["aborted"] == 2


async def test_enqueue_many_chains(worker: Worker):
    @worker.task
    async def double(val: int) -> int:
        return val * 2

    tasks: list[Task[Any, int]] = [
        double.enqueue(1),
        double.enqueue(2).then(double)(),
        double.enqueue(3).then(double)().then(double)(),
    ]
    async with run_worker(worker):
        await worker.enqueue_many(tasks)
        results = await worker.results_for(tasks, timeout=5)
        assert [r.result for r in results] == [2, 8, 24]


async def test_enqueue_many_rejects_chain_root(worker: Worker):
    @worker.task
    async def double(val: int) -> int:
        return val * 2

    plain = double.enqueue(1)
    root = double.enqueue(2)
    root.then(double)()
    async with worker:
        with pytest.raises(StreaqError, match="last task of a chain"):
            await worker.enqueue_many([plain, root])
        # nothing in the batch was enqueued
        assert await plain.status() is None
