from __future__ import annotations

import hmac
import inspect
import math
import pickle
import signal
from collections import defaultdict
from collections.abc import AsyncGenerator, Awaitable, Callable, Collection, Sequence
from contextlib import (
    AbstractAsyncContextManager,
    AsyncExitStack,
    asynccontextmanager,
    suppress,
)
from contextvars import ContextVar
from datetime import UTC, datetime, timedelta, tzinfo
from functools import partial
from itertools import count
from textwrap import shorten
from typing import Any, Generic, Literal, Self, cast, overload
from uuid import NAMESPACE_OID, uuid4, uuid5

from anyio import (
    TASK_STATUS_IGNORED,
    AsyncContextManagerMixin,
    CancelScope,
    CapacityLimiter,
    create_memory_object_stream,
    create_task_group,
    current_time,
    fail_after,
    gather,
    get_cancelled_exc_class,
    move_on_after,
    open_signal_receiver,
    run,
    sleep,
)
from anyio.abc import TaskStatus as AnyStatus
from anyio.lowlevel import checkpoint_if_cancelled
from anyio.streams.memory import MemoryObjectReceiveStream, MemoryObjectSendStream
from coredis import (
    ClusterConnectionPool,
    ConnectionPool,
    PureToken,
    Redis,
    RedisCluster,
    Sentinel,
)
from coredis.client import Client
from coredis.commands import CommandRequest
from coredis.connection import TCPLocation
from coredis.exceptions import RedisError, StreamConsumerGroupError
from coredis.response.types import ScoredMember
from cronsim import CronSim

from streaq import logger
from streaq.constants import (
    REDIS_ABORT,
    REDIS_ABORT_SET,
    REDIS_CRON,
    REDIS_DEAD,
    REDIS_DEPENDS_SET,
    REDIS_GROUP,
    REDIS_HEALTH,
    REDIS_NOTIFY,
    REDIS_PREFIX,
    REDIS_PREVIOUS,
    REDIS_QUEUE,
    REDIS_RESULT,
    REDIS_RESULTS_SET,
    REDIS_RETRY,
    REDIS_RUNNING_SET,
    REDIS_SCHEDULE,
    REDIS_STREAM,
    REDIS_TASK,
    UTILITIES_FILTER,
    UTILITIES_MAP,
    VERSION,
)
from streaq.task import (
    AsyncRegisteredTask,
    RegisteredMiddleware,
    SyncRegisteredTask,
    Task,
    TaskInfo,
    TaskResult,
    TaskStatus,
    _task_context,
)
from streaq.types import (
    AsyncCron,
    AsyncTask,
    C,
    CronDecorator,
    Entries,
    Middleware,
    P,
    R_co,
    ReadStreamsCallback,
    StreamMessage,
    Streaq,
    StreaqCancelled,
    StreaqError,
    StreaqRetry,
    SyncCron,
    SyncTask,
    T,
    TaskData,
    TaskDecorator,
    is_async_task,
)
from streaq.utils import datetime_ms, now_ms, to_ms, to_seconds


@asynccontextmanager
async def _lifespan() -> AsyncGenerator[Any]:
    yield None


async def _placeholder() -> None: ...


_FAR_FUTURE_MS = int(1e14)  # Nov 16, 5138
_worker_context = ContextVar[Any]("_worker_context")


class Worker(AsyncContextManagerMixin, Generic[C]):
    """
    Worker object that fetches and executes tasks from a queue.

    :param redis_url: connection URI for Redis
    :param redis_pool: coredis connection pool for Redis client
    :param redis_kwargs: additional keyword arguments for Redis client
    :param concurrency: number of tasks the worker can run simultaneously
    :param sync_concurrency:
        max number of synchronous tasks the worker can run simultaneously
        in separate threads; defaults to the same as ``concurrency``
    :param queue_name: name of queue in Redis
    :param priorities: list of priorities from lowest to highest
    :param prefetch:
        max number of tasks to prefetch from Redis, defaults to ``concurrency``
    :param lifespan:
        async context manager that wraps worker execution and provides task
        dependencies
    :param serializer: function to serialize task data for Redis
    :param deserializer: function to deserialize task data from Redis
    :param tz: timezone to use for cron jobs
    :param handle_signals: whether to handle signals for graceful shutdown
    :param signing_secret:
        if provided, used to sign data stored in Redis, which can improve security
        especially if using pickle. For binary serializers only. You can generate
        a key using secrets, for example: `secrets.token_urlsafe(32)`
    :param idle_timeout:
        the number of seconds to wait before re-enqueuing idle tasks (either
        prefetched tasks that don't run, or running tasks that become unresponsive)
    :param grace_period:
        the number of seconds after receiving SIGINT or SIGTERM to wait for tasks to
        finish before performing a hard shutdown
    :param anyio_backend: anyio backend to use, either Trio or asyncio
    :param anyio_kwargs: extra arguments to pass to anyio backend
    :param sentinel_nodes: list of (address, port) tuples to create sentinel from
    :param sentinel_master: name of sentinel master to use
    :param sentinel_kwargs: extra arguments to pass to sentinel (but not instances)
    :param cluster_nodes: list of (address, port) tuples to create cluster from
    :param id: custom worker ID
    :param dlq_ttl:
        time to preserve failed tasks in a dead-letter queue, if 0 DLQ is disabled.
        results of parked tasks are kept for max(task_ttl, dlq_ttl)
    :param utility_ttl: time to store utility results in Redis (map, filter)
    """

    def __init__(
        self,
        redis_url: str = "redis://localhost:6379",
        redis_pool: ConnectionPool[Any] | ClusterConnectionPool | None = None,
        redis_kwargs: dict[str, Any] | None = None,
        concurrency: int = 16,
        sync_concurrency: int | None = None,
        queue_name: str = "default",
        priorities: list[str] | None = None,
        prefetch: int | None = None,
        lifespan: Callable[[], AbstractAsyncContextManager[C]] = _lifespan,
        serializer: Callable[
            [Any], bytes | str | Awaitable[bytes | str]
        ] = pickle.dumps,
        deserializer: Callable[[bytes], Any] = pickle.loads,
        tz: tzinfo = UTC,
        handle_signals: bool = True,
        signing_secret: str | None = None,
        idle_timeout: timedelta | float = 60,
        grace_period: int = 0,
        anyio_backend: Literal["asyncio", "trio"] = "asyncio",
        anyio_kwargs: dict[str, Any] | None = None,
        sentinel_nodes: list[tuple[str, int]] | None = None,
        sentinel_master: str = "mymaster",
        sentinel_kwargs: dict[str, Any] | None = None,
        cluster_nodes: list[tuple[str, int]] | None = None,
        id: str | None = None,
        dlq_ttl: timedelta | int | None = 0,
        utility_ttl: timedelta | int | None = timedelta(minutes=5),
    ) -> None:
        # Redis connection
        redis_kwargs = redis_kwargs.copy() if redis_kwargs else {}
        if redis_kwargs.pop("decode_responses", None) is not None:
            logger.warning("decode_responses ignored in redis_kwargs")
        if redis_pool and not redis_pool.decode_responses:
            raise StreaqError(
                "Worker can't use a connection pool with `decode_responses=False`!"
            )
        self._sentinel = self._cluster = None
        if sentinel_nodes:
            self._sentinel = Sentinel(
                [TCPLocation(*n) for n in sentinel_nodes],
                decode_responses=True,
                sentinel_kwargs=sentinel_kwargs,
                **redis_kwargs,
            )
            self._redis: Redis[str] | RedisCluster[str] = self._sentinel.primary_for(
                sentinel_master
            )
        elif cluster_nodes:
            self._cluster = self._redis = RedisCluster(
                startup_nodes=[TCPLocation(*n) for n in cluster_nodes],
                decode_responses=True,
                max_connections_per_node=True,
                **redis_kwargs,
            )
        elif isinstance(redis_pool, ClusterConnectionPool):
            self._cluster = self._redis = RedisCluster(
                connection_pool=redis_pool, decode_responses=True, **redis_kwargs
            )
        else:
            if redis_pool:
                self._redis = Redis(
                    connection_pool=redis_pool, decode_responses=True, **redis_kwargs
                )
            else:
                self._redis = Redis.from_url(
                    redis_url, decode_responses=True, **redis_kwargs
                )
        # user-facing properties
        self.concurrency = concurrency
        self.queue_name = queue_name
        self.priorities = list(reversed(priorities or ["normal"]))
        self.prefetch = (prefetch or concurrency) + concurrency
        self.handle_signals = handle_signals
        self.grace_period = grace_period
        #: mapping of task name -> task wrapper
        self.registry: dict[
            str, AsyncRegisteredTask[Any, Any] | SyncRegisteredTask[Any, Any]
        ] = {}
        #: mapping of type of task -> number of tasks of that type
        #: eg ``{"completed": 4, "failed": 1, "retried": 0}``
        self.counters: dict[str, int] = defaultdict(int)
        #: unique ID of worker
        self.id = id or uuid4().hex[:8]
        self.serializer = serializer
        self.deserializer = deserializer
        self.tz = tz
        #: whether to shut down the worker when the queue is empty; set via CLI
        self.burst = False
        # save anyio configuration
        self.anyio_backend = anyio_backend
        self.anyio_kwargs = anyio_kwargs or {}
        #: list of middlewares added to the worker
        self.middlewares: list[RegisteredMiddleware] = []
        self.signing_secret = signing_secret.encode() if signing_secret else None
        self.sync_concurrency = sync_concurrency or concurrency
        self.lifespan = lifespan()
        self.idle_timeout = to_ms(idle_timeout)
        self.dlq_ttl = dlq_ttl
        # internal objects
        self._cancel_scopes: dict[str, CancelScope] = {}
        self._running_tasks: dict[str, set[str]] = defaultdict(set)
        self._limiter: CapacityLimiter = CapacityLimiter(self.sync_concurrency)
        self._initialized = self._running = False
        self._async_serializer = inspect.iscoroutinefunction(serializer)
        self._async_deserializer = inspect.iscoroutinefunction(deserializer)
        self._count = 0
        self._stream_empty_until = 0
        # precalculate Redis prefixes
        major_version = VERSION.split(".")[0]
        self._prefix = REDIS_PREFIX + f"v{major_version}:" + self.queue_name
        self._cron_data_key = self._prefix + REDIS_CRON + "data:"
        self._cron_registry_key = self._prefix + REDIS_CRON + "jobs"
        self._cron_schedule_key = self._prefix + REDIS_CRON + "schedule"
        self._queue_key = self._prefix + REDIS_QUEUE
        self._schedule_key = self._prefix + REDIS_SCHEDULE
        self._stream_key = self._prefix + REDIS_STREAM
        self._dead_key = self._prefix + REDIS_DEAD
        self._task_key = self._prefix + REDIS_TASK
        self._results_key = self._prefix + REDIS_RESULT
        self._abort_key = self._prefix + REDIS_ABORT_SET
        # for notifications that should wake all workers (but never require effort from
        # all workers, to avoid a thundering herd)
        self._notify_key = self._prefix + REDIS_NOTIFY
        self._notify_cursor = "0-0"
        self._aborted_key = self._prefix + REDIS_ABORT
        self._previous_key = self._prefix + REDIS_PREVIOUS
        self._results_set = self._prefix + REDIS_RESULTS_SET
        self._retry_key = self._prefix + REDIS_RETRY
        self._running_set = self._prefix + REDIS_RUNNING_SET
        self._depends_set = self._prefix + REDIS_DEPENDS_SET
        self._supports_max_count = False
        self._stream_priorities = {self._stream_key + p: p for p in self.priorities}
        self._streams = dict.fromkeys(
            (self._schedule_key, *self._stream_priorities), ">"
        )
        self._filter: AsyncRegisteredTask[..., list[Any]] = AsyncRegisteredTask(
            fn=partial(_filter, self),
            fn_name=UTILITIES_FILTER,
            worker=self,
            ttl=utility_ttl,
        )
        self._map: AsyncRegisteredTask[..., list[Any]] = AsyncRegisteredTask(
            fn=partial(_map, self),
            fn_name=UTILITIES_MAP,
            worker=self,
            ttl=utility_ttl,
        )
        self._utilities = {UTILITIES_FILTER: self._filter, UTILITIES_MAP: self._map}

    def include(self, other: Worker[Any]) -> None:
        """
        Copy another worker's tasks and cron jobs to the current worker.

        This works by modifying the included worker's tasks to point to this worker
        instead. Since only one worker should be running per process, this generally
        works as expected. If you want to run a worker that is included in another
        worker elsewhere, make sure the included worker isn't aware of its parent
        worker at import time.

        :param other: worker to copy tasks and cron jobs from
        """
        for name, task in other.registry.items():
            if name in self.registry:
                raise StreaqError(f"Duplicate task {name} in worker {self.id}!")
            task.worker = self
            self.registry[name] = task

    def running(self) -> int:
        """
        Get the number of currently running tasks in the worker.
        """
        return len(self._cancel_scopes)

    def __str__(self) -> str:
        counters = dict(sorted((k, v) for k, v in self.counters.items() if v))
        if self._cancel_scopes:
            counters["running"] = self.running()
        counters_str = repr(counters).replace("'", "")
        return f"worker {self.id} {counters_str}"

    @asynccontextmanager
    async def __asynccontextmanager__(self) -> AsyncGenerator[Self]:
        async with AsyncExitStack() as stack:
            if self._sentinel:
                await stack.enter_async_context(
                    self._sentinel.__asynccontextmanager__()
                )
            await stack.enter_async_context(self._redis.__asynccontextmanager__())
            logger.debug(f"Redis connection established in worker {self.id}")
            if self.deserializer is pickle.loads and not self.signing_secret:
                logger.warning(
                    "No signing secret set! An attacker who gains Redis access can "
                    "run arbitrary code on workers!"
                )
            # register lua scripts from library if not present
            if not await self._redis.function_list(Streaq.NAME):
                await self._redis.function_load(Streaq.CODE, replace=True)  # type: ignore
            self._lib = Streaq(self._redis)
            # check if new XREADGROUP arguments are supported
            await self._check_xreadgroup_compatibility()
            self._cancelled_class = get_cancelled_exc_class()
            self._initialized = True
            yield self

    async def _check_xreadgroup_compatibility(self) -> None:
        try:
            await self._redis.xreadgroup(
                REDIS_GROUP, self.id, {uuid4().hex: ">"}, max_count=10
            )
        except StreamConsumerGroupError:  # pragma: gated cover[xreadgroup-max-count]
            self._supports_max_count = True
        except RedisError:  # pragma: gated cover[xreadgroup-no-max-count]
            pass  # syntax is invalid

    @property
    def redis(self) -> Redis[str] | RedisCluster[str]:
        """
        Worker's coredis client instance.

        Only available inside the worker's context manager.
        """
        if not self._initialized:
            raise StreaqError("Worker not initialized, use the async context manager!")
        return self._redis

    @property
    def context(self) -> C:
        """
        Get the workers's unique context. Only available in running workers.
        """
        if not self._running:
            raise StreaqError("Context is only available in running workers!")
        return cast(C, _worker_context.get())

    def _register(
        self,
        fn: Callable[..., Any],
        crontab: str | None,
        name: str | None,
        **options: Any,
    ) -> AsyncRegisteredTask[Any, Any] | SyncRegisteredTask[Any, Any]:
        if (fn_name := name or fn.__qualname__) in self.registry:
            raise StreaqError(f"A task named {fn_name} has already been registered!")
        options |= {"fn_name": fn_name, "crontab": crontab, "worker": self}
        task: AsyncRegisteredTask[Any, Any] | SyncRegisteredTask[Any, Any] = (
            AsyncRegisteredTask(fn=fn, **options)
            if is_async_task(fn)
            else SyncRegisteredTask(fn=fn, **options)
        )
        self.registry[fn_name] = task
        return task

    def cron(
        self,
        tab: str,
        *,
        expire: timedelta | int | None = None,
        max_tries: int | None = 3,
        name: str | None = None,
        retry_timeouts: bool = False,
        silent: bool = False,
        timeout: timedelta | int | None = None,
        ttl: timedelta | int | None = timedelta(minutes=5),
    ) -> CronDecorator:
        """
        Register a task to be run at regular intervals as specified.

        :param tab:
            crontab for scheduling, follows the specification
            `here <https://github.com/josiahcarlson/parse-crontab?tab=readme-ov-file#description>`_.
        :param expire:
            time beyond scheduled run time at which to dequeue the task, if None will
            never be dequeued. Not compatible with strong idempotency guarantees or
            dead-letter queue.
        :param max_tries:
            number of times to retry the task should it fail during execution
        :param name: use a custom name for the cron job instead of the function name
        :param retry_timeouts: whether to retry the task if it times out
        :param silent: whether to silence task logs; defaults to False
        :param timeout: time after which to abort the task, if None will never time out
        :param ttl: time to store results in Redis, if None will never expire
        """

        @overload
        def wrapped(fn: AsyncCron[R_co]) -> AsyncRegisteredTask[[], R_co]: ...  # type: ignore[overload-overlap]

        @overload
        def wrapped(fn: SyncCron[R_co]) -> SyncRegisteredTask[[], R_co]: ...

        def wrapped(
            fn: AsyncCron[R_co] | SyncCron[R_co],
        ) -> Any:
            return self._register(
                fn,
                tab,
                name,
                expire=expire,
                max_tries=max_tries,
                retry_timeouts=retry_timeouts,
                silent=silent,
                timeout=timeout,
                ttl=ttl,
            )

        return wrapped

    @overload
    def task(self, fn: AsyncTask[P, R_co], /) -> AsyncRegisteredTask[P, R_co]: ...  # type: ignore[overload-overlap]

    @overload
    def task(self, fn: SyncTask[P, R_co], /) -> SyncRegisteredTask[P, R_co]: ...

    @overload
    def task(
        self,
        *,
        expire: timedelta | int | None = None,
        max_tries: int | None = 3,
        name: str | None = None,
        retry_timeouts: bool = False,
        silent: bool = False,
        timeout: timedelta | int | None = None,
        ttl: timedelta | int | None = timedelta(minutes=5),
    ) -> TaskDecorator: ...

    def task(
        self,
        fn: AsyncTask[P, R_co] | SyncTask[P, R_co] | None = None,
        *,
        expire: timedelta | int | None = None,
        max_tries: int | None = 3,
        name: str | None = None,
        retry_timeouts: bool = False,
        silent: bool = False,
        timeout: timedelta | int | None = None,
        ttl: timedelta | int | None = timedelta(minutes=5),
    ) -> Any:
        """
        Register a task with the worker which can later be enqueued.

        :param expire:
            time after which to dequeue the task, if None will never be dequeued. Not
            compatible with strong idempotency guarantees, dead-letter queue, or
            pipelined dependencies.
        :param max_tries:
            number of times to retry the task should it fail during execution
        :param name: use a custom name for the task instead of the function name
        :param retry_timeouts: whether to retry the task if it times out
        :param silent: whether to silence task logs; defaults to False
        :param timeout: time after which to abort the task, if None will never time out
        :param ttl:
            time to store results in Redis, if None will never expire. Also controls
            how long idempotency guarantees apply after a task finishes.
        """

        def wrapped(
            fn: AsyncTask[P, R_co] | SyncTask[P, R_co],
        ) -> AsyncRegisteredTask[P, R_co] | SyncRegisteredTask[P, R_co]:
            return self._register(
                fn,
                None,
                name,
                expire=expire,
                max_tries=max_tries,
                retry_timeouts=retry_timeouts,
                silent=silent,
                timeout=timeout,
                ttl=ttl,
            )

        if fn is not None:
            return wrapped(fn)
        return wrapped

    def middleware(self, new_middleware: Middleware) -> RegisteredMiddleware:
        """
        Register the given middleware with the worker.
        """
        registered = RegisteredMiddleware(new_middleware)
        self.middlewares.append(registered)
        return registered

    def run_sync(self) -> None:
        """
        Run the worker loop in a blocking manner.
        """
        run(
            self.run_async,
            backend=self.anyio_backend,
            backend_options=self.anyio_kwargs,
        )

    async def run_async(
        self, *, task_status: AnyStatus[None] = TASK_STATUS_IGNORED
    ) -> None:
        """
        Run the worker in the current event loop.
        """
        logger.info(f"starting worker {self.id} for queue {self.queue_name}")
        # run user-defined initialization code
        async with self, self.lifespan as context:
            _worker_context.set(context)
            now = now_ms()
            tasks: list[Task[Any, Any]] = []
            async with self.redis.pipeline(transaction=False) as pipe:
                # create consumer group if it doesn't exist
                Streaq(pipe).create_groups(REDIS_GROUP, *self._streams)
                # initial cron schedules
                for cj in self.registry.values():
                    if not cj.crontab:
                        continue
                    dt = self._next_datetime(cj.crontab)
                    ts = datetime_ms(dt)
                    task = cj.enqueue().start(schedule=dt)
                    task.id = uuid5(NAMESPACE_OID, cj.fn_name + str(ts)).hex
                    tasks.append(task)
                    pipe.set(
                        self._cron_data_key + cj.fn_name, await task.serialize(now)
                    )
                    pipe.hset(self._cron_registry_key, {cj.fn_name: cj.crontab})
                    pipe.zadd(self._cron_schedule_key, {cj.fn_name: ts})
            await self.enqueue_many(tasks)
            start_time = current_time()
            send, receive = create_memory_object_stream[StreamMessage](
                max_buffer_size=self.prefetch
            )

            try:
                async with create_task_group() as tg:
                    # register signal handler
                    tg.start_soon(self.signal_handler, tg.cancel_scope)
                    scope = CancelScope(shield=True)
                    tg.start_soon(self.housekeeping, scope)
                    limiter = await tg.start(
                        self.run_consumers, receive, scope, tg.cancel_scope
                    )
                    tg.start_soon(self.listen_for_aborts)
                    tg.start_soon(self.poll_cron_jobs)
                    tg.start_soon(self.producer, send, limiter, tg.cancel_scope)
                    task_status.started()
                    self._running = True
            finally:
                with move_on_after(3, shield=True), suppress(RedisError):
                    # try to wake another worker to rediscover the next deadline
                    await self.redis.xadd(self._schedule_key, {"timestamp": 0})
                run_time = to_ms(current_time() - start_time)
                logger.info(f"shutdown {self!s} after {run_time}ms")

    async def consumer(
        self,
        queue: MemoryObjectReceiveStream[StreamMessage],
        limiter: CapacityLimiter,
        scope: CancelScope,
    ) -> None:
        """
        Listen for and run tasks from the queue.
        """
        with queue:
            async for msg in queue:
                async with limiter:
                    task_id = msg["task_id"]
                    _scope = self._cancel_scopes[task_id] = CancelScope(shield=True)
                    try:
                        await self.run_task(msg, _scope)
                    finally:
                        self._cancel_scopes.pop(task_id, None)

                self._count -= 1
                # wrap things up if we burstin'
                if (
                    self.burst
                    and self._count == 0
                    and now_ms() < self._stream_empty_until
                ):
                    scope.cancel("No tasks left for worker with --burst")
                    return

    async def run_consumers(
        self,
        receive: MemoryObjectReceiveStream[StreamMessage],
        renew_scope: CancelScope,
        produce_scope: CancelScope,
        *,
        task_status: AnyStatus[CapacityLimiter] = TASK_STATUS_IGNORED,
    ) -> None:
        """
        Run all consumers in a dedicated task group, finally clean up.
        """
        limiter = CapacityLimiter(self.concurrency)
        try:
            async with create_task_group() as tg:
                for _ in range(self.concurrency):
                    tg.start_soon(
                        self.consumer, receive.clone(), limiter, produce_scope
                    )
                task_status.started(limiter)
        finally:
            # don't cancel renewal task until consumers finish
            renew_scope.cancel()

    async def housekeeping(self, scope: CancelScope) -> None:
        """
        Periodically renew idle timeout for running tasks, mark this worker healthy, and
        recover overdue tasks if another worker exits.
        """
        timeout = self.idle_timeout / 1000 * 0.9  # 10% buffer
        health_key = f"{self._prefix}{REDIS_HEALTH}:{self.id}"
        # prevent cancellation until consumers finish
        with scope:
            for i in count():
                async with self.redis.pipeline(transaction=False) as pipe:
                    pipe.set(health_key, str(self), px=self.idle_timeout)
                    now = now_ms()
                    pipe.zremrangebyscore(self._results_set, 0, now)
                    for priority, tasks in self._running_tasks.items():
                        if tasks:
                            pipe.xclaim(
                                self._stream_key + priority,
                                REDIS_GROUP,
                                self.id,
                                0,
                                tasks,
                                justid=True,
                            )
                    if i:  # producer already does this on startup
                        lib = Streaq(pipe)
                        for stream, priority in self._stream_priorities.items():
                            lib.publish_delayed_tasks(
                                self._queue_key + priority, stream, now
                            )
                    expired = [
                        pipe.zrange(
                            self._dead_key + p, 0, now, sortby=PureToken.BYSCORE
                        )
                        for p in self.priorities
                    ]
                # expired dead tasks fail the children they were holding back
                async with self.redis.pipeline(transaction=False) as pipe:
                    lib = Streaq(pipe)
                    for priority, ids in zip(self.priorities, expired):
                        for task_id in await ids:
                            lib.purge_task(
                                self._dead_key + priority,
                                self._stream_key + priority,
                                self._depends_set,
                                task_id,
                                uuid5(NAMESPACE_OID, task_id).hex,
                                now,
                            )
                await sleep(timeout)

    async def _read_streams_legacy(
        self, count: int, block: int | None = None
    ) -> Entries:  # pragma: gated cover[xreadgroup-no-max-count]
        if block is not None:
            return await self.redis.xreadgroup(
                REDIS_GROUP,
                self.id,
                self._streams,
                block=block,
                count=count,
            )
        return await self._lib.read_streams(
            REDIS_GROUP,
            self.id,
            count,
            self.idle_timeout,
            *self._streams,
        ).transform(ReadStreamsCallback())

    async def _read_streams_max_count(
        self, count: int, block: int | None = None
    ) -> Entries:  # pragma: gated cover[xreadgroup-max-count]
        return await self.redis.xreadgroup(
            REDIS_GROUP,
            self.id,
            self._streams,
            block=block,
            claim=self.idle_timeout,
            max_count=count,
        )

    async def producer(
        self,
        queue: MemoryObjectSendStream[StreamMessage],
        limiter: CapacityLimiter,
        scope: CancelScope,
    ) -> None:
        """
        Listen for new or stale tasks from the stream and add them to the queue; listen
        for ready scheduled tasks and move them from the delayed to the live queue.
        """
        if self._supports_max_count:  # pragma: gated cover[xreadgroup-max-count]
            reader = self._read_streams_max_count
            probe_first = self.burst
        else:  # pragma: gated cover[xreadgroup-no-max-count]
            reader = self._read_streams_legacy
            probe_first = True

        with queue:
            deadline = 0
            while True:
                # move all ready tasks from delayed to live queue
                while (remaining := deadline - now_ms()) <= 0:
                    deadline = await self._promote_delayed_tasks()

                if (count := self.prefetch - self._count) <= 0:
                    # wait for a consumer to finish or the next deadline to arrive
                    with move_on_after(min(self.idle_timeout, remaining) / 1000):
                        async with limiter:
                            pass
                    continue  # refresh deadline

                entries = await reader(count) if probe_first else None
                if not entries:
                    if probe_first:
                        remaining = deadline - now_ms()
                        if self.burst and self._count == 0 and remaining > 0:
                            scope.cancel("No tasks left for worker with --burst")
                            return
                        self._stream_empty_until = deadline
                    if remaining > 0:
                        block = min(self.idle_timeout, remaining)
                        entries = await reader(count, block=block)
                    if not entries:
                        continue  # refresh deadline

                self._stream_empty_until = 0
                # check if scheduling notifications have updated our deadline
                if scheduled := entries.pop(self._schedule_key, None):
                    ids: list[str | bytes] = []
                    for m in scheduled:
                        if (ts := int(m.field_values["timestamp"])) < deadline:
                            deadline = ts
                        ids.append(m.identifier)
                    if (
                        self._supports_max_count
                    ):  # pragma: gated cover[xreadgroup-max-count]
                        await self.redis.xackdel(self._schedule_key, REDIS_GROUP, ids)
                    else:  # pragma: gated cover[xreadgroup-no-max-count]
                        async with self.redis.pipeline(transaction=False) as pipe:
                            pipe.xack(self._schedule_key, REDIS_GROUP, ids)
                            pipe.xdel(self._schedule_key, ids)
                # start up tasks we fetched!
                for stream, msgs in entries.items():
                    priority = self._stream_priorities[stream]
                    self._count += len(msgs)
                    for msg_id, msg, _, _ in msgs:
                        msg["message_id"] = msg_id
                        msg["priority"] = priority
                        queue.send_nowait(msg)  # type: ignore

    async def listen_for_aborts(self) -> None:
        """
        Cancel aborted tasks present on this worker.
        """
        while True:
            entries = await self.redis.xread(
                {self._notify_key: self._notify_cursor}, block=0
            )
            assert entries  # always True
            aborted = entries[self._notify_key]
            self._notify_cursor = aborted[-1].identifier
            for msg in aborted:
                task_id = cast(str, msg.field_values["task_id"])
                if scope := self._cancel_scopes.pop(task_id, None):
                    scope.cancel("Task aborted by user")
                    logger.debug(
                        f"task ⊘ {task_id} abort requested in worker {self.id}"
                    )

    async def schedule_cron_jobs(self, ready: tuple[str, ...]) -> None:
        """
        Schedules any pending cron jobs for future execution.
        """
        registry = await self.redis.hgetall(self._cron_registry_key)
        logger.debug(f"enqueuing cron jobs in worker {self.id}")
        async with self.redis.pipeline(transaction=False) as pipe:
            lib = Streaq(pipe)
            for fn_name in ready:
                # protect against removal race
                if tab := registry.get(fn_name):
                    ts = self.next_run(tab)
                    new_id = uuid5(NAMESPACE_OID, fn_name + str(ts)).hex
                    task = self.registry.get(fn_name)
                    expire = task.expire if task else None
                    lib.schedule_cron_job(
                        self._cron_schedule_key,
                        self._queue_key + self.priorities[-1],
                        self._cron_data_key + fn_name,
                        self._task_key + new_id,
                        self._schedule_key,
                        new_id,
                        ts,
                        fn_name,
                        ts - now_ms() + to_ms(expire) if expire else 0,
                    )

    async def poll_cron_jobs(self) -> None:
        """
        Poll for cron jobs that need their next run scheduled.
        """
        while start_time := current_time():
            ready = await self.redis.zrange(
                self._cron_schedule_key, 0, now_ms(), sortby=PureToken.BYSCORE
            )
            if ready:
                await self.schedule_cron_jobs(ready)
            await sleep(max(0, 0.5 - current_time() + start_time))

    async def _promote_delayed_tasks(self) -> int:
        now = now_ms()
        async with self.redis.pipeline(transaction=False) as pipe:
            lib = Streaq(pipe)
            deadlines = [
                lib.publish_delayed_tasks(
                    self._queue_key + priority, self._stream_key + priority, now
                )
                for priority in self.priorities
            ]
        return min(
            [ts for d in deadlines if (ts := await d) is not None],
            default=_FAR_FUTURE_MS,
        )

    def _store_result(
        self,
        pipe: Client[str],
        task_id: str,
        raw: str | bytes,
        keep_ms: int | None,
        aborted: bool = False,
    ) -> None:
        pipe.srem(self._abort_key, [task_id])
        aborted_key = self._aborted_key + task_id
        pipe.xadd(
            aborted_key,
            {"aborted": int(aborted)},
            nomkstream=True,
            trim_strategy=PureToken.MAXLEN,
            threshold=1,
        )
        pipe.expire(aborted_key, 60)
        if keep_ms != 0:
            key = self._results_key + task_id
            pipe.xadd(key, {"data": raw}, trim_strategy=PureToken.MAXLEN, threshold=1)
            if keep_ms is not None:
                pipe.pexpire(key, keep_ms)
            pipe.zadd(
                self._results_set, {task_id: now_ms() + (keep_ms or _FAR_FUTURE_MS)}
            )

    async def fail_task(
        self,
        msg: StreamMessage,
        exc: BaseException,
        tries: int,
        created_time: int,
        start_time: int | None = None,
        fn_name: str = "Unknown",
        ttl: timedelta | int | None = 300,
        child: str | None = None,
        args: tuple[Any, ...] | None = None,
        reason: str = "failed",
        park: bool = True,
        fails_over: bool = False,
        unknown_child: bool = False,
    ) -> None:
        """
        Serialize a failed task with metadata and handle failure.
        """
        now = now_ms()
        task_id = msg["task_id"]
        data = {
            "f": fn_name,
            "ct": created_time,
            "et": int(msg["enqueue_time"]),
            "s": False,
            "r": exc,
            "st": start_time or now,
            "ft": now,
            "t": tries,
            "w": self.id,
        }
        raw = await self.serialize(data)
        previous = await self.serialize(args) if child and args is not None else None
        self.counters[reason] += 1
        # fallbacks handle the failure, so there's nothing to park
        park = park and self.dlq_ttl != 0 and not fails_over

        async with self.redis.pipeline(transaction=True) as pipe:
            pipe.delete([self._retry_key + task_id])
            self._release_task(pipe, msg)
            keep = to_ms(ttl) if ttl is not None else None
            # parked results must last as long as their DLQ entry
            if park and keep is not None:
                keep = None if self.dlq_ttl is None else max(keep, to_ms(self.dlq_ttl))
            self._store_result(
                pipe, task_id, raw, keep, aborted=isinstance(exc, StreaqCancelled)
            )
            keys = [self._task_key + task_id, self._previous_key + task_id]
            if park:
                pipe.zadd(
                    self._dead_key + msg["priority"],
                    {
                        task_id: now + to_ms(self.dlq_ttl)
                        if self.dlq_ttl
                        else _FAR_FUTURE_MS
                    },
                )
                for key in keys:
                    if self.dlq_ttl:
                        pipe.expire(key, self.dlq_ttl)
                    else:  # get rid of expire TTL
                        pipe.persist(key)
            else:
                pipe.delete(keys)

            # a parked task holds back its child until it's requeued or purged
            if child and not park:
                logger.info(f"↳ dependent {child} triggered")
                if previous is not None:
                    pipe.set(self._previous_key + child, previous)
                pipe.srem(self._depends_set, [child])
                pipe.xadd(
                    self._stream_key + msg["priority"],
                    {"task_id": child, "enqueue_time": now, "success": 0},
                )
            # the payload couldn't be read, so fail its child if one is waiting
            elif unknown_child and not park:
                Streaq(pipe).release_child(
                    self._depends_set,
                    self._stream_key + msg["priority"],
                    uuid5(NAMESPACE_OID, task_id).hex,
                    now,
                )

    async def finish_task(
        self,
        msg: StreamMessage,
        finish: bool,
        schedule: int | None,
        return_value: Any,
        start_time: int,
        finish_time: int,
        created_time: int,
        fn_name: str,
        success: bool,
        silent: bool,
        ttl: timedelta | int | None,
        tries: int,
        child: str | None,
        args: tuple[Any, ...] | None,
        fails_over: bool = False,
    ) -> None:
        """
        Cleanup for a task that executed successfully or will be retried.
        """
        task_id = msg["task_id"]
        stream_key = self._stream_key + msg["priority"]
        if finish:
            if not success:
                aborted = isinstance(return_value, StreaqCancelled)
                return await self.fail_task(
                    msg,
                    return_value,
                    tries,
                    created_time,
                    start_time=start_time,
                    fn_name=fn_name,
                    ttl=ttl,
                    child=child,
                    args=args,
                    reason="aborted" if aborted else "failed",
                    park=not aborted,
                    fails_over=fails_over,
                )
            data = {
                "f": fn_name,
                "ct": created_time,
                "et": int(msg["enqueue_time"]),
                "s": success,
                "r": return_value,
                "st": start_time,
                "ft": finish_time,
                "t": tries,
                "w": self.id,
            }
            result = await self.serialize(data)

            async with self.redis.pipeline(transaction=True) as pipe:
                self._release_task(pipe, msg)
                self._store_result(
                    pipe, task_id, result, to_ms(ttl) if ttl is not None else None
                )
                pipe.delete(
                    [
                        self._task_key + task_id,
                        self._retry_key + task_id,
                        self._previous_key + task_id,
                    ]
                )
                self.counters["completed"] += 1
                if not silent:
                    output = shorten(str(return_value), width=32)
                    logger.info(f"task {fn_name} ■ {task_id} ← {output}")
                if child:
                    logger.info(f"↳ dependent {child} triggered")
                    pipe.set(
                        self._previous_key + child,
                        await self.serialize((return_value,)),
                    )
                    pipe.srem(self._depends_set, [child])
                    pipe.xadd(
                        stream_key,
                        {"task_id": child, "enqueue_time": now_ms(), "success": 1},
                    )
        elif schedule:
            async with self.redis.pipeline(transaction=True) as pipe:
                self._release_task(pipe, msg)
                # An abort between leaving the cancel scope and this ZADD may time out.
                # The next claim still sees the flag and skips execution.
                Streaq(pipe).schedule_task(
                    self._queue_key + msg["priority"],
                    self._schedule_key,
                    task_id,
                    schedule,
                )
        else:
            async with self.redis.pipeline(transaction=True) as pipe:
                pipe.srem(self._running_set, [task_id])
                # mark message as immediately reclaimable
                if (
                    self._supports_max_count
                ):  # pragma: gated cover[xreadgroup-max-count]
                    pipe.xnack(
                        self._stream_key + msg["priority"],
                        REDIS_GROUP,
                        PureToken.FAIL,
                        [msg["message_id"]],
                    )
                else:  # pragma: gated cover[xreadgroup-no-max-count]
                    pipe.xclaim(
                        self._stream_key + msg["priority"],
                        REDIS_GROUP,
                        self.id,
                        0,
                        [msg["message_id"]],
                        justid=True,
                        idle=self.idle_timeout,
                    )

    async def run_task(self, msg: StreamMessage, scope: CancelScope) -> None:
        """
        Execute the registered task, then store the result in Redis.
        """
        task_id = msg["task_id"]
        async with self.redis.pipeline(transaction=False) as pipe:
            payloads = pipe.mget(
                (self._task_key + task_id, self._previous_key + task_id)
            )
            _claimed = Streaq(pipe).claim_task(
                self._stream_key + msg["priority"],
                self._running_set,
                self._retry_key + task_id,
                REDIS_GROUP,
                self.id,
                msg["message_id"],
                task_id,
            )
            _aborted = pipe.sismember(self._abort_key, task_id)
        if not (task_try := await _claimed):
            logger.warning(f"task ↩ {task_id} reclaimed from worker {self.id}")
            self.counters["relinquished"] += 1
            return None
        aborted = await _aborted
        raw, _previous = await payloads
        if not raw:
            logger.error(f"task † {task_id} expired")
            return await self.fail_task(
                msg,
                StreaqError("Task expired!"),
                task_try,
                0,
                park=False,
                unknown_child=True,
            )

        try:
            data: TaskData = await self.deserialize(raw)
            previous = await self.deserialize(_previous) if _previous else None
        except StreaqError as e:
            logger.error(f"task ☒ {task_id} failed to deserialize")
            return await self.fail_task(msg, e, task_try, 0, unknown_child=True)

        child = data.get("C")
        fails_over = bool(data.get("O"))
        if previous is None or data.get("I"):
            args = data["a"]
        else:
            args = (*previous, *data["a"])
        task = self.registry.get(fn_name := data["f"]) or self._utilities.get(fn_name)
        if not task:
            logger.error(f"task {fn_name} ⊘ {task_id} skipped, missing function")
            return await self.fail_task(
                msg,
                StreaqError(f"Missing function {fn_name}!"),
                task_try,
                data["t"],
                fn_name=data["f"],
                child=child,
                args=args,
                fails_over=fails_over,
            )

        if aborted:
            scope.cancel("Task aborted prior to run!")
        if task.max_tries and task_try > task.max_tries:
            if not task.silent:
                logger.warning(
                    f"task {fn_name} × {task_id} failed after {task.max_tries} retries"
                )
            return await self.fail_task(
                msg,
                StreaqError("Max retry attempts reached for task!"),
                task_try,
                data["t"],
                fn_name=fn_name,
                ttl=task.ttl,
                child=child,
                args=args,
                fails_over=fails_over,
            )

        fallback = data.get("F")
        if msg.get("success") == "0" and (not fallback or previous is None):
            return await self.fail_task(
                msg,
                StreaqError("Dependency failed, not running task!"),
                task_try,
                data["t"],
                fn_name=fn_name,
                ttl=task.ttl,
                child=child,
                park=False,
            )
        if msg.get("success") == "1" and fallback:
            if not task.silent:
                logger.debug(f"fallback {fn_name} ⊘ {task_id} skipped")
            now = now_ms()
            return await self.finish_task(
                msg,
                finish=True,
                schedule=None,
                return_value=previous[0],  # type: ignore
                start_time=now,
                finish_time=now,
                created_time=data["t"],
                fn_name=fn_name,
                success=True,
                silent=True,
                ttl=task.ttl,
                tries=task_try,
                child=child,
                args=args,
            )

        task_context = task.build_context(task_id, task_try)
        kwargs = data["k"]
        start_time = now_ms()
        success, done, schedule = True, True, None
        # apply middlewares in reverse order
        wrapped = task.runner
        for middleware in reversed(self.middlewares):
            wrapped = middleware(wrapped)
        result: Any = None
        self._running_tasks[msg["priority"]].add(msg["message_id"])
        token = _task_context.set(task_context)
        timeout = to_seconds(task.timeout)
        original_deadline = (
            current_time() + timeout if timeout is not None else math.inf
        )
        scope.deadline = min(original_deadline, scope.deadline)
        if not task.silent:
            logger.info(f"task {task.fn_name} □ {task_id} → worker {self.id}")
        try:
            with scope:
                await checkpoint_if_cancelled()
                result = await wrapped(*args, **kwargs)
        except StreaqRetry as e:
            success, done = False, False
            self.counters["retried"] += 1
            if e.schedule:
                schedule = datetime_ms(e.schedule)
                if not task.silent:
                    logger.exception(f"Retrying task {task_id}!")
                    logger.info(
                        f"task {task.fn_name} ↻ {task_id} retrying at {schedule}"
                    )
            else:
                delay = to_ms(e.delay) if e.delay is not None else task_try**2 * 1000
                schedule = now_ms() + delay
                if not task.silent:
                    logger.exception(f"Retrying task {task_id}!")
                    logger.info(
                        f"task {task.fn_name} ↻ {task_id} retrying in {delay}ms"
                    )
        except Exception as e:  # noqa: BLE001
            success, done, result = False, True, e
            if not task.silent:
                logger.exception(f"Task {task_id} failed!")
                logger.info(f"task {task.fn_name} × {task_id} failed")
        else:
            # there are 3 reasons this could happen
            if scope.cancelled_caught:
                # this was the result of an abort() call
                if task_id not in self._cancel_scopes or aborted:
                    result = StreaqCancelled("Task aborted by user!")
                    success, done = False, True
                    if not task.silent:
                        logger.info(f"task {task.fn_name} ⊘ {task_id} aborted")
                # task timed out normally
                elif scope.deadline == original_deadline:
                    if task.retry_timeouts:
                        delay = task_try**2 * 1000
                        schedule = now_ms() + delay
                        success, done = False, False
                        self.counters["retried"] += 1
                        if not task.silent:
                            logger.error(f"task {task.fn_name} … {task_id} timed out")
                            logger.info(
                                f"task {task.fn_name} ↻ {task_id} retrying in {delay}ms"
                            )
                    else:
                        if not task.silent:
                            logger.error(f"task {task.fn_name} … {task_id} timed out")
                        result = TimeoutError("Task timed out!")
                        success, done = False, True
                # task timed out after grace period
                else:
                    self.counters["relinquished"] += 1
                    if not task.silent:
                        logger.info(
                            f"task {task.fn_name} ↻ {task_id} cancelled, will be "
                            f"retried"
                        )
                    success, done = False, False
        finally:
            _task_context.reset(token)
            try:
                self._running_tasks[msg["priority"]].remove(msg["message_id"])
            except KeyError:  # pragma: no cover
                logger.critical(
                    f"Task {task_id} ran twice in the same worker! The event loop is "
                    f"getting blocked for extended periods of time. Consider using "
                    f"`anyio.to_thread()` or explore non-blocking alternatives."
                )
        # shield is necessary here
        with CancelScope(shield=True):
            await self.finish_task(
                msg,
                finish=done,
                schedule=schedule,
                return_value=result,
                start_time=start_time,
                finish_time=now_ms(),
                created_time=data["t"],
                fn_name=data["f"],
                success=success,
                silent=task.silent,
                ttl=task.ttl,
                tries=task_try,
                child=child,
                args=args,
                fails_over=fails_over,
            )

    def enqueue_unsafe(
        self,
        fn_name: str,
        *args: Any,
        **kwargs: Any,
    ) -> Task[Any, Any]:
        """
        Enqueue a task without checking for a matching registry entry.

        This is unsafe because it doesn't check if the task is registered with the
        worker and doesn't enforce types, so it should only be used if you need to
        separate the task queuing and task execution code. You also lose the ability to
        control certain parameters like queue expiration time. Consider using type stubs
        instead as explained `here <https://streaq.readthedocs.io/en/latest/integrations.html#separating-enqueuing-from-task-definitions>`_.

        :param fn_name: name of the function to run
        :param args: positional arguments for the task
        :param kwargs: keyword arguments for the task

        :return: task object
        """
        registered = AsyncRegisteredTask(fn=_placeholder, fn_name=fn_name, worker=self)
        return Task(args, kwargs, registered, self)

    async def enqueue_many(self, tasks: Sequence[Task[Any, Any]]) -> None:
        """
        Enqueue multiple tasks for immediate execution.

        This uses a Redis pipeline, so it's more efficient than awaiting each
        individual task.

        :param tasks: sequence of task objects to enqueue

        Example usage::

            # importantly, we're not using `await` here
            tasks = [foobar.enqueue(i) for i in range(10)]
            async with worker:
                await worker.enqueue_many(tasks)

        """
        enqueue_time = now_ms()
        async with self.redis.pipeline(transaction=False) as pipe:
            lib = Streaq(pipe)
            for task in tasks:
                await task._recurse(lib, pipe, enqueue_time)

    def _publish_task(
        self,
        pipe: Client[str],
        task: Task[Any, Any],
        data: Any,
        enqueue_time: int,
        lib: Streaq | None = None,
    ) -> CommandRequest[None]:
        task.priority = task.priority or self.priorities[-1]
        expire = to_ms(task.parent.expire or 0)
        if isinstance(task.schedule, str):
            score = self.next_run(task.schedule)
            pipe.set(self._cron_data_key + task.id, data)
            pipe.hset(self._cron_registry_key, {task.id: task.schedule})
            pipe.zadd(self._cron_schedule_key, {task.id: score})
        elif task.schedule is not None:
            score = datetime_ms(task.schedule)
        else:
            score = enqueue_time + to_ms(task.delay or 0)
        # already due, skip the delayed queue
        if score <= enqueue_time:
            score = 0
        # relative to our clock, not Redis'
        elif expire:
            expire += score - enqueue_time
        return (lib or self._lib).publish_task(
            self._stream_key + task.priority,
            self._queue_key + task.priority,
            self._task_key + task.id,
            self._results_key + task.id,
            self._schedule_key,
            task.id,
            data,
            score,
            expire,
            enqueue_time,
        )

    def _release_task(self, pipe: Client[str], msg: StreamMessage) -> None:
        stream_key = self._stream_key + msg["priority"]
        if self._supports_max_count:  # pragma: gated cover[xreadgroup-max-count]
            pipe.xackdel(stream_key, REDIS_GROUP, [msg["message_id"]])
        else:  # pragma: gated cover[xreadgroup-no-max-count]
            pipe.xack(stream_key, REDIS_GROUP, [msg["message_id"]])
            pipe.xdel(stream_key, [msg["message_id"]])
        pipe.srem(self._running_set, [msg["task_id"]])

    async def queue_size(self, include_scheduled: bool = True) -> int:
        """
        Return the number of tasks currently queued in Redis.

        :param include_scheduled: whether to include tasks in the delayed queue also
        """
        async with self.redis.pipeline(transaction=True) as pipe:
            commands = [
                pipe.xlen(self._stream_key + priority) for priority in self.priorities
            ]
            if include_scheduled:
                commands.extend(
                    [
                        pipe.zcard(self._queue_key + priority)
                        for priority in self.priorities
                    ]
                )
        return sum([await c for c in commands])

    def _next_datetime(self, tab: str) -> datetime:
        return next(CronSim(tab, datetime.now(self.tz)))

    def next_run(self, tab: str) -> int:
        """
        Given a cron tab, get the next run time in ms.

        :param tab: cron tab to calculate next run for
        """
        return datetime_ms(self._next_datetime(tab))

    async def signal_handler(self, scope: CancelScope) -> None:
        """
        Gracefully shutdown the worker when a signal is received.

        Doesn't work on Windows!
        """
        with open_signal_receiver(signal.SIGINT, signal.SIGTERM) as signals:
            signum = await anext(signals)
            logger.info(
                f"received signal {signum.name}, shutting down worker {self.id}"
            )
            scope.cancel(f"Signal handler received {signum.name}")
            # set running tasks to fail after deadline
            deadline = current_time() + self.grace_period
            for _scope in self._cancel_scopes.values():
                _scope.deadline = min(_scope.deadline, deadline)
            if self.grace_period and self._cancel_scopes:
                logger.info(
                    f"waiting up to {self.grace_period}s for tasks to finish "
                    f"in worker {self.id}"
                )

    async def status_by_id(self, task_id: str) -> TaskStatus | None:
        """
        Fetch the current status of the given task.

        :param task_id: ID of the task to check

        :return: status of the task, or None if not found
        """
        async with self.redis.pipeline(transaction=True) as pipe:
            delayed = [
                pipe.zscore(self._queue_key + priority, task_id)
                for priority in self.priorities
            ]
            done = pipe.exists([self._results_key + task_id])
            running = pipe.sismember(self._running_set, task_id)
            depends = pipe.sismember(self._depends_set, task_id)
            data = pipe.strlen(self._task_key + task_id)

        _len = await data
        if await done:
            return TaskStatus.DEAD if _len else TaskStatus.DONE
        elif await running:
            return TaskStatus.RUNNING
        score = any([await d for d in delayed])
        if score:
            return TaskStatus.SCHEDULED
        elif await depends:
            return TaskStatus.DEPENDS
        elif _len:
            return TaskStatus.QUEUED

    async def result_by_id(
        self, task_id: str, timeout: timedelta | int | None = None
    ) -> TaskResult[Any]:
        """
        Wait for and return the given task's result, optionally with a timeout.

        :param task_id: ID of the task to get results for
        :param timeout: amount of time to wait before raising a `TimeoutError`

        :return: wrapped result object
        """
        with fail_after(to_seconds(timeout)):
            raw = await self._read_results([task_id], wait=True)
        return await self._deserialize_result(task_id, raw[task_id])

    async def _deserialize_result(
        self, task_id: str, raw: str | bytes
    ) -> TaskResult[Any]:
        data = await self.deserialize(raw)
        return TaskResult(
            task_id=task_id,
            fn_name=data["f"],
            created_time=data["ct"],
            enqueue_time=data["et"],
            success=data["s"],
            start_time=data["st"],
            finish_time=data["ft"],
            tries=data["t"],
            worker_id=data["w"],
            _result=data["r"],
        )

    async def abort_by_id(
        self, task_id: str, timeout: timedelta | int | None = 5
    ) -> bool:
        """
        Notify workers that the task should be aborted, then wait for confirmation.

        :param task_id: ID of the task to abort
        :param timeout:
            how long to wait to confirm abortion was successful. None means wait
            forever, 0 means don't wait at all.

        :return: whether the task was aborted successfully
        """
        aborted_key = self._aborted_key + task_id
        cursor = None
        async with self.redis.pipeline(transaction=True) as pipe:
            done = pipe.exists([self._results_key + task_id])
            exists = pipe.exists([self._task_key + task_id])
            running = pipe.sismember(self._running_set, task_id)
            pipe.sadd(self._abort_key, [task_id])
            if timeout != 0:
                # hack to create an empty stream
                cursor = pipe.xadd(
                    aborted_key,
                    {"request": 1},
                    trim_strategy=PureToken.MAXLEN,
                    threshold=0,
                )
                pipe.persist(aborted_key)
            notification = pipe.xadd(self._notify_key, {"task_id": task_id})
            pipe.pexpire(self._notify_key, self.idle_timeout)
            now = now_ms()
            lib = Streaq(pipe)
            for priority in self.priorities:
                lib.schedule_task(
                    self._queue_key + priority,
                    self._schedule_key,
                    task_id,
                    now,
                    update_only=1,
                )

        if await done or not (await exists or await running):
            # task was not found
            async with self.redis.pipeline(transaction=True) as pipe:
                pipe.srem(self._abort_key, [task_id])
                notification_id = await notification
                assert notification_id  # always present
                pipe.xdel(self._notify_key, [notification_id])
                if cursor is not None:
                    pipe.delete([aborted_key])
            return False
        if cursor is not None and (start := await cursor):
            entries = await self.redis.xread(
                {aborted_key: start}, block=to_ms(timeout or 0)
            )
            return bool(
                entries and entries[aborted_key][0].field_values["aborted"] == "1"
            )
        return False

    async def info_by_id(self, task_id: str) -> TaskInfo | None:
        """
        Fetch info about an unfinished or dead task.

        :param task_id: ID of the task to get info for

        :return: task info, or None if task has finished or doesn't exist
        """
        async with self.redis.pipeline(transaction=False) as pipe:
            delayed = [
                pipe.zscore(self._queue_key + priority, task_id)
                for priority in self.priorities
            ]
            result = pipe.exists([self._results_key + task_id])
            payloads = pipe.mget(
                (self._task_key + task_id, self._previous_key + task_id)
            )
            try_count = pipe.get(self._retry_key + task_id)
            running = pipe.sismember(self._running_set, task_id)
            depends = pipe.sismember(self._depends_set, task_id)
        raw, previous = await payloads
        if not raw:
            return None
        data = await self.deserialize(raw)
        res = [await d for d in delayed]
        score = next((r for r in res if r), None)
        if score:
            dt = datetime.fromtimestamp(score / 1000, tz=self.tz)
            status = TaskStatus.SCHEDULED
        else:
            dt = None
            if await result:
                status = TaskStatus.DEAD
            elif await running:
                status = TaskStatus.RUNNING
            elif await depends:
                status = TaskStatus.DEPENDS
            else:
                status = TaskStatus.QUEUED
        return TaskInfo(
            task_id=task_id,
            fn_name=data["f"],
            created_time=data["t"],
            args=await self.deserialize(previous) if previous else data["a"],
            kwargs=data["k"],
            tries=int(await try_count or 0),
            scheduled=dt,
            child=data.get("C"),
            status=status,
        )

    async def unschedule_by_id(self, task_id: str) -> bool:
        """
        Stop scheduling the repeating task if registered.

        :param task_id: ID of the task to unregister

        :return: whether the task was unscheduled successfully
        """
        async with self.redis.pipeline(transaction=False) as pipe:
            hdel = pipe.hdel(self._cron_registry_key, [task_id])
            zrem = pipe.zrem(self._cron_schedule_key, [task_id])
            delete = pipe.delete([self._cron_data_key + task_id])
        return (await hdel + await zrem + await delete) == 3

    async def requeue_by_id(self, task_id: str) -> bool:
        """
        Move a task from the dead-letter queue back to the live queue. Its retry count
        is reset and its previous result gets discarded.

        :param task_id: ID of the dead task to requeue

        :return: whether the task was requeued successfully
        """
        async with self.redis.pipeline(transaction=False) as pipe:
            scores = [pipe.zscore(self._dead_key + p, task_id) for p in self.priorities]
        for priority, score in zip(self.priorities, scores):
            if await score is not None:
                requeued = await self._lib.requeue_task(
                    self._dead_key + priority,
                    self._stream_key + priority,
                    self._task_key + task_id,
                    self._previous_key + task_id,
                    self._results_key + task_id,
                    self._retry_key + task_id,
                    self._results_set,
                    task_id,
                    now_ms(),
                )
                return bool(requeued)
        return False

    async def purge_by_id(self, task_id: str) -> bool:
        """
        Remove a task from the dead-letter queue, deleting its data and result. If it
        was holding back a dependent task, that task fails.

        :param task_id: ID of the dead task to purge

        :return: whether the task was dead and got purged
        """
        async with self.redis.pipeline(transaction=False) as pipe:
            scores = [pipe.zscore(self._dead_key + p, task_id) for p in self.priorities]
        for priority, score in zip(self.priorities, scores):
            if await score is not None:
                purged = await self._lib.purge_task(
                    self._dead_key + priority,
                    self._stream_key + priority,
                    self._depends_set,
                    task_id,
                    uuid5(NAMESPACE_OID, task_id).hex,
                    now_ms(),
                )
                if purged:
                    async with self.redis.pipeline(transaction=True) as pipe:
                        pipe.zrem(self._results_set, [task_id])
                        pipe.delete(
                            [
                                self._results_key + task_id,
                                self._task_key + task_id,
                                self._previous_key + task_id,
                                self._retry_key + task_id,
                            ]
                        )
                return bool(purged)
        return False

    @overload
    async def get_tasks_by_status(
        self,
        status: Literal[TaskStatus.SCHEDULED, TaskStatus.QUEUED],
        *,
        priority: str | None = ...,
        limit: int = ...,
    ) -> list[TaskInfo]: ...

    @overload
    async def get_tasks_by_status(
        self,
        status: Literal[TaskStatus.RUNNING, TaskStatus.DEPENDS],
        *,
        limit: int = ...,
    ) -> list[TaskInfo]: ...

    @overload
    async def get_tasks_by_status(
        self,
        status: Literal[TaskStatus.DONE],
        *,
        limit: int = ...,
    ) -> list[TaskResult[Any]]: ...

    @overload
    async def get_tasks_by_status(
        self,
        status: Literal[TaskStatus.DEAD],
        *,
        limit: int = ...,
        priority: str | None = ...,
    ) -> list[TaskResult[Any]]: ...

    async def get_tasks_by_status(
        self,
        status: TaskStatus,
        *,
        priority: str | None = None,
        limit: int = 100,
    ) -> Any:
        """
        Get tasks by their status.

        :param status: the task status to filter by
        :param priority: filter by priority queue
        :param limit: maximum number of tasks to return

        :return: list of tasks with given status
        """
        if status == TaskStatus.SCHEDULED:
            return await self._get_scheduled_tasks(priority, limit)
        elif status == TaskStatus.QUEUED:
            return await self._get_queued_tasks(priority, limit)
        elif status == TaskStatus.RUNNING:
            return await self._get_running_tasks(limit)
        elif status == TaskStatus.DEPENDS:
            task_ids = list(await self.redis.smembers(self._depends_set))[:limit]
            return await self._get_info_for_ids(status, task_ids)
        elif status == TaskStatus.DEAD:
            return await self._get_dead_tasks(priority, limit)
        return await self._get_completed_tasks(limit)

    async def _get_info_for_ids(
        self, status: TaskStatus, task_ids: list[str], scores: list[float] | None = None
    ) -> list[TaskInfo]:
        if not task_ids:
            return []
        async with self.redis.pipeline(transaction=False) as pipe:
            serialized = pipe.mget([self._task_key + t for t in task_ids])
            _tries = pipe.mget([self._retry_key + t for t in task_ids])
        tasks: list[TaskInfo] = []
        for i, (task_id, raw, tries) in enumerate(
            zip(task_ids, await serialized, await _tries)
        ):
            # it's possible the task got aborted or finished between the pipe and now
            if raw:
                data = await self.deserialize(raw)
                if scores:
                    dt = datetime.fromtimestamp(scores[i] / 1000, tz=self.tz)
                else:
                    dt = None
                tasks.append(
                    TaskInfo(
                        task_id=task_id,
                        fn_name=data["f"],
                        created_time=data["t"],
                        args=data["a"],
                        kwargs=data["k"],
                        tries=int(tries or 0),
                        scheduled=dt,
                        child=data.get("C"),
                        status=status,
                    )
                )
        return tasks

    async def _get_scheduled_tasks(
        self,
        priority: str | None = None,
        limit: int = 100,
    ) -> list[TaskInfo]:
        priorities = [priority] if priority else self.priorities
        task_ids_with_scores: list[ScoredMember] = []
        async with self.redis.pipeline(transaction=False) as pipe:
            delayed = [
                pipe.zrange(self._queue_key + p, 0, limit - 1, withscores=True)
                for p in priorities
            ]
        for result in [await d for d in delayed]:
            task_ids_with_scores.extend(result)

        # Sort by score (scheduled time) and apply limit
        task_ids_with_scores.sort(key=lambda x: x[1])
        task_ids_with_scores = task_ids_with_scores[:limit]
        ids = [str(t) for t, _ in task_ids_with_scores]
        scores = [score for _, score in task_ids_with_scores]
        return await self._get_info_for_ids(TaskStatus.SCHEDULED, ids, scores)

    async def _get_queued_tasks(
        self,
        priority: str | None = None,
        limit: int = 100,
    ) -> list[TaskInfo]:
        priorities = [priority] if priority else self.priorities
        # Collect queued task IDs from all priority streams
        async with self.redis.pipeline(transaction=True) as pipe:
            infos = [
                pipe.xinfo_stream(self._stream_key + p, full=True, count=limit)
                for p in priorities
            ]
        task_ids: list[str] = []
        for info in [await i for i in infos]:
            entries = info["entries"] or ()
            groups = cast(list[dict[str, Any]], info["groups"])
            # Collect all pending entry IDs (claimed by consumers)
            pending_ids: set[str] = set()
            for group in groups:
                for pending_entry in group["pending"]:
                    # pending_entry is [entry_id, consumer, idle_time, delivery_count]
                    if pending_entry:
                        pending_ids.add(str(pending_entry[0]))
            # Queued = entries not in pending (not yet claimed)
            for entry in entries:
                if entry.identifier not in pending_ids:
                    task_ids.append(str(entry.field_values["task_id"]))

        task_ids = task_ids[:limit]
        return await self._get_info_for_ids(TaskStatus.QUEUED, task_ids)

    async def _get_running_tasks(self, limit: int = 100) -> list[TaskInfo]:
        task_ids = list(await self.redis.smembers(self._running_set))[:limit]
        return await self._get_info_for_ids(TaskStatus.RUNNING, task_ids)

    async def _get_completed_tasks(self, limit: int = 100) -> list[TaskResult[Any]]:
        task_ids = await self.redis.zrange(self._results_set, 0, limit - 1, rev=True)
        # filter out dead tasks if DLQ is on
        if task_ids and self.dlq_ttl != 0:
            async with self.redis.pipeline(transaction=False) as pipe:
                scores = [
                    pipe.zmscore(self._dead_key + p, task_ids) for p in self.priorities
                ]
            dead = {
                task_id
                for s in scores
                for task_id, score in zip(task_ids, await s)
                if score
            }
            task_ids = [t for t in task_ids if t not in dead]
        return await self._get_results_for_ids(task_ids)

    async def _get_dead_tasks(
        self, priority: str | None = None, limit: int = 100
    ) -> list[TaskResult[Any]]:
        priorities = [priority] if priority else self.priorities
        async with self.redis.pipeline(transaction=False) as pipe:
            dead = [
                pipe.zrange(self._dead_key + p, 0, limit - 1, rev=True, withscores=True)
                for p in priorities
            ]
        # score is time of death + dlq_ttl, so higher is newer
        members = [m for d in dead for m in await d]
        members.sort(key=lambda m: m[1], reverse=True)
        return await self._get_results_for_ids([str(t) for t, _ in members[:limit]])

    async def _get_results_for_ids(
        self, task_ids: Sequence[str]
    ) -> list[TaskResult[Any]]:
        raw = await self._read_results(task_ids, wait=False)
        return [
            await self._deserialize_result(task_id, raw[task_id])
            for task_id in task_ids
            if task_id in raw
        ]

    async def _read_results(
        self, task_ids: Sequence[str], *, wait: bool
    ) -> dict[str, str | bytes]:
        pending = {self._results_key + task_id: "0-0" for task_id in task_ids}
        raw: dict[str, str | bytes] = {}
        while pending:
            entries = await self.redis.xread(pending, block=0 if wait else None)
            for key, messages in (entries or {}).items():
                task_id = key.removeprefix(self._results_key)
                raw[task_id] = messages[0].field_values["data"]
                del pending[key]
            if not wait:
                break
        return raw

    async def serialize(self, data: Any) -> str | bytes:
        """
        Wrap serializer to append signature as last 32 bytes if applicable.
        """
        try:
            out = self.serializer(data)
            serialized: bytes | str = await out if self._async_serializer else out  # type: ignore
        except Exception as e:
            raise StreaqError("Failed to serialize data!") from e
        if self.signing_secret:
            # will only work if data is binary data
            if isinstance(serialized, str):
                raise StreaqError("Can't sign non-binary data from serializer!")
            serialized += hmac.digest(self.signing_secret, serialized, "sha256")
        return serialized

    async def deserialize(self, data: Any) -> Any:
        """
        Wrap deserializer to validate signature from last 32 bytes if applicable.
        """
        if self.signing_secret:
            data_bytes, signature = data[:-32], data[-32:]
            verify = hmac.digest(self.signing_secret, data_bytes, "sha256")
            if not hmac.compare_digest(signature, verify):
                raise StreaqError("Invalid signature for task data!")
            data = data_bytes
        try:
            out = self.deserializer(data)
            return await out if self._async_deserializer else out
        except Exception as e:
            raise StreaqError("Failed to deserialize data!") from e

    async def results_for(
        self, tasks: Sequence[Task[Any, T]], timeout: timedelta | int | None = None
    ) -> list[TaskResult[T]]:
        """
        Wait for all task results over one blocking Redis connection.

        :param tasks: collection of tasks to get results for
        :param timeout: amount of time to wait before raising a `TimeoutError`

        :return: a list of `TaskResult` objects corresponding to task order
        """
        if not tasks:
            return []
        with fail_after(to_seconds(timeout)):
            raw = await self._read_results([t.id for t in tasks], wait=True)
        results = await gather(
            *[self._deserialize_result(t.id, raw[t.id]) for t in tasks]
        )
        return list(results)


async def _map(
    worker: Worker[Any],
    data: Collection[Any],
    *,
    to: str,
    args: tuple[Any, ...] = (),
    kwargs: dict[str, Any] | None = None,
) -> list[Any]:
    # deterministic IDs, so a retried parent doesn't rerun finished subtasks
    ctx = _task_context.get()
    tasks = [
        worker.enqueue_unsafe(to, d, *args, **(kwargs or {})).start(
            id=ctx.derive_id(key=str(i))
        )
        for i, d in enumerate(data)
    ]
    await worker.enqueue_many(tasks)
    results = await worker.results_for(tasks)
    for res in results:
        if not res.success:
            raise StreaqError("Subtask failed!") from res.exception
    return [res.result for res in results]


async def _filter(
    worker: Worker[Any],
    data: Collection[Any],
    *,
    by: str,
    args: tuple[Any, ...] = (),
    kwargs: dict[str, Any] | None = None,
) -> list[Any]:
    results = await _map(worker, data, to=by, args=args, kwargs=kwargs)
    return [d for d, r in zip(data, results) if r]
