Tasks
=====

Task execution
--------------

streaQ uses a task execution model called "pessimistic execution" or "at-least-once": tasks aren’t removed from the queue until they’ve either succeeded or failed. If the worker shuts down, the task will remain in the queue to be picked up by another worker. ``Worker.idle_timeout`` controls how often task liveness is updated (and consequently, how quickly stuck tasks can be retried).

All streaQ tasks should therefore be designed to cope with being called repeatedly if they’re cancelled. If necessary, use database transactions, idempotency keys or Redis to mark when non-repeatable work has completed to avoid doing it twice. Alternatively, you can opt-out of this behavior on a per-task basis by passing ``max_tries=1`` to the task constructor.

.. note::
   Idempotency is super easy with Redis, see `here <https://gist.github.com/Graeme22/5cd3bffba46480d3936dad407b14d6a4>`_!

streaQ handles exceptions in the following manner:

* ``StreaqRetry`` exceptions result in retrying the task, sometimes after a delay (see below).
* ``asyncio.CancelledError`` or ``trio.Cancelled`` exceptions result in the task failing if the task was aborted by the user, or being retried if the worker was shut down unexpectedly.
* Any other exception will result in the task failing.

Registering tasks
-----------------

In order to run tasks, they must first be registered with the worker. Let's assume we have a worker that looks like this:

.. code-block:: python

   from streaq import Worker
   worker = Worker(redis_url="redis://localhost:6379")

We can now register async functions with the worker:

.. code-block:: python

   from anyio import sleep  # you can just as well use asyncio or trio

   @worker.task
   async def sleeper(time: int) -> int:
       await sleep(time)
       return time

The ``task`` decorator has several optional arguments that can be used to customize behavior:

- ``expire``: time after which to dequeue the task, if ``None`` will never be dequeued. Not compatible with idempotency guarantees or the dead-letter queue.
- ``max_tries``: maximum number of attempts before giving up if task is retried; defaults to ``3``
- ``name``: use a custom name for the task instead of the function name
- ``retry_timeouts``: whether to retry the task if it times out; defaults to ``False``
- ``silent``: whether to silence task logs; defaults to False
- ``timeout``: amount of time to run the task before raising ``TimeoutError``; ``None`` means never timeout
- ``ttl``: amount of time to store task result in Redis; defaults to 5 minutes. ``None`` means never delete results, ``0`` means never store results. (Note that a TTL of ``0`` means you will not be able to fetch results or confirm task abortion was successful!)

For example:

.. code-block:: python

   @worker.task(timeout=5, max_tries=2, retry_timeouts=True)
   async def foo(): ...

Enqueuing tasks
---------------

Once registered, tasks can then be queued up for execution by worker processes (with full type safety!) using the worker's async context manager:

.. code-block:: python

   async with worker:
       # these two are equivalent
       await sleeper.enqueue(5)
       await sleeper.enqueue(5).start()

We can also defer task execution to a later time:

.. code-block:: python

   from datetime import datetime

   async with worker:
       await sleeper.enqueue(3).start(delay=10)  # start after 10 seconds
       await sleeper.enqueue(3).start(schedule=datetime(...))  # start at a specific time

.. warning::

   Scheduling uses the worker's own clock, so make sure Redis and worker machines are NTP-synced!

.. note::

   ``Task.enqueue()`` is actually a sync function that returns a ``Task`` object. Since ``Task`` is awaitable, it gets enqueued when awaited. Therefore, you should always use await even though ``Task.enqueue()`` is sync, unless you're enqueuing by batch (see below).

Task priorities
---------------

Sometimes, certain critical tasks should "skip the line" and receive priority over other tasks. streaQ supports this by allowing you to specify a priority when enqueuing tasks. If a low priority queue is backed up, you can use a high priority queue to ensure that critical tasks are executed quickly.

By passing the ``priorities`` argument on worker creation, you can create an arbitrary number of queues with your priority ordering. (Please take into account that there will be a slight performance penalty per additional queue. Consider spinning up separate workers with different queue names instead.)

.. code-block:: python

   # this list should be ordered from lowest to highest
   worker = Worker(priorities=["low", "high"])

   async with worker:
       await sleeper.enqueue(3).start(priority="low")

Here's an example that demonstrates how priorities work. Note that the low priority task is enqueued first, but the high priority task is executed first. (Make sure to run this *before* starting the worker!)

.. code-block:: python

   worker = Worker(concurrency=1)  # max 1 task running at a time for demo

   @worker.task
   async def low() -> None:
       print("Low priority task")

   @worker.task
   async def high() -> None:
       print("High priority task")

   async with worker:
       await low.enqueue().start(priority="low")
       await high.enqueue().start(priority="high")

Enqueuing by batch
------------------

For most cases, the above method of enqueuing tasks is sufficient. However, streaQ also provides a way to enqueue a group of tasks together in order to maximize efficiency:

.. code-block:: python

   # importantly, we're not using `await` here
   tasks = [sleeper.enqueue(i) for i in range(10)]
   async with worker:
       await worker.enqueue_many(tasks)

Running tasks locally
---------------------

Sometimes, you may wish to run a task's underlying function directly and skip enqueuing entirely. This can be done easily:

.. code-block:: python

   await sleeper(3)

Note that tasks that require access to task or worker dependencies will fail when run this way as context is handled by running workers.

Task status & results
---------------------

Enqueued tasks return a ``Task`` object which can be used to wait for task results or view the task's status:

.. code-block:: python

   from datetime import timedelta

   async with worker:
       task = await sleeper.enqueue(3).start(delay=timedelta(seconds=5))
       print(await task.status())
       print(await task.result())
       print(await task.status())

.. code-block:: python

   TaskStatus.SCHEDULED
   TaskResult(fn_name='sleeper', enqueue_time=1740763800091, success=True, start_time=1740763805099, finish_time=1740763808102, tries=1, worker_id='ca5bd9eb', _result=3)
   TaskStatus.DONE

The ``TaskResult`` object contains information about the task, such as start/end time. The ``TaskResult.success`` flag will tell you whether the task succeeded or failed. If ``True``, you can access the result via ``TaskResult.result``; otherwise, you can access the exception via ``TaskResult.exception``.

Task exceptions
---------------

If an exception occurs while performing the task, the ``TaskResult.success`` flag will be set to ``False`` and the exception object will be available in the ``TaskResult.exception`` property:

.. code-block:: python

    async with worker:
        result = await task.result()

        if not result.success:
            print(result.exception)

.. important::

    If you're using the default serializer (pickle), the exception object won't contain traceback information, since pickle doesn't natively support serializing traceback objects — this information will be lost during serialization and deserialization.

    To keep the full traceback details for exceptions, you can use the `python-tblib <https://github.com/ionelmc/python-tblib>`_ package. This package makes it easy to serialize traceback objects with pickle. In most cases just two lines of code are needed to add this support:

    .. code-block:: python

        from tblib import pickling_support

        # Declare your custom exceptions
        class MyException(Exception): ...

        # Finally, install tblib
        pickling_support.install()


Task context
------------

As we've already seen, tasks can access the worker context via ``Worker.context``. In addition to this, streaQ provides a per-task context via ``RegisteredTask.context``, with task-specific information such as the try count:

.. code-block:: python

   @worker.task
   async def get_id() -> str:
       return get_id.context.task_id

Accessing ``context`` anywhere outside of a task will result in an error.

Retrying tasks
--------------

streaQ provides a special exception that you can raise manually inside of your tasks to make sure that they're retried (as long as ``tries <= max_tries`` for that task):

.. code-block:: python

   from streaq import StreaqRetry

   @worker.task
   async def try_thrice() -> bool:
       if try_thrice.context.tries < 3:
           raise StreaqRetry("Retrying!")
       return True

By default, the retries will use an exponential backoff, where each retry happens after a ``try**2`` second delay. To change this behavior, you can pass the ``delay`` or ``schedule`` parameters to the ``StreaqRetry`` exception. You can pass ``retry_timeouts=True`` to a task decorator to retry tasks on timeout as well.

.. _dead-letter-queue:

Dead-letter queue
-----------------

By default, a task that fails terminally just stores its failed result. If you pass ``dlq_ttl`` to the worker, failed tasks are instead *parked* in a dead-letter queue (DLQ), where you can inspect, requeue, or purge them:

.. code-block:: python

   from datetime import timedelta

   worker = Worker(dlq_ttl=timedelta(days=7))  # park dead tasks for a week

A task is parked for most kinds of terminal failures (that is, non-retryable and no fallback set). However, tasks that are aborted or expire aren't parked.

Once a task is in the DLQ, you can view it in the :doc:`web UI <cli>` and decide how to proceed:

- **Requeuing** a task moves the task back to the live queue, resets its retry count, and discards its failed result:

  .. code-block:: python

     async with worker:
         await worker.requeue_by_id(task_id)

- **Purging** a task deletes it and its result permanently.

  .. code-block:: python

     async with worker:
         await worker.purge_by_id(task_id)

  After ``dlq_ttl`` the task and its dependency chain will be purged automatically.

A parked task's failure result is kept for ``max(task_ttl, dlq_ttl)``. If a task with a dependent is parked, the dependency chain will be left untouched (unless a fallback fires), so the chain will resume if the parent task is requeued and runs successfully; see :ref:`chains-and-the-dlq`.

Cancelling tasks
----------------

Tasks that are running or enqueued can be aborted manually:

.. code-block:: python

   task = await sleeper.enqueue(3)
   await task.abort()

``abort`` returns ``True`` if the worker confirms cancellation before the timeout. With ``timeout=0``, it requests cancellation and returns ``False`` without waiting for confirmation.

Cron jobs
---------

streaQ also includes cron jobs, which allow you to run code at regular, scheduled intervals. You can register a cron job like this:

.. code-block:: python

   # 9:30 on weekdays
   @worker.cron("30 9 * * mon-fri")
   async def cron() -> None:
       print("Kyrie eleison!")

The ``cron`` decorator has one required parameter: the crontab to use, which follows the format specified `here <https://github.com/josiahcarlson/parse-crontab?tab=readme-ov-file#description>`_. It also has the same optional parameters as the ``task`` decorator.

The timezone used for the scheduler can be controlled via the worker's ``tz`` parameter.

Dynamic cron jobs
-----------------

Aside from defining cron jobs with the decorator, you can also schedule tasks dynamically:

.. code-block:: python

   task = await sleeper.enqueue(1).start(schedule="*/5 * * * *")  # every 5 minutes

This causes the task to run repeatedly with the given arguments at the given schedule. To stop scheduling a repeating task, you can use:

.. code-block:: python

   await task.unschedule()
   # OR
   await worker.unschedule_by_id(task.id)

Synchronous functions
---------------------

streaQ also supports synchronous functions as second-class citizens for use with mixed codebases. Sync functions will be run in a separate thread, so they won't block the event loop; however, if you need true parallelism for CPU-bound work, you'll need to use a free-threaded Python version.

Note that if the task waiting for its completion is cancelled, the thread will still run its course but its return value (or any raised exception) will be ignored.

.. code-block:: python

   import time

   @worker.task
   def sync_sleep(seconds: int) -> int:
       time.sleep(seconds)
       return seconds

   # here we use await, the wrapper does the magic for us!
   async with worker:
       task = await sync_sleep.enqueue(1)
       print(await task.result(3))

Idempotency
-----------

streaQ tasks are idempotent by default, keyed on their task ID:

.. code-block:: python

   async with worker:
       task = sleeper.enqueue(1)
       t1 = await task
       # second enqueue does nothing
       t2 = await task
       # both point to the same result object
       assert await t1.result() == await t2.result()

Each call to ``enqueue()`` creates a new task with an auto-generated UUID. Idempotency guarantees last as long as a task's TTL. If you need to ensure idempotency keys are consistent between streaQ and your database, you can set a task's ID manually before enqueuing:

.. code-block:: python

   task = await sleeper.enqueue(1).start(id="my-uuid")

.. warning::

   Don't use the ``expire`` parameter when you need idempotency, as you could potentially undermine idempotency guarantees if the task gets dequeued between the first and second calls!
