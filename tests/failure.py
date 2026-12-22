import sys

import pytest
from anyio import create_task_group, run, sleep

from streaq import Worker


@pytest.mark.anyio
async def test_reclaim_idle_task(redis_url: str, task_id: str, queue_name: str):
    worker1 = Worker(redis_url=redis_url, queue_name=queue_name, idle_timeout=3)

    @worker1.task(name="foo")
    async def foo() -> None:
        await sleep(3)

    async with create_task_group() as tg:
        await tg.start(worker1.run_async)
        task = foo.enqueue()
        task.id = task_id
        await task


if __name__ == "__main__":
    if len(sys.argv) == 3:
        Worker(redis_url=sys.argv[1], queue_name=sys.argv[2], id="doomed").run_sync()
    else:
        run(test_reclaim_idle_task, sys.argv[1], sys.argv[2], sys.argv[3])
