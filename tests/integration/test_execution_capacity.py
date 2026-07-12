"""max_workers must be a real bound, and a hung job must not take the scheduler down with it."""

import asyncio
import threading
import time

import pytest

from chronis import InMemoryStorage, PollingScheduler
from chronis.core.state import JobStatus
from chronis.utils.time import utc_now


def _due_now(scheduler, job_id):
    scheduler.storage.update_job(job_id, {"next_run_time": utc_now().isoformat()})
    scheduler._job_queue.add_job(job_id)


@pytest.mark.integration
class TestTimedOutJobsDoNotStarveTheScheduler:
    """A timed-out sync job's thread cannot be killed, so it is abandoned.

    Its *capacity* must come back regardless. Held on a ThreadPoolExecutor, max_workers
    hung jobs would permanently consume every worker and the node would stop executing
    anything at all — silently.
    """

    def test_a_full_pool_of_hung_jobs_still_runs_the_next_job(self):
        storage = InMemoryStorage()
        scheduler = PollingScheduler(
            storage_adapter=storage, polling_interval_seconds=1, max_workers=2
        )

        hang = threading.Event()
        ran = []
        scheduler.register_job_function("hang", lambda **kwargs: hang.wait(30))
        scheduler.register_job_function("normal", lambda **kwargs: ran.append(1))

        # fill every worker with a job that will hang past its timeout
        for i in range(2):
            job = scheduler.create_interval_job(
                func="hang", job_id=f"hang-{i}", seconds=300, timeout_seconds=1
            )
            _due_now(scheduler, job.job_id)
        scheduler._execute_queued_jobs()

        time.sleep(2.5)  # both time out; their threads are still stuck in wait()

        status = scheduler.get_worker_status()
        assert status["in_use"] == 0  # capacity handed back
        assert status["abandoned_threads"] == 2  # ...and the leak is visible, not silent

        scheduler.create_interval_job(func="normal", job_id="normal-1", seconds=300)
        _due_now(scheduler, "normal-1")
        scheduler._execute_queued_jobs()
        time.sleep(1.5)

        assert ran == [1]  # the scheduler is still alive

        hang.set()
        scheduler.stop()

    def test_timed_out_job_is_still_marked_failed(self):
        """Handing the capacity back must not skip the job's own outcome."""
        storage = InMemoryStorage()
        scheduler = PollingScheduler(
            storage_adapter=storage, polling_interval_seconds=1, max_workers=2
        )

        hang = threading.Event()
        scheduler.register_job_function("hang", lambda **kwargs: hang.wait(30))

        job = scheduler.create_interval_job(func="hang", seconds=300, timeout_seconds=1)
        _due_now(scheduler, job.job_id)
        scheduler._execute_queued_jobs()
        time.sleep(2.5)

        assert scheduler.get_job(job.job_id).status == JobStatus.FAILED

        hang.set()
        scheduler.stop()


@pytest.mark.integration
class TestMaxWorkersBoundsAsyncJobs:
    """Async jobs run on the event loop, never touching the worker threads.

    They used to be bounded by nothing: max_workers said one thing and the scheduler did
    another. Capacity is now counted in permits, which async jobs hold too.
    """

    def test_async_jobs_respect_max_workers(self):
        storage = InMemoryStorage()
        scheduler = PollingScheduler(
            storage_adapter=storage, polling_interval_seconds=1, max_workers=2
        )

        running = []
        peak = []
        counter_lock = threading.Lock()

        async def slow(**kwargs):
            with counter_lock:
                running.append(1)
                peak.append(len(running))
            await asyncio.sleep(0.4)
            with counter_lock:
                running.pop()

        scheduler.register_job_function("slow", slow)

        for i in range(8):
            job = scheduler.create_interval_job(func="slow", job_id=f"async-{i}", seconds=300)
            _due_now(scheduler, job.job_id)

        scheduler._execute_queued_jobs()
        time.sleep(1.5)

        assert max(peak) <= 2  # max_workers, not "however many were queued"

        scheduler.stop()

    def test_saturated_pool_leaves_the_job_scheduled_for_the_next_poll(self):
        """A job we have no room for must not be claimed — it would strand in RUNNING."""
        storage = InMemoryStorage()
        scheduler = PollingScheduler(
            storage_adapter=storage, polling_interval_seconds=1, max_workers=1
        )

        hang = threading.Event()
        scheduler.register_job_function("hang", lambda **kwargs: hang.wait(30))

        scheduler.create_interval_job(func="hang", job_id="busy", seconds=300)
        _due_now(scheduler, "busy")
        scheduler._execute_queued_jobs()
        time.sleep(0.3)

        assert scheduler.get_worker_status()["available"] == 0

        scheduler.create_interval_job(func="hang", job_id="waiting", seconds=300)
        _due_now(scheduler, "waiting")
        scheduler._execute_queued_jobs()

        # Not claimed: still SCHEDULED, so the next poll (or another node) can take it
        assert scheduler.get_job("waiting").status == JobStatus.SCHEDULED
        assert scheduler.get_job("busy").status == JobStatus.RUNNING

        hang.set()
        scheduler.stop()
