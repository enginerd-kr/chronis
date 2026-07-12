"""Integration tests for job timeout functionality."""

import asyncio
import time

import pytest

from chronis import InMemoryLock, InMemoryStorage, PollingScheduler
from chronis.core.state import JobStatus
from chronis.utils.time import utc_now


@pytest.mark.integration
class TestJobTimeout:
    """Test job timeout functionality for both sync and async jobs."""

    def test_sync_job_timeout_fails_job(self):
        """Test that sync job times out and marks job as failed."""
        storage = InMemoryStorage()
        lock = InMemoryLock()
        scheduler = PollingScheduler(
            storage_adapter=storage,
            lock_adapter=lock,
            polling_interval_seconds=1,
        )

        # Create a slow function that takes 5 seconds
        def slow_job():
            time.sleep(5)

        scheduler.register_job_function("slow_job", slow_job)

        # Create job with 1 second timeout (runs every 1 second for quick testing)
        job = scheduler.create_interval_job(func="slow_job", seconds=1, timeout_seconds=1)

        scheduler.start()
        time.sleep(4)  # Wait for job to execute and timeout
        scheduler.stop()

        # Job should have failed due to timeout
        result = scheduler.get_job(job.job_id)
        assert result is not None
        assert result.status == JobStatus.FAILED

    @pytest.mark.asyncio
    async def test_async_job_timeout_fails_job(self):
        """Test that async job times out and marks job as failed."""
        storage = InMemoryStorage()
        lock = InMemoryLock()
        scheduler = PollingScheduler(
            storage_adapter=storage,
            lock_adapter=lock,
            polling_interval_seconds=1,
        )

        # Create a slow async function
        async def slow_async_job():
            await asyncio.sleep(5)

        scheduler.register_job_function("slow_async_job", slow_async_job)

        # Create job with 1 second timeout (runs every 1 second for quick testing)
        job = scheduler.create_interval_job(func="slow_async_job", seconds=1, timeout_seconds=1)

        scheduler.start()
        await asyncio.sleep(4)  # Wait for job to execute and timeout
        scheduler.stop()

        # Job should have failed due to timeout
        result = scheduler.get_job(job.job_id)
        assert result is not None
        assert result.status == JobStatus.FAILED

    def test_sync_job_within_timeout_succeeds(self):
        """Test that sync job completes successfully within timeout."""
        storage = InMemoryStorage()
        lock = InMemoryLock()
        scheduler = PollingScheduler(
            storage_adapter=storage,
            lock_adapter=lock,
            polling_interval_seconds=1,
        )

        execution_count = {"count": 0}

        def fast_job():
            execution_count["count"] += 1
            time.sleep(0.1)  # Fast job

        scheduler.register_job_function("fast_job", fast_job)

        # Create job with 5 second timeout (plenty of time, runs every 1 second)
        job = scheduler.create_interval_job(func="fast_job", seconds=1, timeout_seconds=5)

        scheduler.start()
        time.sleep(4)  # Wait for execution
        scheduler.stop()

        # Job should have succeeded
        assert execution_count["count"] > 0
        result = scheduler.get_job(job.job_id)
        assert result is not None
        assert result.status == JobStatus.SCHEDULED  # Recurring job stays scheduled

    @pytest.mark.asyncio
    async def test_async_job_within_timeout_succeeds(self):
        """Test that async job completes successfully within timeout."""
        storage = InMemoryStorage()
        lock = InMemoryLock()
        scheduler = PollingScheduler(
            storage_adapter=storage,
            lock_adapter=lock,
            polling_interval_seconds=1,
        )

        execution_count = {"count": 0}

        async def fast_async_job():
            execution_count["count"] += 1
            await asyncio.sleep(0.1)  # Fast job

        scheduler.register_job_function("fast_async_job", fast_async_job)

        # Create job with 5 second timeout (plenty of time, runs every 1 second)
        job = scheduler.create_interval_job(func="fast_async_job", seconds=1, timeout_seconds=5)

        scheduler.start()
        await asyncio.sleep(4)  # Wait for execution
        scheduler.stop()

        # Job should have succeeded
        assert execution_count["count"] > 0
        result = scheduler.get_job(job.job_id)
        assert result is not None
        assert result.status == JobStatus.SCHEDULED  # Recurring job stays scheduled

    def test_job_without_timeout_runs_indefinitely(self):
        """Test that job without timeout can run for extended period."""
        storage = InMemoryStorage()
        lock = InMemoryLock()
        scheduler = PollingScheduler(
            storage_adapter=storage,
            lock_adapter=lock,
            polling_interval_seconds=1,
        )

        execution_count = {"count": 0}

        def long_job():
            execution_count["count"] += 1
            time.sleep(2)  # Takes 2 seconds

        scheduler.register_job_function("long_job", long_job)

        # Create job WITHOUT timeout (runs every 1 second)
        job = scheduler.create_interval_job(func="long_job", seconds=1, timeout_seconds=None)

        scheduler.start()
        time.sleep(5)  # Wait for execution
        scheduler.stop()

        # Job should have succeeded even though it took 2 seconds
        assert execution_count["count"] > 0
        result = scheduler.get_job(job.job_id)
        assert result is not None
        assert result.status == JobStatus.SCHEDULED


@pytest.mark.integration
class TestTimeoutDoesNotOverwriteSuccess:
    """The timeout Timer must not overwrite an outcome the worker already decided.

    The Timer stays armed while post-execution handling (storage write + callbacks) runs.
    Before the outcome gate, a job that finished just under its timeout could still be
    flipped to FAILED here — terminal for a recurring job, since only SCHEDULED jobs are
    ever polled again.
    """

    def _scheduler(self, storage, events):
        return PollingScheduler(
            storage_adapter=storage,
            lock_adapter=InMemoryLock(),
            polling_interval_seconds=1,
            on_success=lambda job_id, info: events.append("success"),
            on_failure=lambda job_id, err, info: events.append("failure"),
        )

    def test_success_during_slow_post_processing_is_not_flipped_to_failed(self):
        """타임아웃 직전 성공 + 느린 후처리 → 타이머가 발화해도 FAILED로 뒤집히지 않음."""
        storage = InMemoryStorage()
        events = []
        scheduler = self._scheduler(storage, events)
        scheduler.register_job_function("quick_job", lambda: None)

        job = scheduler.create_interval_job(func="quick_job", seconds=30, timeout_seconds=1)

        # Success handling outlives the 1s timeout, so the Timer fires mid-handling.
        original_handle_success = scheduler._execution_coordinator._handle_job_success

        def slow_success(job_data, job_logger):
            time.sleep(2)
            original_handle_success(job_data, job_logger)

        scheduler._execution_coordinator._handle_job_success = slow_success

        storage.update_job(job.job_id, {"next_run_time": utc_now().isoformat()})  # due now
        scheduler._job_queue.add_job(job.job_id)
        scheduler._execute_queued_jobs()
        time.sleep(4)
        scheduler.stop()

        assert events == ["success"]
        result = scheduler.get_job(job.job_id)
        assert result.status == JobStatus.SCHEDULED

    def test_genuine_timeout_still_fails_the_job(self):
        """실제로 타임아웃을 초과한 job은 여전히 FAILED + on_failure만 호출."""
        storage = InMemoryStorage()
        events = []
        scheduler = self._scheduler(storage, events)
        scheduler.register_job_function("slow_job", lambda: time.sleep(3))

        job = scheduler.create_interval_job(func="slow_job", seconds=30, timeout_seconds=1)

        storage.update_job(job.job_id, {"next_run_time": utc_now().isoformat()})  # due now
        scheduler._job_queue.add_job(job.job_id)
        scheduler._execute_queued_jobs()
        time.sleep(4)
        scheduler.stop()

        assert events == ["failure"]
        result = scheduler.get_job(job.job_id)
        assert result.status == JobStatus.FAILED
