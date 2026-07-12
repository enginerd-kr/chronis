"""Unit tests for _execute_queued_jobs() error paths."""

from unittest.mock import Mock

from chronis import InMemoryLock, InMemoryStorage, PollingScheduler
from chronis.utils.time import utc_now


def _make_scheduler(**overrides):
    defaults = {
        "storage_adapter": InMemoryStorage(),
        "lock_adapter": InMemoryLock(),
        "polling_interval_seconds": 1,
        "verbose": False,
    }
    defaults.update(overrides)
    return PollingScheduler(**defaults)


class TestExecuteQueuedJobsErrorPaths:
    """Test _execute_queued_jobs() error handling."""

    def test_deleted_job_marked_completed(self):
        """Queue에 있지만 storage에서 삭제된 job → mark_completed 호출."""
        scheduler = _make_scheduler()

        # Add job to queue
        scheduler._job_queue.add_job("deleted-job")

        # Storage has no such job (simulates deletion between enqueue and execute)
        # InMemoryStorage returns None for get_job("deleted-job")

        scheduler._execute_queued_jobs()

        # Job should be removed from queue tracking
        assert "deleted-job" not in scheduler._job_queue._known_job_ids

    def test_try_execute_failure_marks_completed(self):
        """try_execute 실패 (lock 획득 실패) → mark_completed 호출."""
        scheduler = _make_scheduler()
        storage = scheduler.storage

        now = utc_now()
        storage.create_job(
            {
                "job_id": "lock-fail",
                "name": "Lock Fail Job",
                "trigger_type": "interval",
                "trigger_args": {"seconds": 30},
                "timezone": "UTC",
                "status": "scheduled",
                "next_run_time": now.isoformat(),
                "next_run_time_local": now.isoformat(),
                "metadata": {},
                "created_at": now.isoformat(),
                "updated_at": now.isoformat(),
            }
        )

        scheduler._job_queue.add_job("lock-fail")

        # Mock try_execute to return False (lock failure)
        scheduler._execution_coordinator.try_execute = Mock(return_value=False)

        scheduler._execute_queued_jobs()

        # Job should be removed from queue tracking
        assert "lock-fail" not in scheduler._job_queue._known_job_ids
        scheduler._execution_coordinator.try_execute.assert_called_once()

    def test_backpressure_full_queue_returns_zero(self):
        """Queue가 가득 찬 상태에서 _enqueue_jobs() → 0 반환."""
        scheduler = _make_scheduler(max_queue_size=2)

        # Fill the queue
        scheduler._job_queue.add_job("job-1")
        scheduler._job_queue.add_job("job-2")

        assert scheduler._job_queue.get_available_slots() == 0

        added = scheduler._enqueue_jobs()
        assert added == 0

    def test_outer_exception_caught_and_logged(self):
        """_execute_queued_jobs 내부 예외 → 로깅 후 정상 반환."""
        scheduler = _make_scheduler()

        # Add a job to make the while loop enter
        scheduler._job_queue.add_job("crash-job")

        # Mock get_jobs_batch to raise
        scheduler.storage.get_jobs_batch = Mock(side_effect=RuntimeError("DB down"))

        # Should not raise
        scheduler._execute_queued_jobs()

        # Logger should have been called with error
        # (We can't easily check logger mock since it's a real logger,
        # but the key test is that no exception propagates)

    def test_empty_queue_returns_immediately(self):
        """빈 큐에서 _execute_queued_jobs() 즉시 반환."""
        scheduler = _make_scheduler()

        assert scheduler._job_queue.is_empty()

        # Should complete without error and without touching storage
        scheduler._execute_queued_jobs()


class TestQueueSlotsAlwaysReleased:
    """Dequeued job IDs must never be stranded in the in-flight set.

    A stranded ID is never re-enqueued and its queue slot is never returned, so a single
    transient storage/lock error would permanently starve the scheduler.
    """

    def test_storage_error_releases_every_dequeued_job(self):
        """get_jobs_batch 예외 → dequeue된 job_id 전부 반납, 큐 자력 회복."""
        scheduler = _make_scheduler(max_queue_size=5)

        for i in range(5):
            scheduler._job_queue.add_job(f"job-{i}")
        assert scheduler._job_queue.get_available_slots() == 0

        scheduler.storage.get_jobs_batch = Mock(side_effect=ConnectionError("storage timeout"))
        scheduler._execute_queued_jobs()

        assert scheduler._job_queue.get_available_slots() == 5
        assert scheduler._job_queue.get_status()["in_flight_jobs"] == 0
        # The same job can be picked up again on the next poll
        assert scheduler._job_queue.add_job("job-0") is True

    def test_lock_acquire_error_releases_every_dequeued_job(self):
        """lock.acquire 예외 → 배치 전체가 중단되지 않고 슬롯 전부 반납."""
        scheduler = _make_scheduler(max_queue_size=5)
        storage = scheduler.storage

        for i in range(3):
            storage.create_job(
                {
                    "job_id": f"job-{i}",
                    "name": "Job",
                    "trigger_type": "interval",
                    "trigger_args": {"seconds": 30},
                    "timezone": "UTC",
                    "status": "scheduled",
                    "next_run_time": utc_now().isoformat(),
                    "next_run_time_local": utc_now().isoformat(),
                    "metadata": {},
                    "created_at": utc_now().isoformat(),
                    "updated_at": utc_now().isoformat(),
                }
            )
            scheduler._job_queue.add_job(f"job-{i}")

        scheduler.lock.acquire = Mock(side_effect=ConnectionError("lock backend down"))
        scheduler._execute_queued_jobs()

        assert scheduler._job_queue.get_available_slots() == 5
        assert scheduler._job_queue.get_status()["in_flight_jobs"] == 0

    def test_lock_release_error_does_not_abort_batch(self):
        """lock.release 실패는 non-critical → 나머지 job은 계속 dispatch."""
        scheduler = _make_scheduler(max_queue_size=5)
        storage = scheduler.storage
        executed = []
        scheduler.register_job_function("noop", lambda **kwargs: executed.append(1))

        for i in range(3):
            storage.create_job(
                {
                    "job_id": f"job-{i}",
                    "name": "Job",
                    "trigger_type": "interval",
                    "trigger_args": {"seconds": 30},
                    "timezone": "UTC",
                    "func_name": "noop",
                    "status": "scheduled",
                    "next_run_time": utc_now().isoformat(),
                    "next_run_time_local": utc_now().isoformat(),
                    "metadata": {},
                    "created_at": utc_now().isoformat(),
                    "updated_at": utc_now().isoformat(),
                }
            )
            scheduler._job_queue.add_job(f"job-{i}")

        # tenacity reraise=True surfaces the original error, not RetryError
        scheduler.lock.release = Mock(side_effect=ConnectionError("lock backend down"))

        scheduler._execute_queued_jobs()
        scheduler._executor.shutdown(wait=True)

        assert len(executed) == 3
        assert scheduler._job_queue.get_available_slots() == 5
