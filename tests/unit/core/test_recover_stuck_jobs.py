"""Unit tests for PollingScheduler._recover_stuck_jobs()."""

from datetime import timedelta
from unittest.mock import MagicMock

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


def _make_stuck_job(storage, job_id="stuck-1", stuck_seconds=600, lock_ttl=300):
    """Create a job in RUNNING state with updated_at far in the past."""
    stuck_time = (utc_now() - timedelta(seconds=stuck_seconds)).isoformat()
    storage.create_job(
        {
            "job_id": job_id,
            "name": "Stuck Job",
            "trigger_type": "interval",
            "trigger_args": {"seconds": 30},
            "timezone": "UTC",
            "status": "running",
            "next_run_time": utc_now().isoformat(),
            "next_run_time_local": utc_now().isoformat(),
            "metadata": {},
            "created_at": stuck_time,
            "updated_at": stuck_time,
        }
    )


class TestRecoverStuckJobs:
    """Test _recover_stuck_jobs() detection and recovery logic."""

    def test_recovers_stuck_running_job(self):
        """RUNNING 상태 + updated_at이 lock_ttl*2 초과 → SCHEDULED로 복구."""
        scheduler = _make_scheduler()
        storage = scheduler.storage
        _make_stuck_job(storage, stuck_seconds=700, lock_ttl=300)

        scheduler._recover_stuck_jobs()

        job = storage.get_job("stuck-1")
        assert job["status"] == "scheduled"

    def test_does_not_recover_recent_running_job(self):
        """RUNNING 상태지만 updated_at이 범위 내 → 복구 안 함."""
        scheduler = _make_scheduler()
        storage = scheduler.storage

        # updated_at이 최근 (1초 전)
        recent_time = (utc_now() - timedelta(seconds=1)).isoformat()
        storage.create_job(
            {
                "job_id": "recent-1",
                "name": "Recent Running Job",
                "trigger_type": "interval",
                "trigger_args": {"seconds": 30},
                "timezone": "UTC",
                "status": "running",
                "next_run_time": utc_now().isoformat(),
                "next_run_time_local": utc_now().isoformat(),
                "metadata": {},
                "created_at": recent_time,
                "updated_at": recent_time,
            }
        )

        scheduler._recover_stuck_jobs()

        job = storage.get_job("recent-1")
        assert job["status"] == "running"

    def test_does_not_recover_scheduled_job(self):
        """SCHEDULED 상태 job은 복구 대상이 아님."""
        scheduler = _make_scheduler()
        storage = scheduler.storage

        old_time = (utc_now() - timedelta(seconds=700)).isoformat()
        storage.create_job(
            {
                "job_id": "sched-1",
                "name": "Old Scheduled Job",
                "trigger_type": "interval",
                "trigger_args": {"seconds": 30},
                "timezone": "UTC",
                "status": "scheduled",
                "next_run_time": utc_now().isoformat(),
                "next_run_time_local": utc_now().isoformat(),
                "metadata": {},
                "created_at": old_time,
                "updated_at": old_time,
            }
        )

        scheduler._recover_stuck_jobs()

        job = storage.get_job("sched-1")
        assert job["status"] == "scheduled"

    def test_cas_failure_logs_warning(self):
        """CAS 실패 시 경고 로깅만 하고 예외 미전파."""
        storage = MagicMock()
        # query returns a stuck job
        storage.query_jobs.return_value = [{"job_id": "stuck-1", "status": "running"}]
        # CAS fails
        storage.compare_and_swap_job.side_effect = Exception("CAS conflict")

        scheduler = _make_scheduler()
        scheduler.storage = storage  # override storage

        # Should not raise - exception is caught and logged
        scheduler._recover_stuck_jobs()

        storage.compare_and_swap_job.assert_called_once()

    def test_no_stuck_jobs_returns_normally(self):
        """복구 대상이 없을 때 정상 반환."""
        scheduler = _make_scheduler()
        # No jobs at all
        scheduler._recover_stuck_jobs()
        # Should complete without error


class TestHeartbeatPreventsFalseRecovery:
    """A job that merely runs for a long time must not be mistaken for an orphan.

    Recovery keys off a stale updated_at. Live jobs keep theirs fresh via heartbeat(),
    so only jobs whose owning process actually died get reclaimed — otherwise the same
    job would execute twice concurrently.
    """

    def test_heartbeat_refreshes_running_job(self):
        """실행 중으로 추적된 job은 heartbeat()가 updated_at을 갱신."""
        scheduler = _make_scheduler(lock_ttl_seconds=10)
        storage = scheduler.storage
        _make_stuck_job(storage, job_id="alive-1", stuck_seconds=600)

        stale_updated_at = storage.get_job("alive-1")["updated_at"]
        scheduler._execution_coordinator._track_running("alive-1")
        scheduler._execution_coordinator.heartbeat()

        assert storage.get_job("alive-1")["updated_at"] > stale_updated_at

    def test_live_long_running_job_is_not_recovered(self):
        """하트비트 중인 장기 실행 job → 복구 대상 아님 (중복 실행 방지)."""
        scheduler = _make_scheduler(lock_ttl_seconds=10)  # stuck cutoff = 20s
        storage = scheduler.storage
        _make_stuck_job(storage, job_id="alive-1", stuck_seconds=600)

        scheduler._execution_coordinator._track_running("alive-1")
        scheduler._execution_coordinator.heartbeat()
        scheduler._recover_stuck_jobs()

        assert storage.get_job("alive-1")["status"] == "running"

    def test_crashed_process_job_is_still_recovered(self):
        """하트비트가 끊긴 job(프로세스 사망) → 여전히 복구."""
        scheduler = _make_scheduler(lock_ttl_seconds=10)
        storage = scheduler.storage
        _make_stuck_job(storage, job_id="orphan-1", stuck_seconds=600)

        # Nothing is tracked: the owning process is gone, so no heartbeat lands
        scheduler._execution_coordinator.heartbeat()
        scheduler._recover_stuck_jobs()

        assert storage.get_job("orphan-1")["status"] == "scheduled"

    def test_recovery_cas_pins_observed_updated_at(self):
        """복구 CAS는 조회 시점 updated_at을 조건에 포함 (하트비트와의 레이스 차단)."""
        storage = MagicMock()
        storage.query_jobs.return_value = [
            {"job_id": "stuck-1", "status": "running", "updated_at": "2026-01-01T00:00:00+00:00"}
        ]
        storage.compare_and_swap_job.return_value = (False, None)

        scheduler = _make_scheduler()
        scheduler.storage = storage

        scheduler._recover_stuck_jobs()

        expected = storage.compare_and_swap_job.call_args.kwargs["expected_values"]
        assert expected["status"] == "running"
        assert expected["updated_at"] == "2026-01-01T00:00:00+00:00"

    def test_completed_job_stops_being_heartbeated(self):
        """실행이 끝난 job은 추적 해제되어 더 이상 갱신되지 않음."""
        scheduler = _make_scheduler(lock_ttl_seconds=10)
        storage = scheduler.storage
        _make_stuck_job(storage, job_id="done-1", stuck_seconds=600)

        coordinator = scheduler._execution_coordinator
        coordinator._track_running("done-1")
        coordinator._untrack_running("done-1")

        stale_updated_at = storage.get_job("done-1")["updated_at"]
        coordinator.heartbeat()

        assert storage.get_job("done-1")["updated_at"] == stale_updated_at
