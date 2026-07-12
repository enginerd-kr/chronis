"""Pure unit tests for PollingScheduler parameter validation."""

import pytest

from chronis.adapters.lock.memory import InMemoryLock
from chronis.adapters.storage.memory import InMemoryStorage
from chronis.core.schedulers.polling_scheduler import PollingScheduler


class TestPollingIntervalValidation:
    """Test polling_interval_seconds validation."""

    def test_polling_interval_below_minimum_raises_error(self):
        """Test that polling_interval < MIN_POLLING_INTERVAL raises ValueError."""
        with pytest.raises(ValueError) as exc_info:
            PollingScheduler(
                storage_adapter=InMemoryStorage(),
                lock_adapter=InMemoryLock(),
                polling_interval_seconds=0,  # Below MIN (1)
            )

        assert "must be >=" in str(exc_info.value)

    def test_polling_interval_above_maximum_raises_error(self):
        """Test that polling_interval > MAX_POLLING_INTERVAL raises ValueError."""
        with pytest.raises(ValueError) as exc_info:
            PollingScheduler(
                storage_adapter=InMemoryStorage(),
                lock_adapter=InMemoryLock(),
                polling_interval_seconds=4000,  # Above MAX (3600)
            )

        assert "should not exceed" in str(exc_info.value)


class TestLockTTLValidation:
    """Test lock_ttl_seconds validation."""

    def test_lock_ttl_less_than_2x_polling_raises_error(self):
        """Test that lock_ttl < 2x polling_interval raises ValueError."""
        with pytest.raises(ValueError) as exc_info:
            PollingScheduler(
                storage_adapter=InMemoryStorage(),
                lock_adapter=InMemoryLock(),
                polling_interval_seconds=10,
                lock_ttl_seconds=15,  # Less than 2x (20)
            )

        assert "at least 2x" in str(exc_info.value)


class TestFunctionRegistration:
    """A job whose func_name never resolves would fail on every single run.

    Callables are keyed by import path, so create_job registers them under that name;
    an unknown string name is only warned about, since creating a job in one process and
    executing it in another is a supported deployment.
    """

    def _scheduler(self):
        return PollingScheduler(
            storage_adapter=InMemoryStorage(),
            lock_adapter=InMemoryLock(),
            polling_interval_seconds=1,
        )

    def test_callable_is_auto_registered_under_its_import_path(self):
        """콜러블 전달 → import 경로로 자동 등록되어 실행 시 resolve 가능."""
        scheduler = self._scheduler()

        def my_task(**kwargs):
            pass

        job = scheduler.every(seconds=30).run(my_task)

        stored_func_name = scheduler.storage.get_job(job.job_id)["func_name"]
        assert stored_func_name == f"{my_task.__module__}.my_task"
        assert scheduler._job_registry[stored_func_name] is my_task

    def test_unregistered_string_func_warns_but_creates(self):
        """미등록 문자열 func → 경고만, job 생성은 허용 (분산 배포 지원)."""
        scheduler = self._scheduler()
        warnings = []
        scheduler.logger.warning = lambda msg, **kwargs: warnings.append(kwargs)

        job = scheduler.every(seconds=30).run("not_registered_anywhere")

        assert scheduler.get_job(job.job_id) is not None
        assert any(w.get("func_name") == "not_registered_anywhere" for w in warnings)

    def test_registered_string_func_does_not_warn(self):
        """정상 등록된 func → 경고 없음."""
        scheduler = self._scheduler()
        scheduler.register_job_function("known", lambda **kwargs: None)
        warnings = []
        scheduler.logger.warning = lambda msg, **kwargs: warnings.append(kwargs)

        scheduler.every(seconds=30).run("known")

        assert warnings == []


class TestRestartAfterStop:
    """stop() shuts the thread pool down; a pool cannot be reused, so start() rebuilds it.

    Without this, a restarted scheduler polls and claims jobs but every submit raises,
    so no job ever executes again.
    """

    def test_scheduler_executes_jobs_after_restart(self):
        """start → stop → start 후에도 job이 실제로 실행됨."""
        import time

        scheduler = PollingScheduler(
            storage_adapter=InMemoryStorage(),
            lock_adapter=InMemoryLock(),
            polling_interval_seconds=1,
        )
        runs = []
        scheduler.register_job_function("f", lambda **kwargs: runs.append(1))

        scheduler.start()
        scheduler.stop()
        scheduler.start()

        scheduler.create_interval_job(func="f", seconds=1)
        time.sleep(4)
        scheduler.stop()

        assert len(runs) > 0


class TestLockIsOptional:
    """The storage CAS keeps execution exclusive; the lock only reduces contention.

    So a scheduler must work with no lock adapter at all — and must still never run the
    same job twice, even with several schedulers sharing one storage.
    """

    def test_scheduler_runs_without_a_lock_adapter(self):
        """lock_adapter 미지정 → CAS-only 모드로 정상 실행."""
        import time

        storage = InMemoryStorage()
        scheduler = PollingScheduler(storage_adapter=storage, polling_interval_seconds=1)
        runs = []
        scheduler.register_job_function("f", lambda **kwargs: runs.append(1))

        scheduler.create_interval_job(func="f", seconds=1)
        scheduler.start()
        time.sleep(3)
        scheduler.stop()

        assert scheduler.lock is None
        assert len(runs) > 0

    def test_no_duplicate_execution_across_schedulers_without_lock(self):
        """락 없이 여러 스케줄러가 같은 storage를 공유해도 중복 실행 없음 (CAS가 방어)."""
        import threading
        import time

        storage = InMemoryStorage()
        runs = []
        counter_lock = threading.Lock()

        def work(**kwargs):
            with counter_lock:
                runs.append(1)
            time.sleep(0.05)

        schedulers = []
        for _ in range(3):
            s = PollingScheduler(storage_adapter=storage, polling_interval_seconds=1)
            s.register_job_function("work", work)
            schedulers.append(s)

        schedulers[0].create_interval_job(func="work", job_id="shared", seconds=2)

        for s in schedulers:
            s.start()
        time.sleep(5)
        for s in schedulers:
            s.stop()

        # ~5s at a 2s interval is 2-3 runs; 3 unguarded pods would produce ~3x that
        assert 0 < len(runs) <= 3


class TestLivenessLeaseIsSeparateFromLockTTL:
    """lock_ttl_seconds used to silently control three unrelated durations.

    Lowering it (reasonable — core holds the lock for milliseconds) also tightened the
    liveness lease, moving the scheduler closer to reclaiming jobs that were still running.
    """

    def test_lease_defaults_to_lock_ttl(self):
        """liveness_lease_seconds 미지정 → 기존 동작 보존 (lock_ttl에서 유도)."""
        scheduler = PollingScheduler(
            storage_adapter=InMemoryStorage(),
            lock_adapter=InMemoryLock(),
            polling_interval_seconds=1,
            lock_ttl_seconds=60,
        )

        assert scheduler.liveness_lease_seconds == 60
        assert scheduler.heartbeat_interval_seconds == 20  # lease / 3

    def test_lease_is_independent_of_lock_ttl(self):
        """짧은 락 TTL이 더 이상 하트비트/복구 임계값을 끌어내리지 않음."""
        scheduler = PollingScheduler(
            storage_adapter=InMemoryStorage(),
            lock_adapter=InMemoryLock(),
            polling_interval_seconds=1,
            lock_ttl_seconds=5,  # the lock is only held across the claim
            liveness_lease_seconds=300,  # but a job may run far longer than that
        )

        assert scheduler.lock_ttl_seconds == 5
        assert scheduler.liveness_lease_seconds == 300
        assert scheduler.heartbeat_interval_seconds == 100

    def test_lease_shorter_than_two_polls_is_rejected(self):
        """폴링 2회보다 짧은 lease → 하트비트 사이에 만료되어 실행 중인 job이 회수됨."""
        with pytest.raises(ValueError, match="liveness_lease_seconds"):
            PollingScheduler(
                storage_adapter=InMemoryStorage(),
                lock_adapter=InMemoryLock(),
                polling_interval_seconds=10,
                liveness_lease_seconds=5,
            )
