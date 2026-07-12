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
