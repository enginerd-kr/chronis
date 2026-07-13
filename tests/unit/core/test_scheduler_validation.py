"""Pure unit tests for PollingScheduler parameter validation."""

import pytest

from chronis.adapters.lock.memory import InMemoryLock
from chronis.adapters.storage.memory import InMemoryStorage
from chronis.core.schedulers.polling_scheduler import PollingScheduler
from chronis.core.state import JobStatus
from chronis.utils.time import utc_now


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


class TestHandlerRegistryLifecycle:
    """Handler registries are keyed by job_id and nothing used to remove from them.

    A long-lived process creating one-shot jobs with callbacks would accumulate an entry
    per job, forever.
    """

    def _scheduler(self, storage=None):
        return PollingScheduler(
            storage_adapter=storage or InMemoryStorage(),
            polling_interval_seconds=1,
        )

    def test_delete_job_drops_its_handlers(self):
        """delete_job → 해당 job의 콜백도 레지스트리에서 제거."""
        scheduler = self._scheduler()
        scheduler.register_job_function("f", lambda **kwargs: None)

        job = (
            scheduler.config(job_id="doomed")
            .every(seconds=60)
            .config(
                on_success=lambda job_id, info: None,
                on_failure=lambda job_id, err, info: None,
            )
            .run("f")
        )

        assert job.job_id in scheduler._success_handler_registry
        assert job.job_id in scheduler._failure_handler_registry

        scheduler.delete_job(job.job_id)

        assert job.job_id not in scheduler._success_handler_registry
        assert job.job_id not in scheduler._failure_handler_registry

    def test_completed_one_shot_job_drops_its_handlers(self):
        """일회성 date job 완료(삭제) → 콜백도 함께 제거."""
        import time
        from datetime import UTC, datetime, timedelta

        scheduler = self._scheduler()
        scheduler.register_job_function("f", lambda **kwargs: None)

        job = scheduler.create_date_job(
            func="f",
            job_id="one-shot",
            run_date=datetime.now(UTC) + timedelta(seconds=1),
            on_success=lambda job_id, info: None,
        )
        assert job.job_id in scheduler._success_handler_registry

        scheduler.start()
        time.sleep(3)
        scheduler.stop()

        assert scheduler.get_job("one-shot") is None  # deleted after running
        assert "one-shot" not in scheduler._success_handler_registry


class TestTimedOutJobReleasesItsQueueSlot:
    """A timed-out sync job's thread is abandoned and may never return.

    If the slot were only released when that thread finishes, the job would hold it
    forever — and since the queue rejects duplicates, its own retry could never be
    re-enqueued on this node.
    """

    def test_slot_is_released_when_the_timeout_fires(self):
        import threading
        import time

        storage = InMemoryStorage()
        scheduler = PollingScheduler(storage_adapter=storage, polling_interval_seconds=1)

        release = threading.Event()
        scheduler.register_job_function("hang", lambda **kwargs: release.wait(30))

        job = scheduler.create_interval_job(func="hang", seconds=60, timeout_seconds=1)
        storage.update_job(job.job_id, {"next_run_time": utc_now().isoformat()})

        scheduler._job_queue.add_job(job.job_id)
        scheduler._execute_queued_jobs()

        time.sleep(2.5)  # timeout fires; the worker thread is still stuck in wait()

        # The slot came back even though the job's thread has not returned
        assert scheduler._job_queue.get_status()["in_flight_jobs"] == 0
        assert scheduler._job_queue.add_job(job.job_id) is True

        release.set()  # let the abandoned thread finish so the pool can shut down
        scheduler.stop()


class TestNoSilentlyDeadJobs:
    """A job that can never run must fail loudly at creation, not sit there forever."""

    def _scheduler(self):
        scheduler = PollingScheduler(storage_adapter=InMemoryStorage(), polling_interval_seconds=1)
        scheduler.register_job_function("f", lambda **kwargs: None)
        return scheduler

    def test_past_run_date_is_rejected(self):
        """과거 run_date → 생성 시 ValueError (기존: PENDING으로 조용히 생성되어 영원히 미실행)."""
        scheduler = self._scheduler()

        with pytest.raises(ValueError, match="no future run time"):
            scheduler.create_date_job(func="f", run_date="2020-01-01T00:00:00+00:00")

    def test_future_run_date_is_accepted(self):
        scheduler = self._scheduler()

        job = scheduler.create_date_job(func="f", run_date="2040-01-01T00:00:00+00:00")

        assert job.status == JobStatus.SCHEDULED
        assert job.next_run_time is not None

    def test_resume_restores_a_missing_next_run_time(self):
        """next_run_time이 없는 job을 resume → 재계산.

        그냥 SCHEDULED로 바꾸면 폴러의 시간 필터에 영원히 걸리지 않는 유령 job이 된다.
        """
        scheduler = self._scheduler()
        scheduler.create_interval_job(func="f", job_id="ghost", seconds=60)

        scheduler.pause_job("ghost")
        scheduler.storage.update_job("ghost", {"next_run_time": None})

        scheduler.resume_job("ghost")

        resumed = scheduler.get_job("ghost")
        assert resumed.status == JobStatus.SCHEDULED
        assert resumed.next_run_time is not None  # not a ghost

    def test_resume_leaves_a_stale_next_run_time_alone(self):
        """지연된 next_run_time은 그대로 둔다 — 처리 여부는 misfire 정책의 몫."""
        scheduler = self._scheduler()
        scheduler.create_interval_job(func="f", job_id="late", seconds=60)

        stale = "2020-01-01T00:00:00.000000+00:00"
        scheduler.pause_job("late")
        scheduler.storage.update_job("late", {"next_run_time": stale})

        scheduler.resume_job("late")

        assert scheduler.storage.get_job("late")["next_run_time"] == stale


class TestTimeoutEnforceabilityWarning:
    """`timeout=300` reads as "this job stops after 300s". On a sync job it does not.

    Chronis marks it failed and retries, but Python cannot kill the thread, so the function
    runs on. Users should learn that when they set the timeout, not when threads pile up.
    """

    def _scheduler_and_warnings(self):
        scheduler = PollingScheduler(storage_adapter=InMemoryStorage(), polling_interval_seconds=1)
        warnings = []
        scheduler.logger.warning = lambda msg, **kwargs: warnings.append((msg, kwargs))
        return scheduler, warnings

    def test_sync_job_with_timeout_is_warned(self):
        scheduler, warnings = self._scheduler_and_warnings()
        scheduler.register_job_function("sync_job", lambda **kwargs: None)

        job = scheduler.every(minutes=5).config(timeout=300).run("sync_job")

        assert len(warnings) == 1
        message, context = warnings[0]
        assert "cannot stop the job" in message
        assert context["job_id"] == job.job_id
        assert context["timeout_seconds"] == 300

    def test_async_job_with_timeout_is_not_warned(self):
        """An async timeout is a genuine cancellation — nothing to warn about."""
        scheduler, warnings = self._scheduler_and_warnings()

        async def async_job(**kwargs):
            pass

        scheduler.register_job_function("async_job", async_job)

        scheduler.every(minutes=5).config(timeout=300).run("async_job")

        assert warnings == []

    def test_sync_job_without_timeout_is_not_warned(self):
        scheduler, warnings = self._scheduler_and_warnings()
        scheduler.register_job_function("sync_job", lambda **kwargs: None)

        scheduler.every(minutes=5).run("sync_job")

        assert warnings == []

    def test_unregistered_function_is_not_double_warned(self):
        """We cannot know if the process that runs it has a sync or async function.

        It already got the "not registered here" warning; a guess on top would be noise.
        """
        scheduler, warnings = self._scheduler_and_warnings()

        scheduler.every(minutes=5).config(timeout=300).run("lives_on_a_worker_pod")

        assert len(warnings) == 1
        assert "not registered" in warnings[0][0]
