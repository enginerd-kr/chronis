"""isolation="process": the only setting under which a timeout actually stops the job."""

import threading
import time

import pytest

from chronis import InMemoryStorage, PollingScheduler
from chronis.core.state import JobStatus
from chronis.utils.time import utc_now
from tests.support import isolated_jobs


def _scheduler(**overrides):
    defaults = {
        "storage_adapter": InMemoryStorage(),
        "polling_interval_seconds": 1,
        "max_workers": 4,
    }
    defaults.update(overrides)
    return PollingScheduler(**defaults)


def _run_now(scheduler, job):
    scheduler.storage.update_job(job.job_id, {"next_run_time": utc_now().isoformat()})
    scheduler._job_queue.add_job(job.job_id)
    scheduler._execute_queued_jobs()


@pytest.mark.integration
class TestIsolatedJobsAreActuallyKilled:
    """A thread cannot be killed, so a thread timeout is only a verdict. A process can."""

    def test_hung_job_is_killed_and_leaves_nothing_behind(self):
        scheduler = _scheduler()
        scheduler.register_job_function("hanging", isolated_jobs.hanging_job)

        job = scheduler.create_interval_job(
            func="hanging", seconds=300, timeout_seconds=2, isolation="process"
        )
        threads_before = threading.active_count()

        _run_now(scheduler, job)
        time.sleep(4)

        assert scheduler.get_job(job.job_id).status == JobStatus.FAILED
        # The whole point: no zombie thread, no lost capacity.
        assert scheduler.get_worker_status()["abandoned_threads"] == 0
        assert scheduler.get_worker_status()["in_use"] == 0
        assert threading.active_count() == threads_before

        scheduler.stop()

    def test_cpu_spinning_job_is_killed_too(self):
        """The case a thread cannot survive: a spinner holds the GIL and starves everything."""
        scheduler = _scheduler()
        scheduler.register_job_function("spinning", isolated_jobs.spinning_job)

        job = scheduler.create_interval_job(
            func="spinning", seconds=300, timeout_seconds=2, isolation="process"
        )

        _run_now(scheduler, job)
        time.sleep(4)

        assert scheduler.get_job(job.job_id).status == JobStatus.FAILED
        assert scheduler.get_worker_status()["abandoned_threads"] == 0

        scheduler.stop()

    def test_a_thread_job_leaks_where_an_isolated_one_does_not(self):
        """The contrast, stated as a test: same hung function, both isolation modes."""
        scheduler = _scheduler()
        scheduler.register_job_function("hanging", isolated_jobs.hanging_job)

        threaded = scheduler.create_interval_job(
            func="hanging", job_id="threaded", seconds=300, timeout_seconds=2
        )
        _run_now(scheduler, threaded)
        time.sleep(4)

        assert scheduler.get_worker_status()["abandoned_threads"] == 1  # thread: leaked

        isolated = scheduler.create_interval_job(
            func="hanging",
            job_id="isolated",
            seconds=300,
            timeout_seconds=2,
            isolation="process",
        )
        _run_now(scheduler, isolated)
        time.sleep(4)

        assert scheduler.get_worker_status()["abandoned_threads"] == 1  # process: still 1

        scheduler.stop()


@pytest.mark.integration
class TestIsolatedJobOutcomes:
    """An isolated job reports back across the process boundary like any other."""

    def test_successful_job_is_rescheduled(self):
        scheduler = _scheduler()
        scheduler.register_job_function("quick", isolated_jobs.quick_job)
        succeeded = []
        scheduler.on_success = lambda job_id, info: succeeded.append(job_id)
        scheduler._execution_coordinator.global_on_success = scheduler.on_success

        job = scheduler.create_interval_job(
            func="quick", seconds=300, timeout_seconds=10, isolation="process"
        )
        _run_now(scheduler, job)
        time.sleep(3)

        assert scheduler.get_job(job.job_id).status == JobStatus.SCHEDULED
        assert succeeded == [job.job_id]

        scheduler.stop()

    def test_arguments_cross_the_process_boundary(self):
        scheduler = _scheduler()
        scheduler.register_job_function("echo", isolated_jobs.echo_job)

        # echo_job raises unless it receives value="hello"
        job = scheduler.create_interval_job(
            func="echo",
            seconds=300,
            timeout_seconds=10,
            isolation="process",
            kwargs={"value": "hello"},
        )
        _run_now(scheduler, job)
        time.sleep(3)

        assert scheduler.get_job(job.job_id).status == JobStatus.SCHEDULED

        scheduler.stop()

    def test_exception_in_the_child_becomes_a_job_failure(self):
        scheduler = _scheduler()
        scheduler.register_job_function("exploding", isolated_jobs.exploding_job)
        failures = []
        scheduler._execution_coordinator.global_on_failure = (
            lambda job_id, err, info: failures.append(err)
        )

        job = scheduler.create_interval_job(
            func="exploding", seconds=300, timeout_seconds=10, isolation="process"
        )
        _run_now(scheduler, job)
        time.sleep(3)

        assert scheduler.get_job(job.job_id).status == JobStatus.FAILED
        assert len(failures) == 1
        # The original type and message survive as text, plus the child's traceback.
        assert failures[0].exc_type == "ValueError"
        assert "partner API returned 400" in failures[0].message
        assert "exploding_job" in failures[0].child_traceback

        scheduler.stop()

    def test_child_that_dies_without_reporting_is_a_failure_not_a_hang(self):
        scheduler = _scheduler()
        scheduler.register_job_function("suicidal", isolated_jobs.suicidal_job)

        job = scheduler.create_interval_job(
            func="suicidal", seconds=300, timeout_seconds=10, isolation="process"
        )
        _run_now(scheduler, job)
        time.sleep(3)

        assert scheduler.get_job(job.job_id).status == JobStatus.FAILED
        assert scheduler.get_worker_status()["in_use"] == 0  # capacity came back

        scheduler.stop()


@pytest.mark.integration
class TestIsolationIsRejectedWhenItCannotWork:
    """Fail at creation, not on every single run."""

    def test_lambda_cannot_be_isolated(self):
        scheduler = _scheduler()
        scheduler.register_job_function("lam", lambda **kwargs: None)

        with pytest.raises(ValueError, match="cannot be sent to a child process"):
            scheduler.create_interval_job(func="lam", seconds=300, isolation="process")

        scheduler.stop()

    def test_locally_defined_function_cannot_be_isolated(self):
        scheduler = _scheduler()

        def defined_in_a_test(**kwargs):
            pass

        scheduler.register_job_function("local", defined_in_a_test)

        with pytest.raises(ValueError, match="module-level function"):
            scheduler.create_interval_job(func="local", seconds=300, isolation="process")

        scheduler.stop()

    def test_async_job_cannot_be_isolated(self):
        """Async already has a real timeout — isolation exists to give sync jobs one."""
        scheduler = _scheduler()
        scheduler.register_job_function("async_job", isolated_jobs.async_job)

        with pytest.raises(ValueError, match="async"):
            scheduler.create_interval_job(func="async_job", seconds=300, isolation="process")

        scheduler.stop()

    def test_unknown_function_is_not_rejected(self):
        """A worker pod may have it even though this producer does not."""
        scheduler = _scheduler()

        job = scheduler.create_interval_job(
            func="lives.on.a.worker", seconds=300, isolation="process"
        )

        assert job.isolation == "process"

        scheduler.stop()


@pytest.mark.integration
class TestIsolationSilencesTheTimeoutWarning:
    """The warning says a sync timeout cannot stop the job. With isolation it can."""

    def test_isolated_job_with_timeout_is_not_warned(self):
        scheduler = _scheduler()
        scheduler.register_job_function("quick", isolated_jobs.quick_job)
        warnings = []
        scheduler.logger.warning = lambda msg, **kwargs: warnings.append(msg)

        scheduler.create_interval_job(
            func="quick", seconds=300, timeout_seconds=300, isolation="process"
        )

        assert warnings == []

        scheduler.stop()

    def test_thread_job_with_timeout_is_still_warned_and_points_at_isolation(self):
        scheduler = _scheduler()
        scheduler.register_job_function("quick", isolated_jobs.quick_job)
        warnings = []
        scheduler.logger.warning = lambda msg, **kwargs: warnings.append(msg)

        scheduler.create_interval_job(func="quick", seconds=300, timeout_seconds=300)

        assert len(warnings) == 1
        assert "isolation='process'" in warnings[0]

        scheduler.stop()
