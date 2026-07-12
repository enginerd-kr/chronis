"""Unit tests for WorkerPool — capacity accounting that survives abandoned threads."""

import threading
import time

from chronis.core.execution.worker_pool import WorkerPool


class TestReserve:
    def test_reserve_yields_slots_up_to_max_workers(self):
        pool = WorkerPool(max_workers=2)

        assert pool.reserve() is not None
        assert pool.reserve() is not None
        assert pool.reserve() is None  # saturated

    def test_stats_track_usage(self):
        pool = WorkerPool(max_workers=3)
        pool.reserve()

        assert pool.stats() == {
            "max_workers": 3,
            "in_use": 1,
            "available": 2,
            "abandoned_threads": 0,
        }

    def test_reserve_returns_none_after_shutdown(self):
        pool = WorkerPool(max_workers=2)
        pool.shutdown(wait=False)

        assert pool.reserve() is None


class TestRelease:
    def test_release_returns_capacity(self):
        pool = WorkerPool(max_workers=1)
        slot = pool.reserve()
        assert pool.reserve() is None

        slot.release()

        assert pool.reserve() is not None

    def test_release_is_idempotent(self):
        """A thread abandoned by a timeout may return later and release a second time.

        If that gave the capacity back twice, the pool would slowly inflate past
        max_workers and stop bounding anything.
        """
        pool = WorkerPool(max_workers=2)
        slot = pool.reserve()

        slot.release()
        slot.release()
        slot.release()

        assert pool.stats()["in_use"] == 0
        assert pool.reserve() is not None
        assert pool.reserve() is not None
        assert pool.reserve() is None  # still capped at 2, not inflated


class TestAbandon:
    def test_abandon_returns_capacity_but_counts_the_thread(self):
        pool = WorkerPool(max_workers=1)
        slot = pool.reserve()

        slot.abandon()

        assert pool.stats()["abandoned_threads"] == 1
        assert pool.reserve() is not None  # capacity came back

    def test_abandon_is_idempotent(self):
        pool = WorkerPool(max_workers=2)
        slot = pool.reserve()

        slot.abandon()
        slot.abandon()

        assert pool.stats()["abandoned_threads"] == 1
        assert pool.stats()["in_use"] == 0

    def test_release_after_abandon_does_not_double_count(self):
        """The abandoned thread finishes eventually and releases its slot on the way out."""
        pool = WorkerPool(max_workers=2)
        slot = pool.reserve()

        slot.abandon()
        slot.release()  # the late-returning thread

        assert pool.stats()["in_use"] == 0
        assert pool.stats()["abandoned_threads"] == 1


class TestRun:
    def test_run_releases_the_slot_when_the_thread_returns(self):
        pool = WorkerPool(max_workers=1)
        slot = pool.reserve()
        done = threading.Event()

        slot.run(done.set, name="job")
        done.wait(2)
        time.sleep(0.05)  # let the thread unwind

        assert pool.stats()["in_use"] == 0

    def test_run_releases_the_slot_even_when_the_job_raises(self):
        pool = WorkerPool(max_workers=1)
        slot = pool.reserve()

        def boom():
            raise RuntimeError("job exploded")

        slot.run(boom, name="job")
        time.sleep(0.1)

        assert pool.stats()["in_use"] == 0
        assert pool.reserve() is not None


class TestShutdown:
    def test_shutdown_waits_for_live_threads(self):
        pool = WorkerPool(max_workers=2)
        finished = []

        slot = pool.reserve()
        slot.run(lambda: (time.sleep(0.2), finished.append(1)), name="slow")

        assert pool.shutdown(wait=True, timeout=5) is True
        assert finished == [1]

    def test_shutdown_does_not_wait_for_abandoned_threads(self):
        """Joining a thread we gave up on would hang shutdown for as long as the job hangs."""
        pool = WorkerPool(max_workers=2)
        hang = threading.Event()

        slot = pool.reserve()
        slot.run(lambda: hang.wait(30), name="zombie")
        time.sleep(0.05)
        slot.abandon()

        started = time.time()
        all_done = pool.shutdown(wait=True, timeout=5)
        elapsed = time.time() - started

        assert elapsed < 1.0  # did not wait on the zombie
        assert all_done is True
        hang.set()
