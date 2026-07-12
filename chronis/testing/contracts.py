"""Executable conformance suites for Chronis adapters.

These classes ARE the adapter contract. The prose in :mod:`chronis.adapters.base` explains
the reasoning; this decides whether your adapter is compatible.

Usage — inherit, provide a factory, run pytest::

    from chronis.testing import StorageAdapterContractTests

    class TestMyStorage(StorageAdapterContractTests):
        def make_adapter(self):
            return MyStorage(connection=...)   # clean, empty instance

Each test gets a fresh adapter from ``make_adapter()``, so the factory must not hand back
state from a previous test (truncate the table, flush the namespace, use a temp dir).
"""

from __future__ import annotations

import time
from typing import Any

import pytest

from chronis.adapters.base import JobStorageAdapter, LockAdapter
from chronis.utils.time import canonical_utc, canonical_utc_now, utc_now


def make_job_data(job_id: str = "job-1", **overrides: Any) -> dict[str, Any]:
    """Build a complete job row, shaped exactly as core writes it."""
    now = canonical_utc_now()
    job: dict[str, Any] = {
        "job_id": job_id,
        "name": "Contract Job",
        "trigger_type": "interval",
        "trigger_args": {"seconds": 30},
        "timezone": "UTC",
        "func_name": "noop",
        "args": [],
        "kwargs": {},
        "status": "scheduled",
        "next_run_time": now,
        "next_run_time_local": now,
        "metadata": {},
        "created_at": now,
        "updated_at": now,
        "max_retries": 0,
        "retry_delay_seconds": 60,
        "retry_count": 0,
        "timeout_seconds": None,
        "priority": 5,
        "if_missed": "run_once",
        "misfire_threshold_seconds": 60,
        "last_run_time": None,
        "last_scheduled_time": None,
    }
    job.update(overrides)
    return job


class StorageAdapterContractTests:
    """Conformance suite every JobStorageAdapter must pass.

    Subclass it and implement :meth:`make_adapter`.
    """

    def make_adapter(self) -> JobStorageAdapter:
        """Return a clean, empty adapter instance. Override this."""
        raise NotImplementedError("Override make_adapter() to return your adapter instance")

    @pytest.fixture
    def storage(self) -> Any:
        return self.make_adapter()

    # --- CRUD -----------------------------------------------------------------

    def test_create_then_get_roundtrips(self, storage: JobStorageAdapter) -> None:
        job = make_job_data()
        storage.create_job(job)  # type: ignore[arg-type]

        stored = storage.get_job("job-1")

        assert stored is not None
        assert stored["job_id"] == "job-1"
        assert stored["status"] == "scheduled"
        assert stored["trigger_args"] == {"seconds": 30}

    def test_get_missing_job_returns_none(self, storage: JobStorageAdapter) -> None:
        assert storage.get_job("does-not-exist") is None

    def test_create_duplicate_job_id_raises(self, storage: JobStorageAdapter) -> None:
        storage.create_job(make_job_data())  # type: ignore[arg-type]

        with pytest.raises(ValueError):
            storage.create_job(make_job_data())  # type: ignore[arg-type]

    def test_update_applies_only_given_fields(self, storage: JobStorageAdapter) -> None:
        storage.create_job(make_job_data())  # type: ignore[arg-type]

        storage.update_job("job-1", {"status": "running"})
        stored = storage.get_job("job-1")

        assert stored is not None
        assert stored["status"] == "running"
        assert stored["name"] == "Contract Job"  # untouched
        assert stored["trigger_args"] == {"seconds": 30}  # untouched

    def test_update_missing_job_raises(self, storage: JobStorageAdapter) -> None:
        with pytest.raises(ValueError):
            storage.update_job("does-not-exist", {"status": "running"})

    def test_delete_job(self, storage: JobStorageAdapter) -> None:
        storage.create_job(make_job_data())  # type: ignore[arg-type]

        assert storage.delete_job("job-1") is True
        assert storage.get_job("job-1") is None
        assert storage.delete_job("job-1") is False

    # --- updated_at ownership -------------------------------------------------

    def test_update_does_not_stamp_its_own_updated_at(self, storage: JobStorageAdapter) -> None:
        """updated_at is core's liveness lease. An adapter clock must never touch it.

        If the adapter refreshes updated_at on every write, a job whose process died looks
        perpetually alive and stuck-job recovery never reclaims it.
        """
        original = canonical_utc(utc_now())
        storage.create_job(make_job_data(updated_at=original))  # type: ignore[arg-type]

        time.sleep(0.01)
        storage.update_job("job-1", {"status": "running"})  # no updated_at supplied

        stored = storage.get_job("job-1")
        assert stored is not None
        assert stored["updated_at"] == original

    def test_update_stores_supplied_updated_at_verbatim(self, storage: JobStorageAdapter) -> None:
        """The stored value must be byte-identical: CAS later compares it exactly."""
        storage.create_job(make_job_data())  # type: ignore[arg-type]
        supplied = "2030-06-01T12:34:56.123456+00:00"

        storage.update_job("job-1", {"updated_at": supplied})

        stored = storage.get_job("job-1")
        assert stored is not None
        assert stored["updated_at"] == supplied

    def test_cas_does_not_stamp_its_own_updated_at(self, storage: JobStorageAdapter) -> None:
        original = canonical_utc(utc_now())
        storage.create_job(make_job_data(updated_at=original))  # type: ignore[arg-type]

        time.sleep(0.01)
        success, updated = storage.compare_and_swap_job(
            "job-1", {"status": "scheduled"}, {"status": "running"}
        )

        assert success is True
        assert updated is not None
        assert updated["updated_at"] == original

    # --- timestamps -----------------------------------------------------------

    def test_timestamps_survive_a_roundtrip_unchanged(self, storage: JobStorageAdapter) -> None:
        """Canonical timestamps must come back byte-identical.

        Reformatting one ('Z' instead of '+00:00', a dropped microsecond field) breaks both
        the lexicographic bounds core queries with and the exact equality CAS relies on.
        """
        next_run = "2030-03-04T05:06:07.000000+00:00"
        storage.create_job(make_job_data(next_run_time=next_run))  # type: ignore[arg-type]

        stored = storage.get_job("job-1")

        assert stored is not None
        assert stored["next_run_time"] == next_run

    # --- CAS ------------------------------------------------------------------

    def test_cas_succeeds_when_expectations_match(self, storage: JobStorageAdapter) -> None:
        storage.create_job(make_job_data())  # type: ignore[arg-type]

        success, updated = storage.compare_and_swap_job(
            "job-1", {"status": "scheduled"}, {"status": "running"}
        )

        assert success is True
        assert updated is not None
        assert updated["status"] == "running"
        assert storage.get_job("job-1")["status"] == "running"  # type: ignore[index]

    def test_cas_fails_and_changes_nothing_when_expectations_do_not_match(
        self, storage: JobStorageAdapter
    ) -> None:
        storage.create_job(make_job_data())  # type: ignore[arg-type]

        success, updated = storage.compare_and_swap_job(
            "job-1", {"status": "running"}, {"status": "failed"}
        )

        assert success is False
        assert updated is None
        assert storage.get_job("job-1")["status"] == "scheduled"  # type: ignore[index]

    def test_cas_compares_arbitrary_fields_not_just_status(
        self, storage: JobStorageAdapter
    ) -> None:
        """expected_values may name ANY field — core pins next_run_time and updated_at too.

        An adapter that only honours a hardcoded subset would let two workers claim the same
        job: the second one's stale expectation would wrongly compare equal.
        """
        storage.create_job(make_job_data())  # type: ignore[arg-type]
        stored = storage.get_job("job-1")
        assert stored is not None

        # a stale next_run_time must make the swap fail
        success, _ = storage.compare_and_swap_job(
            "job-1",
            {"status": "scheduled", "next_run_time": "1999-01-01T00:00:00.000000+00:00"},
            {"status": "running"},
        )
        assert success is False
        assert storage.get_job("job-1")["status"] == "scheduled"  # type: ignore[index]

        # the actual stored value must make it succeed
        success, _ = storage.compare_and_swap_job(
            "job-1",
            {"status": "scheduled", "next_run_time": stored["next_run_time"]},
            {"status": "running"},
        )
        assert success is True

    def test_cas_pins_updated_at(self, storage: JobStorageAdapter) -> None:
        """Recovery pins the heartbeat it observed: if it moved, the job is alive."""
        storage.create_job(make_job_data(status="running"))  # type: ignore[arg-type]
        observed = storage.get_job("job-1")["updated_at"]  # type: ignore[index]

        # a heartbeat lands, so the observed value is stale
        storage.update_job("job-1", {"updated_at": canonical_utc_now()})

        success, _ = storage.compare_and_swap_job(
            "job-1",
            {"status": "running", "updated_at": observed},
            {"status": "scheduled"},
        )

        assert success is False
        assert storage.get_job("job-1")["status"] == "running"  # type: ignore[index]

    # --- query_jobs -----------------------------------------------------------

    def test_query_filters_by_status(self, storage: JobStorageAdapter) -> None:
        storage.create_job(make_job_data("a", status="scheduled"))  # type: ignore[arg-type]
        storage.create_job(make_job_data("b", status="running"))  # type: ignore[arg-type]

        result = storage.query_jobs(filters={"status": "scheduled"})

        assert [j["job_id"] for j in result] == ["a"]

    def test_query_filters_by_next_run_time_lte(self, storage: JobStorageAdapter) -> None:
        past = canonical_utc(utc_now().replace(year=2020))
        future = canonical_utc(utc_now().replace(year=2040))
        storage.create_job(make_job_data("due", next_run_time=past))  # type: ignore[arg-type]
        storage.create_job(make_job_data("later", next_run_time=future))  # type: ignore[arg-type]

        result = storage.query_jobs(filters={"next_run_time_lte": canonical_utc_now()})

        assert [j["job_id"] for j in result] == ["due"]

    def test_query_filters_by_updated_at_lte(self, storage: JobStorageAdapter) -> None:
        """The filter stuck-job recovery depends on.

        An adapter that ignores it returns every RUNNING job as orphaned, and core hands
        still-running jobs to a second worker — the same job executes twice.
        """
        stale = canonical_utc(utc_now().replace(year=2020))
        fresh = canonical_utc_now()
        storage.create_job(make_job_data("orphan", status="running", updated_at=stale))  # type: ignore[arg-type]
        storage.create_job(make_job_data("alive", status="running", updated_at=fresh))  # type: ignore[arg-type]

        cutoff = canonical_utc(utc_now().replace(year=2021))
        result = storage.query_jobs(filters={"status": "running", "updated_at_lte": cutoff})

        assert [j["job_id"] for j in result] == ["orphan"]

    def test_query_filters_by_metadata(self, storage: JobStorageAdapter) -> None:
        storage.create_job(make_job_data("acme", metadata={"tenant_id": "acme"}))  # type: ignore[arg-type]
        storage.create_job(make_job_data("other", metadata={"tenant_id": "other"}))  # type: ignore[arg-type]

        result = storage.query_jobs(filters={"metadata.tenant_id": "acme"})

        assert [j["job_id"] for j in result] == ["acme"]

    def test_query_rejects_unknown_filter(self, storage: JobStorageAdapter) -> None:
        """Silently dropping a filter returns too many jobs, and core trusts the result."""
        storage.create_job(make_job_data())  # type: ignore[arg-type]

        with pytest.raises(ValueError):
            storage.query_jobs(filters={"no_such_filter": "x"})

    def test_query_sorts_by_next_run_time_ascending(self, storage: JobStorageAdapter) -> None:
        later = canonical_utc(utc_now().replace(year=2035))
        earlier = canonical_utc(utc_now().replace(year=2030))
        storage.create_job(make_job_data("later", next_run_time=later))  # type: ignore[arg-type]
        storage.create_job(make_job_data("earlier", next_run_time=earlier))  # type: ignore[arg-type]

        result = storage.query_jobs()

        assert [j["job_id"] for j in result] == ["earlier", "later"]

    def test_query_respects_limit(self, storage: JobStorageAdapter) -> None:
        for i in range(5):
            when = canonical_utc(utc_now().replace(year=2030 + i))
            job = make_job_data(f"job-{i}", next_run_time=when)
            storage.create_job(job)  # type: ignore[arg-type]

        result = storage.query_jobs(limit=2)

        assert len(result) == 2
        assert [j["job_id"] for j in result] == ["job-0", "job-1"]  # earliest first

    # --- batch ----------------------------------------------------------------

    def test_get_jobs_batch_omits_missing_ids(self, storage: JobStorageAdapter) -> None:
        storage.create_job(make_job_data("a"))  # type: ignore[arg-type]
        storage.create_job(make_job_data("b"))  # type: ignore[arg-type]

        result = storage.get_jobs_batch(["a", "b", "ghost"])

        assert set(result) == {"a", "b"}
        assert result["a"]["job_id"] == "a"

    def test_get_jobs_batch_empty_input(self, storage: JobStorageAdapter) -> None:
        assert storage.get_jobs_batch([]) == {}


class LockAdapterContractTests:
    """Conformance suite every LockAdapter must pass.

    Chronis holds a lock only across the claim, and correctness comes from the storage CAS —
    the lock exists to keep workers from stampeding the same job. Only acquire() and
    release() are required; extend() and reset() are optional and not exercised here.

    Subclass it and implement :meth:`make_adapter`.
    """

    def make_adapter(self) -> LockAdapter:
        """Return a clean lock adapter instance. Override this."""
        raise NotImplementedError("Override make_adapter() to return your adapter instance")

    @pytest.fixture
    def lock(self) -> Any:
        return self.make_adapter()

    def test_acquire_succeeds_when_free(self, lock: LockAdapter) -> None:
        assert lock.acquire("key-1", ttl_seconds=60) is True

    def test_acquire_is_mutually_exclusive(self, lock: LockAdapter) -> None:
        """A second, different owner must not get the same lock."""
        assert lock.acquire("key-1", ttl_seconds=60, owner_id="owner-a") is True
        assert lock.acquire("key-1", ttl_seconds=60, blocking=False, owner_id="owner-b") is False

    def test_release_frees_the_lock(self, lock: LockAdapter) -> None:
        lock.acquire("key-1", ttl_seconds=60, owner_id="owner-a")

        assert lock.release("key-1", owner_id="owner-a") is True
        assert lock.acquire("key-1", ttl_seconds=60, owner_id="owner-b") is True

    def test_release_by_non_owner_is_refused(self, lock: LockAdapter) -> None:
        """Otherwise a late release from a timed-out owner frees someone else's lock."""
        lock.acquire("key-1", ttl_seconds=60, owner_id="owner-a")

        assert lock.release("key-1", owner_id="owner-b") is False
        assert lock.acquire("key-1", ttl_seconds=60, owner_id="owner-c") is False

    def test_lock_expires_after_ttl(self, lock: LockAdapter) -> None:
        """A crashed owner must not hold the lock forever."""
        lock.acquire("key-1", ttl_seconds=1, owner_id="owner-a")

        time.sleep(1.2)

        assert lock.acquire("key-1", ttl_seconds=60, owner_id="owner-b") is True

    def test_locks_are_independent_per_key(self, lock: LockAdapter) -> None:
        assert lock.acquire("key-1", ttl_seconds=60) is True
        assert lock.acquire("key-2", ttl_seconds=60) is True


__all__ = [
    "StorageAdapterContractTests",
    "LockAdapterContractTests",
    "make_job_data",
]
