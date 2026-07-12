"""Abstract base classes for adapters (the ports Chronis core depends on).

Read this before writing an adapter — core correctness depends on three invariants that
are easy to violate by accident:

**1. Timestamps are canonical UTC strings.**
Every timestamp Chronis writes (``next_run_time``, ``updated_at``, ``created_at``,
``last_run_time``) is produced by :func:`chronis.utils.time.canonical_utc`: ISO-8601, UTC,
explicit ``+00:00`` offset, microsecond precision — ``2026-07-12T09:30:00.123456+00:00``.
Store them verbatim. Adapters may compare them lexicographically (that is what the
canonical form is for), but must not reformat them: a ``Z`` suffix or a dropped microsecond
field sorts wrongly against the values core writes, and due jobs silently stop being due.

**2. ``updated_at`` belongs to core. Never auto-touch it.**
Core uses ``updated_at`` as a *liveness lease*: a running job's heartbeat refreshes it, and
:meth:`query_jobs` with ``updated_at_lte`` is how core finds jobs orphaned by a crashed
process. An adapter that stamps its own clock on every write destroys that signal. Persist
exactly the value core supplies, and leave it alone when core does not supply one.

**3. Unknown filters must not be ignored.**
:meth:`query_jobs` filters are a closed, required set (see its docs). An adapter that
silently drops a filter it does not recognise returns *too many* jobs — and for
``updated_at_lte`` that means core reclaims jobs that are still running, executing them
twice. Raise on an unsupported filter rather than ignoring it.

:mod:`chronis.testing` ships an executable conformance suite covering all of the above.
Run it against your adapter; it is the definition of "compatible", not the prose here.
"""

from abc import ABC, abstractmethod
from typing import Any

from chronis.type_defs import JobStorageData, JobUpdateData


class JobStorageAdapter(ABC):
    """Job storage adapter abstract class."""

    #: Filter keys query_jobs() must support. A key prefixed "metadata." is also valid.
    SUPPORTED_FILTERS: frozenset[str] = frozenset(
        {
            "status",
            "trigger_type",
            "next_run_time_lte",
            "next_run_time_gte",
            "updated_at_lte",
        }
    )

    def _reject_unknown_filters(self, filters: dict[str, Any]) -> None:
        """Raise if query_jobs() was handed a filter this adapter would silently drop.

        Call this at the top of query_jobs(). Ignoring an unknown filter returns more jobs
        than the caller asked for, and core treats the result as filtered — see the module
        docstring for how that turns into duplicate execution.
        """
        unknown = [
            key
            for key in filters
            if key not in self.SUPPORTED_FILTERS and not key.startswith("metadata.")
        ]
        if unknown:
            raise ValueError(
                f"Unsupported query filter(s): {sorted(unknown)}. "
                f"Supported: {sorted(self.SUPPORTED_FILTERS)} or 'metadata.<key>'."
            )

    @abstractmethod
    def create_job(self, job_data: JobStorageData) -> JobStorageData:
        """
        Create a job.

        ┌──────────────────────────────────────────────────────────────┐
        │                   IMPLEMENTATION CONTRACT                     │
        ├──────────────────────────────────────────────────────────────┤
        │ WHO IMPLEMENTS: Storage adapter developer                    │
        │ WHO CALLS:      Chronis Core (BaseScheduler.create_job)      │
        │ WHEN CALLED:    When user creates a job via create_*_job()   │
        └──────────────────────────────────────────────────────────────┘

        Required fields in job_data:
            - job_id: str
            - status: str
            - next_run_time: str (ISO format, UTC)

        Optional fields:
            - metadata: dict (user-defined, for extensions like multi-tenancy)
            - Any other adapter-specific fields

        Returns:
            Created job data

        Raises:
            ValueError: If job_id already exists
        """
        pass

    @abstractmethod
    def get_job(self, job_id: str) -> JobStorageData | None:
        """
        Get a job by ID.

        ┌──────────────────────────────────────────────────────────────┐
        │                   IMPLEMENTATION CONTRACT                     │
        ├──────────────────────────────────────────────────────────────┤
        │ WHO IMPLEMENTS: Storage adapter developer                    │
        │ WHO CALLS:      Chronis Core (job lookup, user queries)      │
        │ WHEN CALLED:    When retrieving job details                  │
        └──────────────────────────────────────────────────────────────┘

        Args:
            job_id: Job ID to retrieve

        Returns:
            Job data if found, None if not found
        """
        pass

    def get_jobs_batch(self, job_ids: list[str]) -> dict[str, JobStorageData]:
        """
        Get multiple jobs by IDs in a single operation (batch optimization).

        ┌──────────────────────────────────────────────────────────────┐
        │                   IMPLEMENTATION CONTRACT                     │
        ├──────────────────────────────────────────────────────────────┤
        │ WHO IMPLEMENTS: Storage adapter developer (RECOMMENDED)      │
        │ WHO CALLS:      Chronis Core (PollingScheduler, query_jobs)  │
        │ WHEN CALLED:    Batch job execution, query result fetching   │
        │                                                              │
        │ DEFAULT IMPLEMENTATION: Sequential get_job() calls           │
        │ ⚠️  Override for performance in high-throughput scenarios   │
        └──────────────────────────────────────────────────────────────┘

        DEFAULT IMPLEMENTATION:
            This base implementation calls get_job() sequentially for each ID.
            This works but causes N network round-trips for N jobs.

            Override with optimized batch operations:
            - Redis: Use pipeline to batch HGET commands
            - PostgreSQL: Use IN clause to fetch multiple rows in one query
            - DynamoDB: Use BatchGetItem
            - MongoDB: Use $in operator

        Performance Impact:
            - Default: O(N) network calls
            - Optimized: O(1) network call
            - 20 jobs: ~20x faster with optimization

        Args:
            job_ids: List of job IDs to retrieve

        Returns:
            Dictionary mapping job_id to job data (only includes found jobs)

        Example:
            >>> jobs = storage.get_jobs_batch(["job-1", "job-2", "job-3"])
            >>> # jobs = {"job-1": {...}, "job-2": {...}}  # job-3 not found
        """
        result: dict[str, JobStorageData] = {}
        for job_id in job_ids:
            job_data = self.get_job(job_id)
            if job_data is not None:
                result[job_id] = job_data
        return result

    @abstractmethod
    def update_job(self, job_id: str, updates: JobUpdateData) -> JobStorageData:
        """
        Update a job.

        ┌──────────────────────────────────────────────────────────────┐
        │                   IMPLEMENTATION CONTRACT                     │
        ├──────────────────────────────────────────────────────────────┤
        │ WHO IMPLEMENTS: Storage adapter developer                    │
        │ WHO CALLS:      Chronis Core (state transitions, heartbeat)  │
        │ WHEN CALLED:    Status changes, retries, user updates        │
        └──────────────────────────────────────────────────────────────┘

        Apply exactly the fields given, and nothing else.

        ⚠️  Do NOT stamp your own ``updated_at``. Core supplies it (including on the
        heartbeat that keeps a running job's liveness lease fresh) and reads it back to
        decide which jobs were orphaned by a dead process. An adapter clock overwriting it
        makes every job look freshly alive — or, if the clocks disagree, makes live jobs
        look dead and get executed a second time. Store the value verbatim; if ``updates``
        has no ``updated_at``, leave the stored one unchanged.

        Args:
            job_id: Job ID to update
            updates: Dictionary of fields to update (partial; absent fields are untouched)

        Returns:
            Updated job data

        Raises:
            ValueError: If job_id not found
        """
        pass

    @abstractmethod
    def compare_and_swap_job(
        self,
        job_id: str,
        expected_values: dict[str, Any],
        updates: JobUpdateData,
    ) -> tuple[bool, JobStorageData | None]:
        """
        Atomically update a job only if current values match expected values.

        This implements the Compare-and-Swap (CAS) pattern for optimistic concurrency control.
        The operation is atomic - either all conditions match and the update succeeds,
        or the update is rejected without any changes.

        ┌──────────────────────────────────────────────────────────────┐
        │                   IMPLEMENTATION CONTRACT                     │
        ├──────────────────────────────────────────────────────────────┤
        │ WHO IMPLEMENTS: Storage adapter developer (REQUIRED)         │
        │ WHO CALLS:      Chronis Core (ExecutionCoordinator)          │
        │ WHEN CALLED:    Job execution with optimistic locking        │
        │ ATOMICITY:      MUST be atomic (single transaction/operation)│
        └──────────────────────────────────────────────────────────────┘

        Implementation examples:
            - Redis: Use WATCH/MULTI/EXEC transaction
            - PostgreSQL: Use WHERE conditions in UPDATE statement
            - DynamoDB: Use ConditionExpression in UpdateItem
            - MongoDB: Use findAndModify with query conditions
            - InMemory: Direct dict comparison (single-process only)

        ``expected_values`` may name ANY stored field — do not special-case a fixed set.
        Core currently compares ``status``, ``next_run_time`` and ``updated_at``, and will
        compare others as it evolves. Comparison is exact equality against the stored value;
        for timestamps that means byte-for-byte string equality, which is why adapters must
        store them verbatim (see the module docstring). ``updated_at`` in particular is
        compared to pin a heartbeat: if it changed since core read the job, the job is still
        alive and the swap MUST fail.

        Example:
            # Only claim the job if it is still scheduled and still due at the time we saw
            success, updated_job = storage.compare_and_swap_job(
                job_id="job-123",
                expected_values={
                    "status": "scheduled",
                    "next_run_time": "2025-01-01T00:00:00.000000+00:00",
                },
                updates={
                    "status": "running",
                    "next_run_time": "2025-01-01T01:00:00.000000+00:00",
                },
            )
            if success:
                # Job was claimed - safe to execute
            else:
                # Another instance already claimed it - skip execution

        Args:
            job_id: Job ID to update
            expected_values: Field-value pairs that must all equal the stored values.
                Any field may appear here.
            updates: Dictionary of fields to update (only applied if all expectations match)

        Returns:
            Tuple of (success, updated_job_data):
                - success: True if update succeeded, False if expectations didn't match
                - updated_job_data: Updated job data if success=True, None if success=False

        Raises:
            ValueError: If job_id not found
        """
        pass

    @abstractmethod
    def delete_job(self, job_id: str) -> bool:
        """
        Delete a job.

        ┌──────────────────────────────────────────────────────────────┐
        │                   IMPLEMENTATION CONTRACT                     │
        ├──────────────────────────────────────────────────────────────┤
        │ WHO IMPLEMENTS: Storage adapter developer                    │
        │ WHO CALLS:      Chronis Core, user via delete_job()          │
        │ WHEN CALLED:    One-time jobs after completion, user deletes │
        └──────────────────────────────────────────────────────────────┘

        Args:
            job_id: Job ID to delete

        Returns:
            True if deleted, False if not found
        """
        pass

    @abstractmethod
    def query_jobs(
        self,
        filters: dict[str, Any] | None = None,
        limit: int | None = None,
        offset: int | None = None,
    ) -> list[JobStorageData]:
        """
        Query jobs with flexible filters.

        ┌──────────────────────────────────────────────────────────────┐
        │                   IMPLEMENTATION CONTRACT                     │
        ├──────────────────────────────────────────────────────────────┤
        │ WHO IMPLEMENTS: Storage adapter developer                    │
        │ WHO CALLS:      Chronis Core (PollingScheduler)               │
        │ WHEN CALLED:    Every polling cycle to find due jobs         │
        ├──────────────────────────────────────────────────────────────┤
        │ CRITICAL: MUST return misfire fields for detection to work   │
        │  - if_missed                                                 │
        │  - misfire_threshold_seconds                                 │
        │  - last_run_time                                             │
        │  - last_scheduled_time                                       │
        └──────────────────────────────────────────────────────────────┘

        REQUIRED filters — core relies on every one of these:
            - ``status``: exact match on job status.
            - ``next_run_time_lte``: stored ``next_run_time`` <= the given canonical UTC
              string. This is how core finds due jobs.
            - ``updated_at_lte``: stored ``updated_at`` <= the given canonical UTC string.
              This is how core finds jobs orphaned by a crashed process.
            - ``metadata.<key>``: exact match on a key inside ``metadata`` (multi-tenancy).

        Timestamp filters compare canonical UTC strings, so a lexicographic comparison is
        correct and sufficient (see the module docstring).

        ⚠️  An unrecognised filter MUST raise, not be ignored. Ignoring one widens the
        result set, and core acts on the result as if it were filtered. Dropping
        ``updated_at_lte`` in particular makes stuck-job recovery see every RUNNING job as
        orphaned — it hands healthy, still-running jobs to another worker, and the same job
        executes twice. Failing loudly at startup beats duplicate execution in production.

        Args:
            filters: Dictionary of filter conditions (None = all jobs)
            limit: Maximum number of jobs to return
            offset: Number of jobs to skip (for pagination)

        Returns:
            List of jobs matching filters, sorted by next_run_time (oldest first)

        Raises:
            ValueError: If a filter key is not supported
        """
        pass

    def count_jobs(self, filters: dict[str, Any] | None = None) -> int:
        """
        Count jobs with optional filters.

        ┌──────────────────────────────────────────────────────────────┐
        │                   IMPLEMENTATION CONTRACT                     │
        ├──────────────────────────────────────────────────────────────┤
        │ WHO IMPLEMENTS: Storage adapter developer (OPTIONAL)         │
        │ WHO CALLS:      Chronis Core, user via count()               │
        │ WHEN CALLED:    Monitoring, status checks, pagination        │
        │                                                              │
        │ DEFAULT IMPLEMENTATION: Query and count                      │
        │ Override for optimization (SQL COUNT, Redis SCARD)           │
        └──────────────────────────────────────────────────────────────┘

        DEFAULT IMPLEMENTATION:
            This base implementation queries all matching jobs and returns the count.
            This is fine for:
            - Small datasets (< 10k jobs)
            - Development/testing environments
            - Storage backends without native count operations

            For better performance, override this method with optimized counting:
            - PostgreSQL: SELECT COUNT(*) FROM jobs WHERE ...
            - Redis: SCARD on status index, ZCOUNT on time index
            - DynamoDB: Query with Select='COUNT'
            - MongoDB: countDocuments()

        Args:
            filters: Dictionary of filter conditions (None = count all)

        Returns:
            Number of matching jobs
        """
        return len(self.query_jobs(filters=filters))


class LockAdapter(ABC):
    """
    Distributed lock adapter abstract class.

    **The lock is an optimization, not the safety mechanism.** Correctness comes from
    :meth:`JobStorageAdapter.compare_and_swap_job`: exactly one worker wins the atomic
    SCHEDULED→RUNNING transition, so a job cannot run twice even with no lock at all. The
    lock only stops every worker from stampeding the same job and losing the CAS race, and
    core holds it just across the claim — milliseconds — never for the job's execution.

    That means a scheduler can run with ``lock_adapter=None`` (CAS-only), and that only two
    methods are required:

    - :meth:`acquire` and :meth:`release` — required.
    - :meth:`extend` and :meth:`reset` — optional. Core never calls them; they exist for
      operational tooling. The defaults return False.
    """

    @abstractmethod
    def acquire(
        self,
        lock_key: str,
        ttl_seconds: int,
        blocking: bool = False,
        timeout: float | None = None,
        owner_id: str | None = None,
    ) -> bool:
        """
        Acquire a distributed lock.

        ┌──────────────────────────────────────────────────────────────┐
        │                   IMPLEMENTATION CONTRACT                     │
        ├──────────────────────────────────────────────────────────────┤
        │ WHO IMPLEMENTS: Lock adapter developer                       │
        │ WHO CALLS:      Chronis Core (ExecutionCoordinator)          │
        │ WHEN CALLED:    Before job execution to prevent duplicates   │
        └──────────────────────────────────────────────────────────────┘

        Implementation Requirements (ALL backends):
        - MUST generate unique owner_id if not provided (e.g., UUID)
        - MUST store owner_id with lock (for release/extend verification)
        - MUST be atomic (no race conditions between check and set)
        - MUST respect TTL (auto-expire after ttl_seconds)
        - SHOULD support blocking mode efficiently (backend-specific)

        Backend-Specific Implementations:
        - Redis: Use SET NX EX with owner_id as value
        - DynamoDB: Use ConditionalPut with OwnerId attribute
        - InMemory: Store (owner_id, expiry_time) tuple with threading.Lock

        Args:
            lock_key: Unique lock identifier (e.g., "scheduler:lock:job-id")
            ttl_seconds: Time-to-live for the lock in seconds
            blocking: If True, wait for lock to become available
            timeout: Max wait time in seconds (None = wait forever)
                     Only used when blocking=True
            owner_id: Optional owner identifier for lock tracking
                      If None, adapter must generate a unique ID (e.g., UUID)

        Returns:
            True if lock acquired, False otherwise

        Example:
            >>> lock_adapter = RedisLock(redis_client)
            >>> # Non-blocking acquire
            >>> acquired = lock_adapter.acquire("job-123", ttl_seconds=60)
            >>> # Blocking acquire with timeout
            >>> acquired = lock_adapter.acquire(
            ...     "job-123", ttl_seconds=60, blocking=True, timeout=10
            ... )
        """
        pass

    @abstractmethod
    def release(self, lock_key: str, owner_id: str | None = None) -> bool:
        """
        Release a distributed lock.

        ┌──────────────────────────────────────────────────────────────┐
        │                   IMPLEMENTATION CONTRACT                     │
        ├──────────────────────────────────────────────────────────────┤
        │ WHO IMPLEMENTS: Lock adapter developer                       │
        │ WHO CALLS:      Chronis Core (ExecutionCoordinator)          │
        │ WHEN CALLED:    After job execution completes                │
        └──────────────────────────────────────────────────────────────┘

        Implementation Requirements (ALL backends):
        - MUST verify owner_id matches before release
        - MUST be atomic (check owner + delete in single operation)
        - MUST return False if not owner (don't raise exception)
        - SHOULD signal waiting processes (if blocking mode supported)

        Backend-Specific Implementations:
        - Redis: Use Lua script (GET + DEL + LPUSH to signal key)
        - DynamoDB: Use ConditionalDelete with OwnerId check
        - InMemory: Check owner within threading.Lock, then notify Condition

        Args:
            lock_key: Unique lock identifier
            owner_id: Owner identifier (uses instance owner_id if None)
                      Must match the owner_id used in acquire()

        Returns:
            True if lock released, False if:
            - Lock doesn't exist
            - Owner mismatch (not our lock)

        Security Note:
            This prevents a common race condition where Process A's lock
            expires, Process B acquires it, then Process A releases B's lock.

        Example:
            >>> lock_adapter.acquire("job-123", ttl_seconds=60)
            >>> try:
            ...     # Do work
            ...     pass
            ... finally:
            ...     lock_adapter.release("job-123")
        """
        pass

    def extend(
        self,
        lock_key: str,
        ttl_seconds: int,
        owner_id: str | None = None,
    ) -> bool:
        """
        Extend lock TTL. OPTIONAL — core never calls this.

        ┌──────────────────────────────────────────────────────────────┐
        │                   IMPLEMENTATION CONTRACT                     │
        ├──────────────────────────────────────────────────────────────┤
        │ WHO IMPLEMENTS: Lock adapter developer (OPTIONAL)            │
        │ WHO CALLS:      User/operational code only                   │
        │ WHEN CALLED:    Never by core — it holds locks for ms, and   │
        │                 job liveness is tracked via updated_at       │
        │                 heartbeats, not lock TTL                     │
        │                                                              │
        │ DEFAULT IMPLEMENTATION: returns False (not supported)        │
        └──────────────────────────────────────────────────────────────┘

        Implementation Requirements (ALL backends):
        - MUST verify owner_id matches before extending
        - MUST be atomic (check owner + extend TTL)
        - MUST return False if not owner

        Backend-Specific Implementations:
        - Redis: Use Lua script (GET + EXPIRE)
        - DynamoDB: Use ConditionalUpdate with OwnerId check
        - InMemory: Check owner within threading.Lock, update expiry

        Args:
            lock_key: Unique lock identifier
            ttl_seconds: New TTL duration in seconds (not additive)
            owner_id: Owner identifier (uses instance owner_id if None)

        Returns:
            True if extended, False if:
            - Lock doesn't exist
            - Owner mismatch (not our lock)

        Use Case:
            Operational tooling that holds a lock across work of its own. Core does not:
            it releases the claim lock as soon as the job is handed to a worker, and a
            long-running job stays protected by its updated_at heartbeat instead.

        Example:
            >>> lock_adapter.acquire("job-123", ttl_seconds=60)
            >>> # After 30 seconds of work...
            >>> lock_adapter.extend("job-123", ttl_seconds=60)  # Extend by 60s
            >>> # Continue working...
            >>> lock_adapter.release("job-123")
        """
        return False

    def reset(self, lock_key: str) -> bool:
        """
        Forcibly delete lock (crash recovery). OPTIONAL — core never calls this.

        ┌──────────────────────────────────────────────────────────────┐
        │                   IMPLEMENTATION CONTRACT                     │
        ├──────────────────────────────────────────────────────────────┤
        │ WHO IMPLEMENTS: Lock adapter developer (OPTIONAL)            │
        │ WHO CALLS:      Admin/maintenance tools only                 │
        │ WHEN CALLED:    Cleanup of orphaned locks after crashes      │
        │                                                              │
        │ DEFAULT IMPLEMENTATION: returns False (not supported)        │
        └──────────────────────────────────────────────────────────────┘

        Implementation Requirements:
        - MUST delete lock without ownership verification
        - SHOULD be used with extreme caution (bypasses safety)

        ⚠️ WARNING: This bypasses ownership checks!
        Use only for:
        - Cleaning up orphaned locks after process crashes
        - Administrative maintenance
        - Testing/development

        Args:
            lock_key: Unique lock identifier

        Returns:
            True if deleted, False if lock didn't exist

        Example:
            >>> # After application crash, cleanup orphaned locks
            >>> lock_adapter.reset("job-123")
        """
        return False
