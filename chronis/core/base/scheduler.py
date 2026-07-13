"""Base scheduler abstract class."""

import inspect
import pickle
import threading
from abc import ABC, abstractmethod
from collections.abc import Callable
from typing import Any

from chronis.adapters.base import JobStorageAdapter, LockAdapter
from chronis.core.common.exceptions import (
    InvalidJobStateError,
    JobAlreadyExistsError,
    JobNotFoundError,
)
from chronis.core.execution.callbacks import OnFailureCallback, OnSuccessCallback
from chronis.core.execution.coordinator import ExecutionCoordinator
from chronis.core.execution.worker_pool import WorkerPool
from chronis.core.jobs.definition import JobDefinition, JobInfo
from chronis.core.schedulers.next_run_calculator import NextRunTimeCalculator
from chronis.core.state import JobStatus
from chronis.core.state.enums import TriggerType
from chronis.utils.logging import ContextLogger, _default_logger
from chronis.utils.time import canonical_utc, canonical_utc_now


class BaseScheduler(ABC):
    """
    Abstract base class for all scheduler implementations.

    Provides:
    1. Common job CRUD operations
    2. Job execution coordination
    3. Callback management
    4. Graceful shutdown

    Subclasses must implement:
    - start(): Start the scheduler
    - stop(): Stop the scheduler
    """

    DEFAULT_MAX_WORKERS = 20

    def __init__(
        self,
        storage_adapter: JobStorageAdapter,
        lock_adapter: LockAdapter | None = None,
        max_workers: int | None = None,
        lock_ttl_seconds: int = 300,
        verbose: bool = False,
        logger: ContextLogger | None = None,
        on_failure: OnFailureCallback | None = None,
        on_success: OnSuccessCallback | None = None,
    ) -> None:
        """
        Initialize base scheduler.

        Args:
            storage_adapter: Job storage adapter (required)
            lock_adapter: Distributed lock adapter (optional; the storage CAS, not the
                lock, is what keeps execution exclusive)
            max_workers: Maximum number of worker threads (default: 20)
            lock_ttl_seconds: Lock TTL (seconds)
            verbose: Enable verbose logging (default: False)
            logger: Custom logger (uses default if None)
            on_failure: Global failure handler for all jobs (optional)
            on_success: Global success handler for all jobs (optional)
        """
        self.storage = storage_adapter
        self.lock = lock_adapter
        self.max_workers = max_workers or self.DEFAULT_MAX_WORKERS
        self.lock_ttl_seconds = lock_ttl_seconds
        self.verbose = verbose
        self.on_failure = on_failure
        self.on_success = on_success

        self._running = False
        self._executor_shutdown = False

        self._job_registry: dict[str, Callable] = {}
        self._failure_handler_registry: dict[str, OnFailureCallback] = {}
        self._success_handler_registry: dict[str, OnSuccessCallback] = {}
        self._registry_lock = threading.RLock()

        base_logger = (
            logger.logger if isinstance(logger, ContextLogger) else (logger or _default_logger)
        )
        self.logger = ContextLogger(base_logger, {"component": self.__class__.__name__})

        self._init_execution_coordinator()

    def _init_execution_coordinator(self) -> None:
        """Build a fresh worker pool and coordinator.

        Called again on restart: a pool that has been shut down stops accepting work, so
        start() must rebuild it. The registries are shared by reference, so registered
        functions and handlers survive.
        """
        self._workers = WorkerPool(max_workers=self.max_workers, logger=self.logger)
        self._executor_shutdown = False

        self._execution_coordinator = ExecutionCoordinator(
            storage=self.storage,
            lock=self.lock,
            workers=self._workers,
            function_registry=self._job_registry,
            failure_handler_registry=self._failure_handler_registry,
            success_handler_registry=self._success_handler_registry,
            global_on_failure=self.on_failure,
            global_on_success=self.on_success,
            logger=self.logger,
            lock_ttl_seconds=self.lock_ttl_seconds,
            verbose=self.verbose,
        )

    @abstractmethod
    def start(self) -> None:
        """
        Start scheduler (implementation-specific).

        Subclasses must implement this to start their scheduling mechanism:
        - PollingScheduler: Start periodic polling
        - EventScheduler: Start event listener
        """
        pass

    @abstractmethod
    def stop(self) -> dict[str, Any]:
        """
        Stop scheduler gracefully (implementation-specific).

        Returns:
            Dictionary with shutdown status
        """
        pass

    def is_running(self) -> bool:
        """Check if scheduler is running."""
        return self._running

    def register_job_function(self, name: str, func: Callable) -> None:
        """
        Register job function (thread-safe).

        Args:
            name: Function name (e.g., "my_module.my_job")
            func: Function object
        """
        with self._registry_lock:
            self._job_registry[name] = func

    def create_job(self, job: JobDefinition) -> JobInfo:
        """
        Create new job.

        ⚠️  Per-job callbacks (``on_success`` / ``on_failure``) are held in this process's
        memory, keyed by job_id. If another process ends up running the job — the normal
        arrangement when an API pod creates jobs and worker pods execute them — the
        callbacks registered here will not fire there. Use the scheduler-wide ``on_success``
        / ``on_failure`` handlers on the executing process for that.

        Args:
            job: Job definition

        Returns:
            Created job info

        Raises:
            JobAlreadyExistsError: Job already exists
            ValueError: The trigger yields no future run time (e.g. a past one-time date)
        """
        if job.on_failure:
            with self._registry_lock:
                self._failure_handler_registry[job.job_id] = job.on_failure

        if job.on_success:
            with self._registry_lock:
                self._success_handler_registry[job.job_id] = job.on_success

        self._ensure_function_registered(job)
        self._validate_process_isolation(job)
        self._warn_if_timeout_is_not_enforceable(job)

        job_data = job.to_dict()
        try:
            result = self.storage.create_job(job_data)  # type: ignore[arg-type]
            return JobInfo.from_dict(result)  # type: ignore[arg-type]
        except ValueError as e:
            raise JobAlreadyExistsError(str(e)) from e

    def _validate_process_isolation(self, job: JobDefinition) -> None:
        """Reject isolated jobs that could never run, at creation rather than every run.

        An isolated job is handed to a child process, which unpickles the function by its
        import path. A lambda or a closure has no import path, so it cannot cross — and the
        job would fail on every single run with a pickling error deep in the machinery.
        Better to say so now.

        Raises:
            ValueError: The function cannot cross a process boundary, or the job is async.
        """
        if job.isolation != "process":
            return

        with self._registry_lock:
            func = self._job_registry.get(job.func_name)

        if func is None:
            return  # not ours to run; the process that has it will validate its own copy

        if inspect.iscoroutinefunction(func):
            raise ValueError(
                f"Job '{job.job_id}' is async and cannot use isolation='process'. Async jobs "
                "already get a real timeout: asyncio.wait_for genuinely cancels them, which "
                "is what process isolation exists to provide for sync jobs."
            )

        try:
            pickle.dumps(func)
        except Exception as e:
            raise ValueError(
                f"Job '{job.job_id}' cannot use isolation='process': the function "
                f"'{job.func_name}' cannot be sent to a child process ({e}). The child "
                "resolves it by import path, so it must be a module-level function — "
                "lambdas, closures and locally-defined functions have no import path to "
                "resolve. Move it to module level, or drop isolation='process'."
            ) from e

    def _warn_if_timeout_is_not_enforceable(self, job: JobDefinition) -> None:
        """Warn when a timeout will be recorded but cannot actually be enforced.

        A timeout on a *sync* job is a verdict, not a stop button: Python cannot kill a
        thread, so when it expires Chronis marks the job failed, fires on_failure and
        schedules the retry — while the function keeps running, holding whatever it holds.
        Users reasonably read ``timeout=300`` as "this job stops after 300s", so say plainly
        that it does not.

        Silent for the two cases where the timeout is real: async jobs (asyncio.wait_for
        cancels them) and isolated jobs (the child process is killed).
        """
        if not job.timeout_seconds or job.isolation == "process":
            return

        with self._registry_lock:
            func = self._job_registry.get(job.func_name)

        # Unknown here: _ensure_function_registered already warned, and we cannot tell
        # whether the process that runs it has a sync or an async function.
        if func is None or inspect.iscoroutinefunction(func):
            return

        self.logger.warning(
            "timeout_seconds is set on a sync job, where it cannot stop the job. On expiry "
            "Chronis marks the job failed and retries it, but Python cannot kill the thread, "
            "so the function keeps running (see get_worker_status()['abandoned_threads']). "
            "To make the timeout real: give the blocking call its own timeout (e.g. "
            "requests.get(..., timeout=...)), pass isolation='process' so the job runs in a "
            "child process that can be killed, or write it as an async function, where the "
            "timeout is a genuine cancellation.",
            job_id=job.job_id,
            func_name=job.func_name,
            timeout_seconds=job.timeout_seconds,
        )

    def _ensure_function_registered(self, job: JobDefinition) -> None:
        """Register the job's callable, and warn when a job function is unknown here.

        Jobs are executed by looking `func_name` up in the registry, so a callable is
        registered under its import path — otherwise it would never resolve and the job
        would fail on every run.

        An unknown name is only a warning, not an error: creating a job in one process
        (e.g. an API pod) and executing it in another (a worker pod) is a supported setup,
        and the creating process legitimately may not have the function.
        """
        func_name = job.func_name

        if not isinstance(job.func, str):
            self.register_job_function(func_name, job.func)
            return

        with self._registry_lock:
            is_registered = func_name in self._job_registry

        if not is_registered:
            self.logger.warning(
                "Job function is not registered in this process. It must be registered "
                "wherever the job runs, or execution will fail.",
                job_id=job.job_id,
                func_name=func_name,
            )

    def get_job(self, job_id: str) -> JobInfo | None:
        """
        Get job by ID.

        Args:
            job_id: Job ID

        Returns:
            Job info or None if not found
        """
        job_data = self.storage.get_job(job_id)
        return JobInfo.from_dict(job_data) if job_data else None  # type: ignore[arg-type]

    def query_jobs(
        self, filters: dict[str, Any] | None = None, limit: int | None = None
    ) -> list[JobInfo]:
        """
        Query jobs with flexible filters.

        Args:
            filters: Dictionary of filter conditions (None = get all jobs)
            limit: Maximum number of jobs to return

        Returns:
            List of jobs matching filters
        """
        jobs_data = self.storage.query_jobs(filters=filters, limit=limit)
        return [JobInfo.from_dict(job_data) for job_data in jobs_data]  # type: ignore[arg-type]

    def update_job(
        self,
        job_id: str,
        name: str | None = None,
        trigger_type: TriggerType | None = None,
        trigger_args: dict[str, Any] | None = None,
        status: JobStatus | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> JobInfo:
        """
        Update job.

        Args:
            job_id: Job ID
            name: New name (optional)
            trigger_type: New trigger type (optional)
            trigger_args: New trigger parameters (optional)
            status: Job status (optional)
            metadata: Metadata (optional)

        Returns:
            Updated job info

        Raises:
            JobNotFoundError: Job not found
        """
        updates_dict: dict[str, Any] = {
            k: v
            for k, v in {
                "name": name,
                "trigger_type": trigger_type.value if trigger_type else None,
                "trigger_args": trigger_args,
                "status": status.value if status else None,
                "metadata": metadata,
            }.items()
            if v is not None
        }

        if not updates_dict:
            current = self.get_job(job_id)
            if not current:
                raise JobNotFoundError(f"Job {job_id} not found")
            return current

        updates_dict["updated_at"] = canonical_utc_now()

        try:
            result = self.storage.update_job(job_id, updates_dict)  # type: ignore[arg-type]
            return JobInfo.from_dict(result)  # type: ignore[arg-type]
        except ValueError as e:
            raise JobNotFoundError(str(e)) from e

    def delete_job(self, job_id: str) -> bool:
        """
        Delete job.

        Its callbacks are dropped too — the handler registries are keyed by job_id and
        nothing else removes from them, so they would otherwise grow forever.

        Args:
            job_id: Job ID

        Returns:
            Deletion success
        """
        deleted = self.storage.delete_job(job_id)
        if deleted:
            with self._registry_lock:
                self._failure_handler_registry.pop(job_id, None)
                self._success_handler_registry.pop(job_id, None)
        return deleted

    def pause_job(self, job_id: str) -> bool:
        """
        Pause a scheduled job.

        Args:
            job_id: Job ID to pause

        Returns:
            True if job was paused

        Raises:
            JobNotFoundError: Job not found
            InvalidJobStateError: Job not in pausable state
        """
        return self._transition_job_state(
            job_id,
            allowed=(JobStatus.SCHEDULED, JobStatus.PENDING),
            new_status=JobStatus.PAUSED,
            action="paused",
        )

    def resume_job(self, job_id: str) -> bool:
        """
        Resume a paused job.

        A job with no next_run_time cannot simply be flipped to SCHEDULED: the poller
        selects on next_run_time, so the job would sit in SCHEDULED and never run. Its run
        time is recomputed from the trigger instead.

        A *stale* next_run_time is left alone on purpose — deciding what to do about a run
        time that has passed is the misfire policy's job (if_missed), not resume's.

        Args:
            job_id: Job ID to resume

        Returns:
            True if job was resumed

        Raises:
            JobNotFoundError: Job not found
            InvalidJobStateError: Job not paused, or it has no future run time to resume to
        """
        job = self.get_job(job_id)
        if job and job.status == JobStatus.PAUSED and job.next_run_time is None:
            self._restore_next_run_time(job)

        return self._transition_job_state(
            job_id,
            allowed=(JobStatus.PAUSED,),
            new_status=JobStatus.SCHEDULED,
            action="resumed",
        )

    def _restore_next_run_time(self, job: JobInfo) -> None:
        """Recompute a run time for a job that has none, before it is resumed."""
        utc_time, local_time = NextRunTimeCalculator.calculate_with_local_time(
            job.trigger_type, job.trigger_args, job.timezone
        )

        if utc_time is None:
            raise InvalidJobStateError(
                f"Cannot resume job '{job.job_id}': it has no run time, and its "
                f"{job.trigger_type} trigger yields no future one. A one-time job whose "
                "moment has passed cannot be resumed — create a new job instead."
            )

        self.storage.update_job(
            job.job_id,
            {
                "next_run_time": canonical_utc(utc_time),
                "next_run_time_local": local_time.isoformat() if local_time else None,
                "updated_at": canonical_utc_now(),
            },
        )

    def _transition_job_state(
        self,
        job_id: str,
        allowed: tuple[JobStatus, ...],
        new_status: JobStatus,
        action: str,
    ) -> bool:
        """Validate and apply a job state transition using CAS for atomicity."""
        job = self.get_job(job_id)
        if not job:
            raise JobNotFoundError(
                f"Job '{job_id}' not found. It may have been deleted or never existed. "
                "Use scheduler.query_jobs() to see available jobs."
            )

        now_str = canonical_utc_now()
        for expected_status in allowed:
            try:
                success, _ = self.storage.compare_and_swap_job(
                    job_id,
                    expected_values={"status": expected_status.value},
                    updates={"status": new_status.value, "updated_at": now_str},
                )
                if success:
                    if self.verbose:
                        self.logger.info(f"Job {action}", job_id=job_id)
                    return True
            except ValueError:
                raise JobNotFoundError(
                    f"Job '{job_id}' not found. It may have been deleted or never existed. "
                    "Use scheduler.query_jobs() to see available jobs."
                ) from None

        current_job = self.get_job(job_id)
        current_status = current_job.status.value if current_job else "unknown"
        allowed_str = " or ".join(s.value.upper() for s in allowed)
        raise InvalidJobStateError(
            f"Cannot {action.rstrip('d')} job '{job_id}' in {current_status} state. "
            f"Only {allowed_str} jobs can be {action}."
        )
