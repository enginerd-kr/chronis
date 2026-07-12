"""Job execution coordination service."""

import asyncio
import threading
from collections.abc import Callable, Generator
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import timedelta
from typing import Any

from tenacity import retry, stop_after_attempt, wait_random_exponential

from chronis.adapters.base import JobStorageAdapter, LockAdapter
from chronis.core.common.exceptions import JobTimeoutError
from chronis.core.execution.callbacks import OnFailureCallback, OnSuccessCallback
from chronis.core.execution.job_executor import JobExecutor
from chronis.core.jobs.definition import JobInfo
from chronis.core.schedulers.next_run_calculator import NextRunTimeCalculator
from chronis.core.state import JobStatus
from chronis.core.state.enums import TriggerType
from chronis.type_defs import JobUpdateData
from chronis.utils.logging import ContextLogger
from chronis.utils.time import (
    canonical_utc,
    canonical_utc_now,
    get_timezone,
    parse_iso_datetime,
    utc_now,
)


class _OutcomeGate:
    """One-shot gate ensuring a single execution yields exactly one outcome.

    A sync job with a timeout has two racing deciders: the worker thread (success or
    failure) and the timeout Timer. Both must call claim() first; only the winner
    applies its outcome.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._claimed = False

    def claim(self) -> bool:
        """Claim the right to decide this execution's outcome. True for the first caller only."""
        with self._lock:
            if self._claimed:
                return False
            self._claimed = True
            return True


class ExecutionCoordinator:
    """
    Coordinates job execution with concurrency control and distributed locking.

    Manages the job lifecycle: CAS claiming, lock management, status transitions,
    retry scheduling, and callback invocation. Delegates actual function execution
    to JobExecutor.

    The storage CAS is what makes execution exclusive — exactly one worker wins the
    SCHEDULED→RUNNING swap. The lock is optional (``lock=None``) and only spares the losers
    the wasted round-trip.
    """

    def __init__(
        self,
        storage: JobStorageAdapter,
        lock: LockAdapter | None,
        executor: ThreadPoolExecutor,
        function_registry: dict[str, Callable],
        failure_handler_registry: dict[str, OnFailureCallback],
        success_handler_registry: dict[str, OnSuccessCallback],
        global_on_failure: OnFailureCallback | None,
        global_on_success: OnSuccessCallback | None,
        logger: ContextLogger,
        lock_ttl_seconds: int = 300,
        verbose: bool = False,
    ) -> None:
        self.storage = storage
        self.lock = lock
        self.executor = executor
        self.function_registry = function_registry
        self.failure_handler_registry = failure_handler_registry
        self.success_handler_registry = success_handler_registry
        self.global_on_failure = global_on_failure
        self.global_on_success = global_on_success
        self.logger = logger
        self.lock_ttl_seconds = lock_ttl_seconds
        self.verbose = verbose

        self._job_executor = JobExecutor(function_registry, logger)

        self._running_job_ids: set[str] = set()
        self._running_lock = threading.Lock()

    def try_execute(self, job_data: dict[str, Any], on_complete: Callable[[str], None]) -> bool:
        """
        Try to execute a job with distributed lock.

        Args:
            job_data: Job data from storage
            on_complete: Callback when execution completes (receives job_id)

        Returns:
            True if execution started, False if skipped
        """
        job_id = job_data["job_id"]
        job_name = job_data.get("name", job_id)
        lock_key = job_id

        job_logger = self.logger.with_context(job_id=job_id, job_name=job_name)

        with self._acquire_lock_context(lock_key) as lock_acquired:
            if not lock_acquired:
                return False

            try:
                success, updated_job = self._try_claim_job_with_cas(job_id, job_data)

                if not success or updated_job is None:
                    return False

                self._track_running(job_id)
                try:
                    self._trigger_execution(updated_job, job_logger, on_complete)
                except Exception:
                    self._untrack_running(job_id)
                    raise
                return True

            except Exception as e:
                job_logger.error("Job execution failed", error=str(e), exc_info=True)
                return False

    def _track_running(self, job_id: str) -> None:
        """Mark a job as executing on this node so heartbeat() keeps it alive."""
        with self._running_lock:
            self._running_job_ids.add(job_id)

    def _untrack_running(self, job_id: str) -> None:
        """Stop heartbeating a job that is no longer executing on this node."""
        with self._running_lock:
            self._running_job_ids.discard(job_id)

    def heartbeat(self) -> None:
        """Refresh updated_at for every job currently executing on this node.

        Stuck-job recovery treats a stale updated_at as "the process that claimed this
        job died". Without a heartbeat, any job that simply runs for a long time looks
        dead and gets handed to another worker while it is still running.
        """
        with self._running_lock:
            job_ids = list(self._running_job_ids)

        if not job_ids:
            return

        now = canonical_utc_now()
        for job_id in job_ids:
            try:
                self.storage.update_job(job_id, {"updated_at": now})
            except Exception as e:
                self.logger.debug("Heartbeat failed", job_id=job_id, error=str(e))

    @contextmanager
    def _acquire_lock_context(self, lock_key: str) -> Generator[bool, None, None]:
        """Hold the claim lock across one CAS attempt.

        With no lock adapter configured, this yields True and the CAS alone decides the
        winner — the lock never provided the exclusion, it only kept losers from racing.

        Adapter errors are contained here: a failed acquire yields False rather than
        propagating, so a lock backend hiccup cannot abort the caller's whole batch.
        """
        if self.lock is None:
            yield True
            return

        lock_acquired = False
        try:
            lock_acquired = self.lock.acquire(lock_key, self.lock_ttl_seconds, blocking=False)
        except Exception as e:
            self.logger.warning("Lock acquisition failed", lock_key=lock_key, error=str(e))
            lock_acquired = False

        try:
            yield lock_acquired
        finally:
            if lock_acquired:
                self._try_release_lock(lock_key)

    def _trigger_execution(
        self,
        job_data: dict[str, Any],
        job_logger: ContextLogger,
        on_complete: Callable[[str], None],
    ) -> None:
        """
        Trigger job execution with automatic rollback on failure.

        Routes async functions to the shared event loop and sync functions
        to the thread pool executor. For sync jobs with timeout_seconds,
        a threading.Timer marks the job as failed on timeout without creating
        zombie threads.
        """
        job_id = job_data["job_id"]
        func_name = job_data.get("func_name", "")
        timeout_seconds = job_data.get("timeout_seconds")

        def _on_done(_future: Any) -> None:
            self._untrack_running(job_id)
            on_complete(job_id)

        try:
            if self._job_executor.is_async(func_name):
                loop = self._job_executor.ensure_async_loop()
                future = asyncio.run_coroutine_threadsafe(
                    self._execute_async(job_data, job_logger), loop
                )
                future.add_done_callback(_on_done)
            else:
                gate = _OutcomeGate() if timeout_seconds else None

                future = self.executor.submit(
                    self._execute_in_background, job_data, job_logger, gate
                )
                future.add_done_callback(_on_done)

                if timeout_seconds and gate is not None:
                    timeout_gate = gate

                    def _on_timeout() -> None:
                        # The worker may have already finished and claimed the outcome
                        # while post-execution handling was still in flight.
                        if not timeout_gate.claim():
                            return

                        job_logger.error(
                            "Job timed out",
                            timeout_seconds=timeout_seconds,
                        )
                        self._handle_job_failure(
                            job_data,
                            JobTimeoutError(f"Job '{job_id}' timed out after {timeout_seconds}s"),
                            job_logger,
                        )

                    timer = threading.Timer(timeout_seconds, _on_timeout)
                    timer.daemon = True
                    timer.start()

                    # Cancel timer when the future completes normally
                    future.add_done_callback(lambda f: timer.cancel())

        except Exception as submit_error:
            job_logger.warning(
                "Executor submit failed, rolling back to SCHEDULED",
                error=str(submit_error),
                error_type=type(submit_error).__name__,
            )
            try:
                self._update_job_status(job_id, JobStatus.SCHEDULED)
            except Exception as rollback_error:
                job_logger.error(
                    "Failed to rollback job status after submit failure",
                    error=str(rollback_error),
                )
            raise submit_error

    def _execute_in_background(
        self,
        job_data: dict[str, Any],
        job_logger: ContextLogger,
        gate: _OutcomeGate | None = None,
    ) -> None:
        """Execute sync job in background thread.

        Args:
            gate: Present when the job has a timeout. The outcome must be claimed before
                  it is applied, so the Timer and this thread cannot both write one.
        """
        try:
            self._job_executor.execute_sync(job_data, job_logger)
            if gate and not gate.claim():
                return  # Timer already claimed the outcome
            self._handle_job_success(job_data, job_logger)
        except Exception as e:
            if gate and not gate.claim():
                return  # Timer already claimed the outcome
            self._handle_job_failure(job_data, e, job_logger)

    async def _execute_async(self, job_data: dict[str, Any], job_logger: ContextLogger) -> None:
        """Execute async job on the shared event loop."""
        loop = asyncio.get_running_loop()
        try:
            await self._job_executor.execute_async(job_data, job_logger)
            # Run sync I/O (storage updates, callbacks) off the event loop
            await loop.run_in_executor(None, self._handle_job_success, job_data, job_logger)
        except Exception as e:
            await loop.run_in_executor(None, self._handle_job_failure, job_data, e, job_logger)

    def shutdown_async(self, wait: bool = True) -> None:
        """Shut down the shared async event loop."""
        self._job_executor.shutdown_async(wait)

    def _handle_job_success(self, job_data: dict[str, Any], job_logger: ContextLogger) -> None:
        """Handle successful job execution (shared by sync and async paths)."""
        job_id = job_data["job_id"]
        now = utc_now()
        try:
            next_status = JobInfo.determine_next_status_after_execution(
                trigger_type=job_data["trigger_type"], execution_succeeded=True
            )

            if next_status is None:
                self.storage.delete_job(job_id)
            else:
                updates: JobUpdateData = {
                    "status": next_status.value,
                    "updated_at": canonical_utc(now),
                }

                if job_data.get("retry_count", 0) > 0:
                    updates["retry_count"] = 0

                original_scheduled_time = job_data.get("_original_scheduled_time")
                if original_scheduled_time:
                    updates["last_scheduled_time"] = original_scheduled_time
                    updates["last_run_time"] = canonical_utc(now)

                self.storage.update_job(job_id, updates)

            self._invoke_success_callback(job_id, job_data)
        except Exception as e:
            job_logger.error(
                "Failed during post-execution success handling",
                error=str(e),
                job_id=job_id,
                exc_info=True,
            )

    def _handle_job_failure(
        self,
        job_data: dict[str, Any],
        error: Exception,
        job_logger: ContextLogger,
    ) -> None:
        """Handle failed job execution (shared by sync and async paths)."""
        job_id = job_data["job_id"]
        job_logger.error("Execution failed", error=str(error), exc_info=True)

        try:
            retry_count = job_data.get("retry_count", 0)
            max_retries = job_data.get("max_retries", 0)

            if retry_count < max_retries:
                self._schedule_retry(job_data, retry_count + 1, job_logger)
            else:
                self._update_job_status(job_id, JobStatus.FAILED)
                self._invoke_failure_callback(job_id, error, job_data)
        except Exception as e:
            job_logger.error(
                "Failed during post-execution failure handling",
                error=str(e),
                job_id=job_id,
                exc_info=True,
            )

    def _try_claim_job_with_cas(
        self, job_id: str, job_data: dict[str, Any]
    ) -> tuple[bool, dict[str, Any] | None]:
        """
        Try to claim a job for execution using Compare-and-Swap (CAS) pattern.

        This method atomically transitions a job from SCHEDULED to RUNNING only if:
        1. The job status is still SCHEDULED
        2. The next_run_time hasn't been updated by another instance

        Args:
            job_id: Job ID to claim
            job_data: Job data from queue (may be stale)

        Returns:
            Tuple of (success, updated_job_data)
        """
        trigger_type = job_data["trigger_type"]
        current_time = utc_now()

        expected_values = {
            "status": JobStatus.SCHEDULED.value,
        }

        queue_next_run = job_data.get("next_run_time")
        if queue_next_run:
            # Compare instants, not strings. The CAS below still pins the stored string
            # verbatim, but "is this job due?" must not depend on timestamp formatting.
            if parse_iso_datetime(queue_next_run) > current_time:
                return (False, None)
            expected_values["next_run_time"] = queue_next_run

        updates: JobUpdateData = {
            "status": JobStatus.RUNNING.value,
            "updated_at": canonical_utc(current_time),
        }

        if trigger_type != TriggerType.DATE.value:
            trigger_args = job_data["trigger_args"]
            timezone = job_data.get("timezone", "UTC")

            scheduled_time = job_data.get("next_run_time")
            base_time = None
            if scheduled_time:
                base_time = parse_iso_datetime(scheduled_time)

            utc_time, local_time = NextRunTimeCalculator.calculate_with_local_time(
                trigger_type, trigger_args, timezone, current_time=base_time
            )

            # run_all policy keeps incremental time for catch-up execution
            if utc_time and utc_time <= utc_now() and job_data.get("if_missed") != "run_all":
                utc_time, local_time = NextRunTimeCalculator.calculate_with_local_time(
                    trigger_type, trigger_args, timezone
                )

            if utc_time:
                updates["next_run_time"] = canonical_utc(utc_time)
                if local_time:
                    updates["next_run_time_local"] = local_time.isoformat()

        try:
            success, updated_job = self.storage.compare_and_swap_job(
                job_id, expected_values, updates
            )
            if success and updated_job:
                result = dict(updated_job)
                result["_original_scheduled_time"] = queue_next_run
                return (True, result)
            return (False, None)
        except Exception:
            return (False, None)

    def _update_job_status(self, job_id: str, status: JobStatus) -> None:
        """Update job status in storage."""
        self.storage.update_job(
            job_id,
            {
                "status": status.value,
                "updated_at": canonical_utc_now(),
            },
        )

    def _invoke_success_callback(self, job_id: str, job_data: dict[str, Any]) -> None:
        """Invoke job-specific and global success handlers."""
        handler = self.success_handler_registry.get(job_id)
        if not handler and not self.global_on_success:
            return

        job_info = JobInfo.from_dict(job_data)
        self._safe_invoke(handler, "Job-specific success", job_id, job_id, job_info)
        self._safe_invoke(self.global_on_success, "Global success", job_id, job_id, job_info)

    def _invoke_failure_callback(
        self, job_id: str, error: Exception, job_data: dict[str, Any]
    ) -> None:
        """Invoke job-specific and global failure handlers."""
        handler = self.failure_handler_registry.get(job_id)
        if not handler and not self.global_on_failure:
            return

        job_info = JobInfo.from_dict(job_data)
        self._safe_invoke(handler, "Job-specific failure", job_id, job_id, error, job_info)
        self._safe_invoke(self.global_on_failure, "Global failure", job_id, job_id, error, job_info)

    def _safe_invoke(self, handler: Any, label: str, job_id: str, *args: Any) -> None:
        """Invoke a callback handler with error logging."""
        if not handler:
            return
        try:
            handler(*args)
        except Exception as e:
            self.logger.error(
                f"{label} handler raised exception",
                error=str(e),
                job_id=job_id,
                exc_info=True,
            )

    def _schedule_retry(
        self, job_data: dict[str, Any], next_retry_count: int, job_logger: ContextLogger
    ) -> None:
        """
        Schedule job retry with exponential backoff.

        Backoff formula: delay = base_delay * (2 ^ (retry_count - 1)), capped at 3600s.
        """
        job_id = job_data["job_id"]
        base_delay = job_data.get("retry_delay_seconds", 60)
        timezone = job_data.get("timezone", "UTC")
        now = utc_now()

        # Exponential backoff: 60s, 120s, 240s, 480s, 960s, 1800s, 3600s (cap)
        delay_seconds = min(base_delay * (2 ** (next_retry_count - 1)), 3600)

        next_run_time = now + timedelta(seconds=delay_seconds)
        tz = get_timezone(timezone)
        next_run_time_local = next_run_time.astimezone(tz)

        try:
            self.storage.update_job(
                job_id,
                {
                    "retry_count": next_retry_count,
                    "next_run_time": canonical_utc(next_run_time),
                    "next_run_time_local": next_run_time_local.isoformat(),
                    "status": JobStatus.SCHEDULED.value,
                    "updated_at": canonical_utc(now),
                },
            )

            max_retries = job_data.get("max_retries", 0)
            job_logger.warning(
                "Retry scheduled",
                attempt=next_retry_count,
                max_retries=max_retries,
                delay_seconds=delay_seconds,
            )
        except Exception as e:
            job_logger.error("Failed to schedule retry", error=str(e))

    @retry(
        stop=stop_after_attempt(3),
        wait=wait_random_exponential(multiplier=0.1, min=0.1, max=1),
        reraise=True,
    )
    def _release_lock_with_retry(self, lock_key: str) -> None:
        """Release lock with automatic retry and jitter."""
        if self.lock is not None:
            self.lock.release(lock_key)

    def _try_release_lock(self, lock_key: str) -> None:
        """Try to release lock, swallowing any error.

        With reraise=True tenacity re-raises the original exception, not RetryError,
        so this must catch broadly. Release failure is non-critical: the lock expires
        via TTL. Letting it escape would abort the caller's remaining batch.
        """
        try:
            self._release_lock_with_retry(lock_key)
        except Exception as e:
            self.logger.warning("Failed to release lock", lock_key=lock_key, error=str(e))
