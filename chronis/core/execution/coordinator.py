"""Job execution coordination service."""

import asyncio
import threading
from collections.abc import Callable, Generator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import timedelta
from typing import Any

from tenacity import retry, stop_after_attempt, wait_random_exponential

from chronis.adapters.base import JobStorageAdapter, LockAdapter
from chronis.core.common.exceptions import FunctionNotRegisteredError, JobTimeoutError
from chronis.core.defaults import (
    DEFAULT_ISOLATION,
    DEFAULT_MAX_RETRIES,
    DEFAULT_RETRY_DELAY_SECONDS,
    MAX_RETRY_BACKOFF_SECONDS,
)
from chronis.core.execution.callbacks import OnFailureCallback, OnSuccessCallback
from chronis.core.execution.job_executor import JobExecutor
from chronis.core.execution.process_runner import ProcessRunner
from chronis.core.execution.worker_pool import Slot, WorkerPool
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


@dataclass(frozen=True)
class ClaimedJob:
    """A job this worker won the CAS for.

    Everything past the claim — execute, succeed, fail, retry — used to re-derive its fields
    from a raw dict, repeating a fallback default at each call site, and passed the scheduled
    time it consumed by stuffing an ``_original_scheduled_time`` key into that same dict.
    Parsing once here keeps the storage row a storage row.
    """

    data: dict[str, Any]
    #: The next_run_time this claim consumed; recorded as last_scheduled_time on success.
    original_scheduled_time: str | None

    @property
    def job_id(self) -> str:
        return str(self.data["job_id"])

    @property
    def func_name(self) -> str:
        return str(self.data.get("func_name", ""))

    @property
    def trigger_type(self) -> str:
        return str(self.data["trigger_type"])

    @property
    def timezone(self) -> str:
        return str(self.data.get("timezone", "UTC"))

    @property
    def timeout_seconds(self) -> int | None:
        return self.data.get("timeout_seconds")

    @property
    def isolation(self) -> str:
        """ "thread" (default) or "process" — where the job function runs."""
        return str(self.data.get("isolation", DEFAULT_ISOLATION))

    @property
    def retry_count(self) -> int:
        return int(self.data.get("retry_count", 0))

    @property
    def max_retries(self) -> int:
        return int(self.data.get("max_retries", DEFAULT_MAX_RETRIES))

    @property
    def retry_delay_seconds(self) -> int:
        return int(self.data.get("retry_delay_seconds", DEFAULT_RETRY_DELAY_SECONDS))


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
        workers: WorkerPool,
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
        self.workers = workers
        self.function_registry = function_registry
        self.failure_handler_registry = failure_handler_registry
        self.success_handler_registry = success_handler_registry
        self.global_on_failure = global_on_failure
        self.global_on_success = global_on_success
        self.logger = logger
        self.lock_ttl_seconds = lock_ttl_seconds
        self.verbose = verbose

        self._job_executor = JobExecutor(function_registry, logger)
        self._process_runner = ProcessRunner(logger)

        self._running_job_ids: set[str] = set()
        self._running_lock = threading.Lock()

    def try_execute(self, job_data: dict[str, Any], on_complete: Callable[[str], None]) -> bool:
        """
        Try to execute a job: reserve capacity, claim it, run it.

        Capacity is reserved *before* the job is claimed. Claiming a job we have no room to
        run would strand it in RUNNING until its liveness lease expired; leaving it
        SCHEDULED lets the next poll — or a node with spare capacity — take it instead.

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

        slot = self.workers.reserve()
        if slot is None:
            return False

        started = False
        try:
            with self._acquire_lock_context(lock_key) as lock_acquired:
                if not lock_acquired:
                    return False

                try:
                    claimed = self._try_claim_job_with_cas(job_id, job_data)

                    if claimed is None:
                        return False

                    self._track_running(job_id)
                    try:
                        self._trigger_execution(claimed, job_logger, on_complete, slot)
                    except Exception:
                        self._untrack_running(job_id)
                        raise
                    started = True
                    return True

                except Exception as e:
                    job_logger.error("Job execution failed", error=str(e), exc_info=True)
                    return False
        finally:
            # Every path that did not hand the slot to a running job gives it straight back.
            if not started:
                slot.release()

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
        claimed: ClaimedJob,
        job_logger: ContextLogger,
        on_complete: Callable[[str], None],
        slot: Slot,
    ) -> None:
        """
        Start the job on its slot, rolling the job back if it cannot be started at all.

        Three routes, all holding the same kind of slot so ``max_workers`` bounds them
        together:

        - **async** — on the shared event loop. Its timeout is a real cancellation.
        - **process** (``isolation="process"``) — in a child process, on a worker thread that
          simply waits for it. Its timeout is a kill, and because we are the ones doing the
          killing, that waiting thread is always released. No timer, no abandonment.
        - **thread** (the default) — on a worker thread, with a ``threading.Timer`` for the
          timeout. This is the one that cannot be stopped: Python has no safe way to kill a
          thread, so the timeout marks the job failed and abandons the thread. Everything the
          job was holding is handed back at that moment rather than when the thread eventually
          returns (it may never): its slot, its place in the queue, and its heartbeat. Waiting
          for the thread instead would let a handful of hung jobs consume every slot and stop
          the node executing anything at all.
        """
        job_id = claimed.job_id
        func_name = claimed.func_name
        timeout_seconds = claimed.timeout_seconds

        def _finish() -> None:
            self._untrack_running(job_id)
            on_complete(job_id)

        timer: threading.Timer | None = None

        try:
            if self._job_executor.is_async(func_name):
                loop = self._job_executor.ensure_async_loop()
                future = asyncio.run_coroutine_threadsafe(
                    self._execute_async(claimed, job_logger), loop
                )

                def _on_async_done(_future: Any) -> None:
                    slot.release()
                    _finish()

                future.add_done_callback(_on_async_done)
            elif claimed.isolation == "process":
                # No timer and no outcome gate: the child is killed on expiry, so the waiting
                # thread always returns and there is only ever one outcome to record.
                def _run_isolated() -> None:
                    try:
                        self._execute_in_process(claimed, job_logger)
                        self._handle_job_success(claimed, job_logger)
                    except Exception as e:
                        self._handle_job_failure(claimed, e, job_logger)
                    finally:
                        _finish()

                slot.run(_run_isolated, name=f"chronis-wait-{job_id}")
            else:
                gate = _OutcomeGate() if timeout_seconds else None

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

                        # Give back the capacity now. The thread is written off; its slot,
                        # queue place and heartbeat must not be. abandon() and _finish() are
                        # idempotent, so the thread returning later is harmless.
                        slot.abandon()
                        _finish()
                        self._handle_job_failure(
                            claimed,
                            JobTimeoutError(f"Job '{job_id}' timed out after {timeout_seconds}s"),
                            job_logger,
                        )

                    timer = threading.Timer(timeout_seconds, _on_timeout)
                    timer.daemon = True
                    timer.start()

                armed_timer = timer

                def _run() -> None:
                    try:
                        self._execute_in_background(claimed, job_logger, gate)
                    finally:
                        if armed_timer is not None:
                            armed_timer.cancel()
                        _finish()

                # Slot.run releases the slot when the thread returns — including a thread
                # that was abandoned and came back later, where release() is a no-op.
                slot.run(_run, name=f"chronis-job-{job_id}")

        except Exception as submit_error:
            if timer is not None:
                timer.cancel()  # the job never started; don't let its timeout fire

            job_logger.warning(
                "Could not start job, rolling back to SCHEDULED",
                error=str(submit_error),
                error_type=type(submit_error).__name__,
            )
            self._rollback_unstarted_claim(claimed, job_logger)
            raise submit_error

    def _rollback_unstarted_claim(self, claimed: ClaimedJob, job_logger: ContextLogger) -> None:
        """Undo a claim for a job that never actually started.

        The claim already moved next_run_time on to the *next* occurrence, so restoring only
        the status would quietly drop the run we were about to perform: the job sits in
        SCHEDULED with a future run time, invisible to both the poller and misfire detection,
        and simply misses this firing. Put the scheduled time back so the job is still due
        and the next poll picks it up.
        """
        updates: JobUpdateData = {
            "status": JobStatus.SCHEDULED.value,
            "updated_at": canonical_utc_now(),
        }
        if claimed.original_scheduled_time:
            updates["next_run_time"] = claimed.original_scheduled_time

        try:
            self.storage.update_job(claimed.job_id, updates)
        except Exception as rollback_error:
            job_logger.error(
                "Failed to rollback job after it could not be started",
                error=str(rollback_error),
            )

    def _execute_in_process(self, claimed: ClaimedJob, job_logger: ContextLogger) -> None:
        """Run an isolated job in a child process and block until it is done or killed.

        The function is resolved here, in the parent, and handed to the child — which
        unpickles it by import path. That is why an isolated job must be a module-level
        function: a lambda or a closure has no import path to unpickle from. create_job()
        rejects those up front rather than letting every run fail.
        """
        func = self.function_registry.get(claimed.func_name)
        if not func:
            raise FunctionNotRegisteredError(
                f"Function '{claimed.func_name}' is not registered. "
                "Call scheduler.register_job_function(name, func) before creating jobs."
            )

        self._process_runner.run(
            func=func,
            args=tuple(claimed.data.get("args", [])),
            kwargs=claimed.data.get("kwargs", {}),
            timeout_seconds=claimed.timeout_seconds,
            job_id=claimed.job_id,
            job_logger=job_logger,
        )

    def _execute_in_background(
        self,
        claimed: ClaimedJob,
        job_logger: ContextLogger,
        gate: _OutcomeGate | None = None,
    ) -> None:
        """Execute sync job in background thread.

        Args:
            gate: Present when the job has a timeout. The outcome must be claimed before
                  it is applied, so the Timer and this thread cannot both write one.
        """
        try:
            self._job_executor.execute_sync(claimed.data, job_logger)
            if gate and not gate.claim():
                return  # Timer already claimed the outcome
            self._handle_job_success(claimed, job_logger)
        except Exception as e:
            if gate and not gate.claim():
                return  # Timer already claimed the outcome
            self._handle_job_failure(claimed, e, job_logger)

    async def _execute_async(self, claimed: ClaimedJob, job_logger: ContextLogger) -> None:
        """Execute async job on the shared event loop."""
        loop = asyncio.get_running_loop()
        try:
            await self._job_executor.execute_async(claimed.data, job_logger)
            # Run sync I/O (storage updates, callbacks) off the event loop
            await loop.run_in_executor(None, self._handle_job_success, claimed, job_logger)
        except Exception as e:
            await loop.run_in_executor(None, self._handle_job_failure, claimed, e, job_logger)

    def shutdown_async(self, wait: bool = True) -> bool:
        """Shut down the shared async event loop.

        Returns:
            True if all in-flight async jobs finished; False if the drain timed out.
        """
        return self._job_executor.shutdown_async(wait)

    def _handle_job_success(self, claimed: ClaimedJob, job_logger: ContextLogger) -> None:
        """Handle successful job execution (shared by sync and async paths)."""
        job_id = claimed.job_id
        now = utc_now()
        try:
            next_status = JobInfo.determine_next_status_after_execution(
                trigger_type=claimed.trigger_type, execution_succeeded=True
            )

            if next_status is None:
                self.storage.delete_job(job_id)
                self._forget_job_handlers(job_id)
            else:
                updates: JobUpdateData = {
                    "status": next_status.value,
                    "updated_at": canonical_utc(now),
                }

                if claimed.retry_count > 0:
                    updates["retry_count"] = 0

                if claimed.original_scheduled_time:
                    updates["last_scheduled_time"] = claimed.original_scheduled_time
                    updates["last_run_time"] = canonical_utc(now)

                self.storage.update_job(job_id, updates)

            self._invoke_success_callback(job_id, claimed.data)
        except Exception as e:
            job_logger.error(
                "Failed during post-execution success handling",
                error=str(e),
                job_id=job_id,
                exc_info=True,
            )

    def _handle_job_failure(
        self,
        claimed: ClaimedJob,
        error: Exception,
        job_logger: ContextLogger,
    ) -> None:
        """Handle failed job execution (shared by sync and async paths)."""
        job_id = claimed.job_id
        job_logger.error("Execution failed", error=str(error), exc_info=True)

        try:
            if claimed.retry_count < claimed.max_retries:
                self._schedule_retry(claimed, claimed.retry_count + 1, job_logger)
            else:
                self._update_job_status(job_id, JobStatus.FAILED)
                self._invoke_failure_callback(job_id, error, claimed.data)
        except Exception as e:
            job_logger.error(
                "Failed during post-execution failure handling",
                error=str(e),
                job_id=job_id,
                exc_info=True,
            )

    def _try_claim_job_with_cas(self, job_id: str, job_data: dict[str, Any]) -> ClaimedJob | None:
        """
        Try to claim a job for execution using Compare-and-Swap (CAS) pattern.

        This method atomically transitions a job from SCHEDULED to RUNNING only if:
        1. The job status is still SCHEDULED
        2. The next_run_time hasn't been updated by another instance

        Args:
            job_id: Job ID to claim
            job_data: Job data from queue (may be stale)

        Returns:
            The claimed job, or None if another worker got there first.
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
                return None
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
                return ClaimedJob(data=dict(updated_job), original_scheduled_time=queue_next_run)
            return None
        except Exception:
            return None

    def _forget_job_handlers(self, job_id: str) -> None:
        """Drop a deleted job's callbacks.

        The registries are keyed by job_id and nothing else removes from them, so a
        long-lived process creating one-shot jobs with callbacks would accumulate an entry
        per job forever.
        """
        self.failure_handler_registry.pop(job_id, None)
        self.success_handler_registry.pop(job_id, None)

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
        self, claimed: ClaimedJob, next_retry_count: int, job_logger: ContextLogger
    ) -> None:
        """
        Schedule job retry with exponential backoff.

        Backoff formula: delay = base_delay * (2 ^ (retry_count - 1)), capped at 3600s.
        """
        job_id = claimed.job_id
        base_delay = claimed.retry_delay_seconds
        timezone = claimed.timezone
        now = utc_now()

        # Exponential backoff: 60s, 120s, 240s, 480s, 960s, 1800s, 3600s (cap)
        delay_seconds = min(base_delay * (2 ** (next_retry_count - 1)), MAX_RETRY_BACKOFF_SECONDS)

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

            job_logger.warning(
                "Retry scheduled",
                attempt=next_retry_count,
                max_retries=claimed.max_retries,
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
