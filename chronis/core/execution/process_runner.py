"""Running a job in a child process, so that its timeout can actually stop it.

A timeout on a thread is a verdict: Python cannot kill a thread, so Chronis records the
failure and the function runs on. A timeout on a child process is a stop button. Everything
the job was holding — sockets, memory, a CPU core it was burning — dies with the process.

The cost is that the child is a fresh interpreter. It does not inherit this process's state
(connection pools, caches, the registry), and it can only run functions it can import. So
this is the escape hatch for work whose end you cannot guarantee, not the default.
"""

import multiprocessing as mp
import traceback
from multiprocessing.connection import Connection
from typing import Any

from chronis.core.common.exceptions import JobTimeoutError, SchedulerError
from chronis.utils.logging import ContextLogger

#: How long to let a killed child clean up after SIGTERM before escalating to SIGKILL.
_TERMINATE_GRACE_SECONDS = 5.0


class JobProcessError(SchedulerError):
    """A job failed inside its child process.

    The original exception cannot always cross a process boundary — many exception types
    are not picklable — so its type, message and traceback are carried across as text and
    re-raised in this wrapper rather than being silently flattened to something vague.
    """

    def __init__(self, exc_type: str, message: str, child_traceback: str) -> None:
        super().__init__(f"{exc_type}: {message}")
        self.exc_type = exc_type
        self.message = message
        self.child_traceback = child_traceback


def _child_main(conn: Connection, func: Any, args: tuple, kwargs: dict) -> None:
    """Entry point inside the child: run the function, report back, exit."""
    try:
        func(*args, **kwargs)
        conn.send((True, None))
    except BaseException as e:  # noqa: BLE001 — the child reports everything, including SystemExit
        conn.send(
            (
                False,
                (type(e).__name__, str(e), traceback.format_exc()),
            )
        )
    finally:
        conn.close()


class ProcessRunner:
    """Runs a job function in a child process and enforces its timeout by killing it.

    Uses the "spawn" start method deliberately. Chronis is multi-threaded (pollers, the
    heartbeat, worker threads), and fork() in a threaded process copies locks in whatever
    state they happened to be in — a lock held by another thread at fork time stays locked
    in the child, forever. spawn costs more but is the only safe option here.
    """

    def __init__(self, logger: ContextLogger) -> None:
        self.logger = logger
        self._ctx = mp.get_context("spawn")

    def run(
        self,
        func: Any,
        args: tuple,
        kwargs: dict,
        timeout_seconds: int | None,
        job_id: str,
        job_logger: ContextLogger,
    ) -> None:
        """Run func in a child process. Blocks until it finishes, fails, or is killed.

        Raises:
            JobTimeoutError: The job outran its timeout and the child was killed.
            JobProcessError: The job raised inside the child.
            SchedulerError: The child died without reporting (crash, OOM kill, SIGKILL).
        """
        parent_conn, child_conn = self._ctx.Pipe(duplex=False)
        process = self._ctx.Process(
            target=_child_main,
            args=(child_conn, func, args, kwargs),
            daemon=True,
            name=f"chronis-job-{job_id}",
        )

        process.start()
        # The parent holds no write end, so poll()/recv() see EOF when the child exits.
        child_conn.close()

        try:
            process.join(timeout=timeout_seconds)

            if process.is_alive():
                self._kill(process, job_id, job_logger)
                raise JobTimeoutError(
                    f"Job '{job_id}' timed out after {timeout_seconds}s and its process was killed"
                )

            try:
                succeeded, failure = parent_conn.recv()
            except EOFError as e:
                # The child closed the pipe without sending anything: it died before it
                # could report. poll() cannot tell this apart from a pending message —
                # EOF also reads as "ready" — so the only reliable signal is recv() itself.
                raise SchedulerError(
                    f"Job '{job_id}' process died without reporting a result "
                    f"(exit code {process.exitcode}). It may have been killed by the OS "
                    "(out of memory), or the job called os._exit()."
                ) from e

            if not succeeded:
                exc_type, message, child_traceback = failure
                raise JobProcessError(exc_type, message, child_traceback)

        finally:
            parent_conn.close()
            if process.is_alive():  # any path out of here leaves nothing running
                self._kill(process, job_id, job_logger)
            process.close()

    def _kill(self, process: Any, job_id: str, job_logger: ContextLogger) -> None:
        """SIGTERM, then SIGKILL if the job ignores it. Returns only once it is dead."""
        process.terminate()
        process.join(timeout=_TERMINATE_GRACE_SECONDS)

        if process.is_alive():
            job_logger.warning(
                "Job process ignored SIGTERM, sending SIGKILL",
                job_id=job_id,
                pid=process.pid,
            )
            process.kill()
            process.join()


__all__ = ["ProcessRunner", "JobProcessError"]
