"""Bounded execution capacity for jobs, counted in permits rather than threads."""

import threading
from collections.abc import Callable
from typing import Any

from chronis.utils.logging import ContextLogger


class Slot:
    """One unit of the pool's capacity, held by exactly one job execution.

    Released when the job finishes — or abandoned, if the job timed out and its thread had
    to be left behind. Both are idempotent: an abandoned thread that does eventually return
    will try to release the slot a second time, and must not hand back capacity twice.
    """

    def __init__(self, pool: "WorkerPool") -> None:
        self._pool = pool
        self._lock = threading.Lock()
        self._settled = False
        self._thread: threading.Thread | None = None

    def run(self, func: Callable[[], Any], *, name: str) -> None:
        """Run func on a daemon thread, releasing this slot when it returns."""

        def _body() -> None:
            try:
                func()
            finally:
                self.release()

        thread = threading.Thread(target=_body, daemon=True, name=name)
        self._thread = thread
        self._pool._register(thread)
        thread.start()

    def release(self) -> None:
        """Hand this unit of capacity back. Safe to call more than once."""
        if self._settle():
            self._pool._release()

    def abandon(self) -> None:
        """Hand the capacity back, but count the thread as leaked.

        Used when a job times out: Python cannot kill the thread running it, so the thread
        is left to finish on its own — possibly never. The *capacity* must come back anyway,
        or enough timeouts would leave the scheduler unable to run anything at all.

        The thread also stops being something shutdown waits for. Joining a thread we have
        given up on would hang shutdown for exactly as long as the job hangs.
        """
        if self._settle():
            if self._thread is not None:
                self._pool._forget(self._thread)
            self._pool._release(abandoned=True)

    def _settle(self) -> bool:
        """Claim the right to settle this slot. True for the first caller only."""
        with self._lock:
            if self._settled:
                return False
            self._settled = True
            return True


class WorkerPool:
    """Caps how many jobs run at once — sync and async alike.

    A ThreadPoolExecutor cannot do this job. A job killed by a timeout keeps its worker
    thread forever (Python has no safe way to stop a thread) and the pool has no way to
    replace that worker, so ``max_workers`` hung jobs permanently starve the node: it stops
    executing anything, silently. And async jobs never touched the pool at all, so
    ``max_workers`` never bounded them.

    So capacity is counted in *permits*, not threads. A job takes one permit whether it runs
    on a thread or on the event loop, and a timed-out job returns its permit immediately
    even though its thread lives on. The stranded threads are counted and reported, so the
    leak is visible instead of presenting as a mysterious stall.
    """

    def __init__(self, max_workers: int, logger: ContextLogger | None = None) -> None:
        self.max_workers = max_workers
        self.logger = logger

        self._permits = threading.BoundedSemaphore(max_workers)
        self._lock = threading.Lock()
        self._in_use = 0
        self._abandoned = 0
        self._threads: list[threading.Thread] = []
        self._shutdown = False

    def reserve(self) -> Slot | None:
        """Take one unit of capacity, or None if the pool is full.

        A caller that gets None must not claim the job: leaving it SCHEDULED lets the next
        poll — or another node with spare capacity — pick it up.
        """
        if self._shutdown:
            return None

        if not self._permits.acquire(blocking=False):
            return None

        with self._lock:
            self._in_use += 1

        return Slot(self)

    def stats(self) -> dict[str, int]:
        """Capacity accounting, including threads stranded by timeouts."""
        with self._lock:
            in_use = self._in_use
            abandoned = self._abandoned

        return {
            "max_workers": self.max_workers,
            "in_use": in_use,
            "available": self.max_workers - in_use,
            "abandoned_threads": abandoned,
        }

    def shutdown(self, wait: bool = True, timeout: float = 30.0) -> bool:
        """Stop accepting work and wait for live jobs to finish.

        Threads abandoned by a timeout are not waited on — that is the whole point of
        abandoning them, and joining one would hang shutdown for as long as the job hangs.

        Returns:
            True if every live thread finished within the timeout.
        """
        self._shutdown = True

        if not wait:
            return False

        with self._lock:
            threads = list(self._threads)

        deadline_all_done = True
        for thread in threads:
            thread.join(timeout=timeout)
            if thread.is_alive():
                deadline_all_done = False

        return deadline_all_done

    def _register(self, thread: threading.Thread) -> None:
        with self._lock:
            self._threads = [t for t in self._threads if t.is_alive()]
            self._threads.append(thread)

    def _forget(self, thread: threading.Thread) -> None:
        """Stop waiting on a thread we have abandoned."""
        with self._lock:
            self._threads = [t for t in self._threads if t is not thread]

    def _release(self, abandoned: bool = False) -> None:
        with self._lock:
            self._in_use -= 1
            if abandoned:
                self._abandoned += 1
                abandoned_total = self._abandoned
            else:
                abandoned_total = 0

        self._permits.release()

        if abandoned and self.logger:
            self.logger.warning(
                "Abandoned a timed-out job's thread; its capacity was returned but the "
                "thread cannot be killed and may run indefinitely",
                abandoned_threads=abandoned_total,
                max_workers=self.max_workers,
            )


__all__ = ["WorkerPool", "Slot"]
