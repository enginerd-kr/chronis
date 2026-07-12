"""Job status and trigger type enumerations."""

from enum import Enum


class TriggerType(Enum):
    """Trigger type for job scheduling."""

    INTERVAL = "interval"  # Periodic execution
    CRON = "cron"  # Cron expression
    DATE = "date"  # One-time execution


class JobStatus(str, Enum):
    """Job status enum."""

    PENDING = "pending"  # Created, waiting for first run
    SCHEDULED = "scheduled"  # Next run time is set
    RUNNING = "running"  # Currently executing
    PAUSED = "paused"  # Temporarily suspended
    FAILED = "failed"  # Execution failed

    def __str__(self) -> str:
        return self.value

    def can_execute(self) -> bool:
        """Whether the scheduler will pick a job up in this status.

        Only SCHEDULED. The poller selects on status="scheduled" and nothing else, so a
        predicate that answered True for PENDING or FAILED would be describing a scheduler
        that doesn't exist: FAILED is terminal (a failed job is only revived by a retry,
        which puts it back to SCHEDULED), and PENDING jobs are never polled.
        """
        return self is JobStatus.SCHEDULED
