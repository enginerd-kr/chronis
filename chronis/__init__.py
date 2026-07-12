"""
Chronis - Distributed Scheduler Framework for Multi-Container Environments

Usage:
    from chronis import PollingScheduler, InMemoryStorage, InMemoryLock

    scheduler = PollingScheduler(
        storage_adapter=InMemoryStorage(),
        lock_adapter=InMemoryLock(),  # optional: the storage compare-and-swap is what
    )                                 # prevents duplicate execution; the lock only eases
                                      # contention between workers

    # Register the function jobs will run, under the name jobs refer to it by
    scheduler.register_job_function("send_daily_report", send_daily_report)

    # Fluent API
    scheduler.every(minutes=5).run("send_daily_report")
    scheduler.on(hour=9, minute=0).config(timezone="Asia/Seoul").run("send_daily_report")
    scheduler.once(when="2025-12-25T09:00:00").run("send_daily_report")

    # Explicit API
    scheduler.create_interval_job(job_id="heartbeat", func="send_daily_report", seconds=30)
    scheduler.create_cron_job(
        job_id="daily-report",
        func="send_daily_report",
        hour=9,
        minute=0,
        timezone="Asia/Seoul",
    )
    scheduler.create_date_job(
        job_id="welcome-email",
        func="send_daily_report",
        run_date="2025-11-08T10:00:00",  # no offset = the job's timezone (UTC by default)
    )

    scheduler.start()

    # Manage jobs
    scheduler.pause_job("daily-report")
    scheduler.resume_job("daily-report")
    scheduler.delete_job("daily-report")

    scheduler.stop()
"""

from chronis.adapters.lock import InMemoryLock
from chronis.adapters.storage import InMemoryStorage
from chronis.core import (
    FunctionNotRegisteredError,
    InvalidJobStateError,
    JobAlreadyExistsError,
    JobDefinition,
    JobInfo,
    JobNotFoundError,
    JobStatus,
    JobTimeoutError,
    PollingScheduler,
    SchedulerError,
    TriggerType,
)

__all__ = [
    "PollingScheduler",
    "JobDefinition",
    "JobInfo",
    "JobStatus",
    "TriggerType",
    # Exceptions raised by the public API
    "SchedulerError",
    "JobAlreadyExistsError",
    "JobNotFoundError",
    "InvalidJobStateError",
    "JobTimeoutError",
    "FunctionNotRegisteredError",
    # Development/testing adapters
    "InMemoryStorage",
    "InMemoryLock",
]
