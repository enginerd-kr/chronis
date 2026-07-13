"""Job definition and information classes."""

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING, Any, Literal

from pydantic import BaseModel, ConfigDict, field_validator

from chronis.core.defaults import (
    DEFAULT_ISOLATION,
    DEFAULT_MISFIRE_THRESHOLD_SECONDS,
    DEFAULT_PRIORITY,
    DEFAULT_RETRY_DELAY_SECONDS,
)
from chronis.core.misfire import MisfirePolicy
from chronis.core.schedulers.next_run_calculator import NextRunTimeCalculator
from chronis.core.state import JobStatus
from chronis.core.state.enums import TriggerType
from chronis.utils.time import canonical_utc, canonical_utc_now, get_timezone, utc_now

if TYPE_CHECKING:
    from chronis.core.execution.callbacks import OnFailureCallback, OnSuccessCallback
else:
    OnFailureCallback = Any
    OnSuccessCallback = Any


class JobDefinition(BaseModel):
    """Job definition class with runtime validation."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    job_id: str
    name: str
    trigger_type: TriggerType
    trigger_args: dict[str, Any]
    func: Callable | str

    timezone: str = "UTC"
    args: tuple | None = None
    kwargs: dict[str, Any] | None = None
    status: JobStatus = JobStatus.PENDING
    next_run_time: datetime | None = None
    metadata: dict[str, Any] | None = None

    on_failure: "OnFailureCallback | None" = None
    on_success: "OnSuccessCallback | None" = None
    max_retries: int = 0
    retry_delay_seconds: int = DEFAULT_RETRY_DELAY_SECONDS
    timeout_seconds: int | None = None
    priority: int = DEFAULT_PRIORITY
    isolation: Literal["thread", "process"] = DEFAULT_ISOLATION
    if_missed: Literal["skip", "run_once", "run_all"] | None = None
    misfire_threshold_seconds: int = DEFAULT_MISFIRE_THRESHOLD_SECONDS

    @field_validator("args", mode="before")
    @classmethod
    def default_args(cls, v: Any) -> tuple:
        """Convert None to empty tuple."""
        return v if v is not None else ()

    @field_validator("kwargs", "metadata", mode="before")
    @classmethod
    def default_dicts(cls, v: Any) -> dict:
        """Convert None to empty dict."""
        return v if v is not None else {}

    def model_post_init(self, __context: Any) -> None:
        """Set if_missed default based on trigger_type."""
        if self.if_missed is None:
            default_policy = MisfirePolicy.get_default_for_trigger(self.trigger_type.value)
            object.__setattr__(self, "if_missed", default_policy.value)

    @field_validator("timezone")
    @classmethod
    def validate_timezone(cls, v: str) -> str:
        """Validate timezone."""
        try:
            get_timezone(v)
            return v
        except Exception as e:
            raise ValueError(f"Invalid timezone '{v}': {e}") from e

    @field_validator("priority")
    @classmethod
    def validate_priority(cls, v: int) -> int:
        """Validate priority is in range 0-10."""
        if not 0 <= v <= 10:
            raise ValueError(f"Priority must be between 0 and 10, got {v}")
        return v

    @property
    def func_name(self) -> str:
        """Registry key the job function is looked up by at execution time.

        A callable is keyed by its import path, so it must be registered under that same
        name — see BaseScheduler.create_job, which registers it automatically.
        """
        if isinstance(self.func, str):
            return self.func
        return f"{self.func.__module__}.{self.func.__name__}"

    def to_dict(self) -> dict[str, Any]:
        """Convert to dictionary for storage.

        Raises:
            ValueError: If the trigger yields no future run time (e.g. a one-time job whose
                date has already passed). Such a job could only be stored with
                next_run_time=None, which the poller filters on — it would sit there
                forever, having never run and never reported an error.
        """
        if self.next_run_time is None:
            next_run_time_utc = self._calculate_initial_next_run_time()
        else:
            next_run_time_utc = self.next_run_time

        if next_run_time_utc is None:
            raise ValueError(
                f"Job '{self.job_id}' has no future run time: its {self.trigger_type.value} "
                f"trigger ({self.trigger_args}) resolves to a moment that has already passed. "
                "Schedule it in the future, or use an interval/cron trigger if it should recur."
            )

        tz = get_timezone(self.timezone)
        next_run_time_local = next_run_time_utc.astimezone(tz)

        func_name = self.func_name

        return {
            "job_id": self.job_id,
            "name": self.name,
            "trigger_type": self.trigger_type.value,
            "trigger_args": self.trigger_args,
            "timezone": self.timezone,
            "func_name": func_name,
            "args": self.args,
            "kwargs": self.kwargs,
            "status": JobStatus.SCHEDULED.value,
            "next_run_time": canonical_utc(next_run_time_utc),
            "next_run_time_local": next_run_time_local.isoformat(),
            "metadata": self.metadata,
            "max_retries": self.max_retries,
            "retry_delay_seconds": self.retry_delay_seconds,
            "retry_count": 0,
            "timeout_seconds": self.timeout_seconds,
            "priority": self.priority,
            "isolation": self.isolation,
            "if_missed": self.if_missed,
            "misfire_threshold_seconds": self.misfire_threshold_seconds,
            "last_run_time": None,
            "last_scheduled_time": None,
            "created_at": canonical_utc_now(),
            "updated_at": canonical_utc_now(),
        }

    def _calculate_initial_next_run_time(self) -> datetime | None:
        """Calculate initial next_run_time in UTC."""
        tz = get_timezone(self.timezone)
        current_time = datetime.now(tz)

        return NextRunTimeCalculator.calculate(
            self.trigger_type, self.trigger_args, self.timezone, current_time
        )


@dataclass(frozen=True)
class JobInfo:
    """Immutable job information query result."""

    job_id: str
    name: str
    trigger_type: str
    trigger_args: dict[str, Any]
    timezone: str
    status: JobStatus
    next_run_time: datetime | None
    next_run_time_local: datetime | None
    metadata: dict[str, Any]
    created_at: datetime
    updated_at: datetime
    max_retries: int = 0
    retry_delay_seconds: int = DEFAULT_RETRY_DELAY_SECONDS
    retry_count: int = 0
    timeout_seconds: int | None = None
    priority: int = DEFAULT_PRIORITY
    isolation: str = DEFAULT_ISOLATION
    if_missed: str | None = None
    misfire_threshold_seconds: int = DEFAULT_MISFIRE_THRESHOLD_SECONDS
    last_run_time: datetime | None = None
    last_scheduled_time: datetime | None = None

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "JobInfo":
        """Create JobInfo from storage dictionary."""
        return cls(
            job_id=data["job_id"],
            name=data["name"],
            trigger_type=data["trigger_type"],
            trigger_args=data["trigger_args"],
            timezone=data.get("timezone", "UTC"),
            status=JobStatus(data["status"]),
            next_run_time=(
                datetime.fromisoformat(data["next_run_time"]) if data.get("next_run_time") else None
            ),
            next_run_time_local=(
                datetime.fromisoformat(data["next_run_time_local"])
                if data.get("next_run_time_local")
                else None
            ),
            metadata=data.get("metadata", {}),
            created_at=datetime.fromisoformat(data["created_at"]),
            updated_at=datetime.fromisoformat(data["updated_at"]),
            max_retries=data.get("max_retries", 0),
            retry_delay_seconds=data.get("retry_delay_seconds", DEFAULT_RETRY_DELAY_SECONDS),
            retry_count=data.get("retry_count", 0),
            timeout_seconds=data.get("timeout_seconds"),
            priority=data.get("priority", DEFAULT_PRIORITY),
            isolation=data.get("isolation", DEFAULT_ISOLATION),
            if_missed=data.get("if_missed"),
            misfire_threshold_seconds=data.get(
                "misfire_threshold_seconds", DEFAULT_MISFIRE_THRESHOLD_SECONDS
            ),
            last_run_time=(
                datetime.fromisoformat(data["last_run_time"]) if data.get("last_run_time") else None
            ),
            last_scheduled_time=(
                datetime.fromisoformat(data["last_scheduled_time"])
                if data.get("last_scheduled_time")
                else None
            ),
        )

    def can_execute(self, current_time: datetime | None = None) -> bool:
        """
        Whether the scheduler would pick this job up now.

        Mirrors exactly what the poller selects: status SCHEDULED, with a next_run_time
        that has arrived. (These two predicates used to disagree with each other and with
        the poller — can_execute called a FAILED job executable, is_ready_for_execution
        called a PENDING one ready, and the poller ran neither.)

        Args:
            current_time: Time to check against (defaults to now)

        Returns:
            True if the job is due and in an executable state
        """
        if not self.status.can_execute():
            return False

        if not self.next_run_time:
            return False

        if current_time is None:
            current_time = utc_now()

        return self.next_run_time <= current_time

    def is_ready_for_execution(self, current_time: datetime | None = None) -> bool:
        """Alias of :meth:`can_execute` — the scheduler has one notion of "runnable"."""
        return self.can_execute(current_time)

    @staticmethod
    def determine_next_status_after_execution(
        trigger_type: str | TriggerType, execution_succeeded: bool
    ) -> JobStatus | None:
        """
        Determine what status a job should transition to after execution.

        Business rules:
        - One-time jobs (DATE trigger): Should be deleted (return None)
        - Recurring jobs + success: SCHEDULED
        - Any job + failure: FAILED

        Args:
            trigger_type: Job trigger type (string or enum)
            execution_succeeded: Whether execution was successful

        Returns:
            Next status, or None if job should be deleted
        """
        if not execution_succeeded:
            return JobStatus.FAILED

        if isinstance(trigger_type, str):
            trigger_type = TriggerType(trigger_type)

        if trigger_type == TriggerType.DATE:
            return None

        return JobStatus.SCHEDULED

    def get_next_run_time(self, timezone: str | None = None) -> datetime | None:
        """
        Get next_run_time in desired timezone.

        Args:
            timezone: Timezone to convert to (None = job's timezone)

        Returns:
            Next run time with timezone applied
        """
        if not self.next_run_time:
            return None

        target_tz = get_timezone(timezone or self.timezone)
        return self.next_run_time.astimezone(target_tz)
