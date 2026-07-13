"""Default job settings, defined once.

These values are read in three different places — the fluent builder, the JobDefinition
model, and the runtime paths that fall back with ``job_data.get(field, default)`` when a
stored row predates a field. Spelled out as literals in each, they drift: change the model
and the runtime keeps applying the old number to existing jobs.
"""

from chronis.type_defs import IsolationStr

DEFAULT_PRIORITY = 5
DEFAULT_RETRY_DELAY_SECONDS = 60
DEFAULT_MISFIRE_THRESHOLD_SECONDS = 60
DEFAULT_MAX_RETRIES = 0

#: Jobs run on a worker thread unless they ask to be isolated in a child process.
DEFAULT_ISOLATION: IsolationStr = "thread"

#: Ceiling for retry backoff (delay = retry_delay * 2^(attempt-1), capped here).
MAX_RETRY_BACKOFF_SECONDS = 3600

__all__ = [
    "DEFAULT_PRIORITY",
    "DEFAULT_ISOLATION",
    "DEFAULT_RETRY_DELAY_SECONDS",
    "DEFAULT_MISFIRE_THRESHOLD_SECONDS",
    "DEFAULT_MAX_RETRIES",
    "MAX_RETRY_BACKOFF_SECONDS",
]
