"""In-memory storage adapter for testing."""

import logging
import threading
from typing import Any

from chronis.adapters.base import JobStorageAdapter
from chronis.type_defs import JobStorageData, JobUpdateData

logger = logging.getLogger(__name__)


class InMemoryStorage(JobStorageAdapter):
    """
    In-memory storage adapter for testing and local development.

    WARNING: Not for production use. Data is not persisted and not distributed.
    Use RedisStorage or PostgreSQLStorage in production.
    """

    def __init__(self) -> None:
        """Initialize in-memory storage adapter."""
        self._jobs: dict[str, JobStorageData] = {}
        self._lock = threading.Lock()

        logger.warning(
            "InMemoryStorage is for testing/development only. "
            "Use RedisStorage, PostgreSQLStorage, or DynamoDBStorageAdapter in production."
        )

    def create_job(self, job_data: JobStorageData) -> JobStorageData:
        """Create a job."""
        with self._lock:
            job_id = job_data["job_id"]
            if job_id in self._jobs:
                raise ValueError(f"Job {job_id} already exists")
            self._jobs[job_id] = job_data.copy()  # type: ignore[typeddict-item]
            return job_data

    def get_job(self, job_id: str) -> JobStorageData | None:
        """Get a job."""
        with self._lock:
            job = self._jobs.get(job_id)
            return job.copy() if job else None  # type: ignore[union-attr]

    def update_job(self, job_id: str, updates: JobUpdateData) -> JobStorageData:
        """Update a job.

        updated_at is core's liveness lease, so it is stored verbatim and never stamped
        here — see the JobStorageAdapter contract.
        """
        with self._lock:
            if job_id not in self._jobs:
                raise ValueError(f"Job {job_id} not found")
            self._jobs[job_id].update(updates)  # type: ignore[typeddict-item]
            return self._jobs[job_id].copy()  # type: ignore[return-value]

    def compare_and_swap_job(
        self,
        job_id: str,
        expected_values: dict[str, Any],
        updates: JobUpdateData,
    ) -> tuple[bool, JobStorageData | None]:
        """
        Atomically update a job only if current values match expected values.

        This implements the Compare-and-Swap (CAS) pattern for optimistic concurrency control.

        Args:
            job_id: Job ID to update
            expected_values: Dictionary of field-value pairs that must match current values
            updates: Dictionary of fields to update (only applied if all expectations match)

        Returns:
            Tuple of (success, updated_job_data):
                - success: True if update succeeded, False if expectations didn't match
                - updated_job_data: Updated job data if success=True, None if success=False

        Raises:
            ValueError: If job_id not found
        """
        with self._lock:
            if job_id not in self._jobs:
                raise ValueError(f"Job {job_id} not found")

            current_job = self._jobs[job_id]

            for field, expected_value in expected_values.items():
                current_value = current_job.get(field)
                if current_value != expected_value:
                    return (False, None)

            self._jobs[job_id].update(updates)  # type: ignore[typeddict-item]
            return (True, self._jobs[job_id].copy())  # type: ignore[return-value]

    def delete_job(self, job_id: str) -> bool:
        """Delete a job."""
        with self._lock:
            if job_id in self._jobs:
                del self._jobs[job_id]
                return True
            return False

    def query_jobs(
        self,
        filters: dict[str, Any] | None = None,
        limit: int | None = None,
        offset: int | None = None,
    ) -> list[JobStorageData]:
        """
        Query jobs with flexible filters.

        Args:
            filters: Dictionary of filter conditions
            limit: Maximum number of jobs to return
            offset: Number of jobs to skip

        Returns:
            List of jobs matching filters, sorted by next_run_time

        Raises:
            ValueError: If a filter key is not supported
        """
        with self._lock:
            jobs = [j.copy() for j in self._jobs.values()]  # type: ignore[misc]

        if filters:
            self._reject_unknown_filters(filters)

            if "status" in filters:
                jobs = [j for j in jobs if j.get("status") == filters["status"]]

            if "trigger_type" in filters:
                jobs = [j for j in jobs if j.get("trigger_type") == filters["trigger_type"]]

            if "next_run_time_lte" in filters:
                jobs = [
                    j
                    for j in jobs
                    if j.get("next_run_time") is not None
                    and j.get("next_run_time") <= filters["next_run_time_lte"]
                ]

            if "next_run_time_gte" in filters:
                jobs = [
                    j
                    for j in jobs
                    if j.get("next_run_time") is not None
                    and j.get("next_run_time") >= filters["next_run_time_gte"]
                ]

            if "updated_at_lte" in filters:
                jobs = [
                    j
                    for j in jobs
                    if j.get("updated_at") is not None
                    and j.get("updated_at") <= filters["updated_at_lte"]
                ]

            for key, value in filters.items():
                if key.startswith("metadata."):
                    metadata_key = key.replace("metadata.", "")
                    jobs = [j for j in jobs if j.get("metadata", {}).get(metadata_key) == value]

        jobs.sort(key=lambda j: j.get("next_run_time") or "")

        if offset:
            jobs = jobs[offset:]
        if limit:
            jobs = jobs[:limit]

        return jobs
