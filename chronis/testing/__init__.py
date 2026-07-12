"""Adapter conformance suites.

Chronis is only as reliable as the adapters plugged into it, and the ways an adapter can be
subtly wrong (dropping a query filter, stamping its own ``updated_at``, reformatting a
timestamp) all fail *silently* — as duplicate executions or jobs that quietly stop firing.
So the contract ships as tests you run, not just prose you read.

    from chronis.testing import StorageAdapterContractTests

    class TestMyStorage(StorageAdapterContractTests):
        def make_adapter(self):
            return MyStorage(...)

Requires pytest (a dev dependency; importing this module outside a test run is fine).
"""

from chronis.testing.contracts import (
    LockAdapterContractTests,
    StorageAdapterContractTests,
    make_job_data,
)

__all__ = [
    "StorageAdapterContractTests",
    "LockAdapterContractTests",
    "make_job_data",
]
