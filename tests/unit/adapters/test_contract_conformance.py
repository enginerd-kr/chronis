"""Run the published adapter conformance suite against the adapters Chronis ships.

These are the same tests an external adapter author inherits from chronis.testing, so a
contract change that would break third-party adapters breaks our own build first.
"""

import tempfile
from pathlib import Path

from chronis.adapters.lock.memory import InMemoryLock
from chronis.adapters.storage.memory import InMemoryStorage
from chronis.contrib.adapters.storage.file import FileStorage
from chronis.testing import LockAdapterContractTests, StorageAdapterContractTests


class TestInMemoryStorageContract(StorageAdapterContractTests):
    def make_adapter(self):
        return InMemoryStorage()


class TestFileStorageContract(StorageAdapterContractTests):
    def make_adapter(self):
        tmp_dir = tempfile.mkdtemp()
        return FileStorage(file_path=str(Path(tmp_dir) / "jobs.json"))


class TestInMemoryLockContract(LockAdapterContractTests):
    def make_adapter(self):
        return InMemoryLock()
