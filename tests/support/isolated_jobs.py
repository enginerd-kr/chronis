"""Job functions for process-isolation tests.

They live in an importable module on purpose: an isolated job is unpickled in the child by
import path, so a function defined inside a test function could not cross the boundary —
which is exactly what create_job() refuses.
"""

import os
import time


def quick_job(**kwargs) -> None:
    """Finishes immediately."""


def hanging_job(**kwargs) -> None:
    """Blocks forever, the way a request to a server that never answers does."""
    time.sleep(300)


def spinning_job(**kwargs) -> None:
    """Burns a CPU forever. On a thread this holds the GIL and drags everything down."""
    while True:
        pass


def exploding_job(**kwargs) -> None:
    raise ValueError("the partner API returned 400")


def suicidal_job(**kwargs) -> None:
    """Dies without reporting — like an OOM kill."""
    os._exit(1)


def echo_job(value: str, **kwargs) -> None:
    """Uses its arguments, to prove they survive the process boundary."""
    if value != "hello":
        raise AssertionError(f"argument did not cross intact: {value!r}")


async def async_job(**kwargs) -> None:
    """Async jobs already get a real timeout, so isolation is refused for them."""
