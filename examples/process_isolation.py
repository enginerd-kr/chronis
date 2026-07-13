"""Process isolation — making a timeout actually stop the job.

A timeout on a thread is a verdict, not a stop button: Python cannot kill a thread, so
Chronis marks the job failed and the function runs on, holding its sockets and memory
forever. `isolation="process"` runs the job in a child process, where the timeout is a kill.

Run:  python examples/process_isolation.py
"""

import time

from chronis import InMemoryLock, InMemoryStorage, PollingScheduler

# Isolated jobs must be module-level: the child process resolves them by import path.
# A lambda or a nested function has no import path, and create_job() will refuse it.


def call_flaky_partner_api(**extra):
    """Pretend the partner accepted our connection and then went silent — forever."""
    print("   [job] calling partner API...")
    time.sleep(300)  # a requests.get() with no timeout looks exactly like this
    print("   [job] never reached")


def main():
    storage = InMemoryStorage()
    scheduler = PollingScheduler(
        storage_adapter=storage,
        lock_adapter=InMemoryLock(),
        polling_interval_seconds=1,
        max_workers=4,
    )
    scheduler.register_job_function("call_flaky_partner_api", call_flaky_partner_api)

    print("\n1. The same hanging job, twice — once on a thread, once in a process.\n")

    # The default: cheap, shares this process. But the timeout cannot stop it.
    scheduler.every(seconds=1).config(timeout=2, job_id="on-a-thread").run("call_flaky_partner_api")

    # The escape hatch: the child is killed on expiry, and everything it held dies with it.
    scheduler.every(seconds=1).config(timeout=2, isolation="process", job_id="in-a-process").run(
        "call_flaky_partner_api"
    )

    scheduler.start()
    print("\n2. Waiting for both to time out...\n")
    time.sleep(10)

    workers = scheduler.get_worker_status()
    print("\n3. Result\n")
    for job_id in ("on-a-thread", "in-a-process"):
        print(f"   {job_id:14} -> {scheduler.get_job(job_id).status.value.upper()}")

    print(f"\n   abandoned_threads: {workers['abandoned_threads']}")
    print("\n   Both jobs were marked FAILED — but only one of them actually stopped.")
    print("   The thread is still sitting in sleep(300), holding whatever it holds;")
    print("   that is the abandoned thread above. The process was killed, and the OS")
    print("   took back everything it had.\n")

    scheduler.stop()


if __name__ == "__main__":
    main()
