# Architecture notes

Design decisions worth knowing, and the known weaknesses we have chosen not to fix yet.
This is a working document, not marketing — if something here is wrong, fix the code or
fix the note.

## How exclusive execution actually works

**The storage compare-and-swap is the safety mechanism. The lock is not.**

A worker claims a job by atomically swapping it SCHEDULED → RUNNING
(`JobStorageAdapter.compare_and_swap_job`), pinning both the status and the `next_run_time`
it saw. Exactly one worker can win that swap, so a job cannot execute twice — even with no
lock adapter configured at all. `lock_adapter` is optional and does one thing: it stops
every worker in the fleet from racing for the same row and losing. Core holds it across the
claim only — milliseconds — and never for the job's execution.

This is why `extend()` and `reset()` on `LockAdapter` are optional: core never calls them.

## How a crashed worker's jobs come back

A job stuck in RUNNING because its process died must eventually be handed to someone else.
Core distinguishes "dead" from "slow" with a **liveness lease**: while a job runs, its owner
refreshes `updated_at` every `liveness_lease_seconds / 3`. Recovery reclaims RUNNING jobs
whose `updated_at` is older than `2 x liveness_lease_seconds`, pinning the value it observed
in the CAS so a heartbeat landing mid-recovery makes the swap fail.

So a job may run for as long as it likes — an hour, a day — and never be reclaimed, as long
as its process is alive to heartbeat. `lock_ttl_seconds` has nothing to do with this; it
used to, which is why lowering it (reasonable, given the lock is held for milliseconds) used
to quietly cause duplicate execution.

This makes `updated_at` core's field. Adapters must store it verbatim and never stamp their
own clock on it — see `chronis.testing`, which checks this.

## How execution capacity is counted

**`max_workers` caps jobs, not threads** — sync and async alike. Capacity is counted in
*permits* (`WorkerPool`), and a job takes one whether it runs on a worker thread or on the
event loop. A job with no permit available is simply not claimed; it stays SCHEDULED for the
next poll, or for a node with room.

The reason capacity is not just "a thread in a pool" is the timeout. A sync job that times
out cannot be killed — Python has no safe way to stop a thread — so it is abandoned. Held on
a `ThreadPoolExecutor`, that abandoned thread would occupy a worker forever and the pool has
no way to replace it: `max_workers` hung jobs and the node silently stops executing anything
at all. Separating the permit from the thread means the *capacity* comes back immediately
even though the thread does not.

What that costs, honestly: the OS thread is still leaked. It is counted
(`scheduler.get_worker_status()["abandoned_threads"]`) and logged, so it shows up as a
number that climbs rather than as a scheduler that mysteriously stalls — but a job that
hangs forever still holds a thread forever. The fix for that lives in the job, not here.

### What abandoned threads actually cost

It depends entirely on what the job is stuck on, and the two cases are not close (measured
on CPython 3.12, macOS):

| Abandoned threads | Cost |
|---|---|
| Blocked on I/O, a lock, a DB call, `sleep` — the usual case | **~37 KB RSS each**, and no CPU: a blocked thread releases the GIL. 200 of them slowed a Python workload by 1.25x, i.e. noise. A thousand of them is ~37 MB. |
| Spinning in Python (a runaway loop) | **Ruinous.** They hold the GIL. *Twenty* of them slowed the same workload by **17.6x** — the whole scheduler crawls. No counter can save you from this; it only tells you where to look. |

The terminal state is the OS thread limit (`ulimit -u`; 4000+ on a typical dev machine).
Reaching it does not crash anything: thread creation fails, the job is rolled back to
SCHEDULED with its scheduled time intact, its permit is returned, and the scheduler picks it
up again once threads are free. It simply cannot start new work in the meantime.

So: leaking blocked threads is survivable and visible long before it is fatal. Leaking
spinning threads is not survivable, and the counter is the fastest way to find out which
job is doing it.

Timeouts therefore mean different things by function colour, and this is documented on
`timeout` / `timeout_seconds`: an async job is genuinely cancelled (`asyncio.wait_for`), a
sync job is marked failed and abandoned. Both raise `JobTimeoutError` and take the same
retry / `on_failure` path.

Because `timeout=300` reads as "this job stops after 300 seconds" and on a sync job it does
not, `create_job` warns when a timeout is set on a locally-registered sync function. The
warning is the honest version of the contract — a verdict, not a stop button — and it points
at the two things that *do* stop the work: a timeout on the blocking call itself
(`requests.get(..., timeout=...)`), or writing the job as async. Async jobs are not warned
about; nor are functions unknown to this process, where we cannot tell which colour the
executing pod will find.

### `isolation="process"`: making the timeout real

For work whose end you cannot guarantee, `config(isolation="process")` runs the job in a
child process — and there, the timeout is a stop button rather than a verdict. On expiry the
child is killed and everything it held goes with it: sockets, memory, the CPU it was burning.
No abandoned thread, and no GIL poisoning from a spinner (measured: `terminate()` kills a
sleep-hung child in ~20 ms and a **CPU-spinning one in ~1 ms** — the case that costs the
thread model a 17.6x slowdown from twenty spinners).

It is opt-in, not the default, because the child is a fresh interpreter. It costs a spawn per
run (~25 ms — irrelevant for the `timeout=300` jobs this is for), it cannot see this
process's state (connection pools, caches, the registry), and everything it needs must be
importable. So the default stays what most jobs want — cheap, shared, in-process — and the
jobs that reach outside your control opt out of it.

Two guardrails, enforced at `create_job` rather than on every run:

- **The function must be module-level.** The child resolves it by import path; a lambda or a
  closure has no import path to resolve. (Job `args`/`kwargs` already round-trip through
  storage as JSON, so the data side was never a problem.)
- **Async jobs are refused.** `asyncio.wait_for` already cancels them for real, which is the
  guarantee isolation exists to provide for sync jobs.

Implementation notes worth knowing:

- **`spawn`, never `fork`.** Chronis is multi-threaded (pollers, the heartbeat, workers), and
  `fork()` in a threaded process copies locks in whatever state they were in — a lock another
  thread held at fork time stays locked in the child, forever. `fork` would be 1.5 ms instead
  of 25 ms; it is not worth a deadlock.
- **No timer, no outcome gate.** The waiting thread simply `join(timeout=...)`s the child and
  kills it if it is still alive. Because *we* do the killing, that thread always returns —
  the abandonment problem cannot arise. The permit machinery is reused unchanged.
- **A child that dies without reporting** (OOM kill, `os._exit`) is a job failure, not a hang.
  `poll()` cannot distinguish EOF from a pending message, so the pipe's `EOFError` is the
  signal.

Still open: process-per-job could become a **persistent worker pool** (dispatch measured at
0.049 ms/job via IPC, versus 25 ms per spawn). Worth doing if isolated jobs ever run hot;
today they are by definition the slow, risky ones.

### Beyond threads: the models not taken

- **Axis A — scheduler machinery.** Three daemon loops plus a `threading.Timer` per timed
  job is inelegant. An asyncio-native core would collapse all of it into one event loop and
  make async cancellation first-class. But it does nothing for axis B — sync jobs still have
  to run *somewhere* killable — so it is a large rewrite with no safety payoff. Long-term
  track, not scheduled.

- **Subinterpreters (PEP 734) and free-threading (3.13t+)** would fix the GIL poisoning but
  still cannot kill a hung job, and their ecosystems are young. Worth revisiting when
  free-threaded builds are mainstream: the "spinning zombie" row in the cost table above
  disappears, which changes the default-isolation argument.

Deployment-level backstop regardless of model: alert on `abandoned_threads` (or wire it into
a liveness probe) so a node accumulating zombies gets recycled instead of limping.

---

## Known weaknesses (not yet addressed)

### Misfire policy lives in three places

Classification is in `core/misfire.py`, the SKIP branch in `PollingScheduler._get_ready_jobs`
/ `_skip_misfired_job`, and the RUN_ALL vs RUN_ONCE divergence inside
`ExecutionCoordinator._try_claim_job_with_cas`. Adding a policy means touching all three.

Relatedly, **RUN_ALL has no cap**: it catches up one missed run per polling cycle, so a job
that was down for a week at a 1-second interval has ~600k runs to grind through. The
docstring used to promise a limit that did not exist; it now describes reality, but the
absence of a limit is still a sharp edge.

A single policy object returning an explicit action (`Skip | RunOnce | CatchUp`), consumed
by both the poller and the coordinator, would fix the smearing and give `max_catch_up`
somewhere to live.

### There is no producer-only client

Creating jobs in one process and running them in another is a supported deployment (an API
pod and a worker pod). But an API pod that only ever calls `create_*_job` still has to
construct a full `PollingScheduler`, which builds a thread pool and an execution coordinator
it will never start. `BaseScheduler` is simultaneously a CRUD facade, the owner of the
execution stack, and the owner of the callback registries.

A lightweight `JobClient` (CRUD + registries, no execution stack) that `PollingScheduler`
composes would fix that, and would also give per-job callbacks an honest home — today they
live in a process-local dict, so **a callback registered on the pod that created a job does
not fire on the pod that runs it.** That surprise is currently only documented, not solved.
Persisting callbacks by import path (the way `func_name` already works) is the durable fix.

### Trigger types are closed

Adding a trigger means editing the `TriggerType` enum, the `_TRIGGERS` registry, the
`Literal` in `type_defs`, and the DATE special-cases scattered across `definition.py`,
`coordinator.py` and `polling_scheduler.py`. Either that closedness should be stated as a
deliberate choice, or triggers should get a registration hook plus per-trigger behaviour
(`is_recurring`, `next_after`) that absorbs the DATE branching.

### Ports live under `chronis.adapters`

`chronis/adapters/base.py` defines the ports that core depends on, so core imports "adapters"
— a naming inversion, though not a real dependency cycle (the module depends on nothing but
`type_defs`). Moving it to `chronis/core/ports.py` with a re-export shim is cheap; it is just
not worth churning every adapter author's import line on its own.
