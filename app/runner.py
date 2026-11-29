"""Spawn and supervise local sample worker processes from the API.

Failure handling guarantees:

* If only some of a run's shard processes can be launched, the already-started
  ones are terminated, awaited, and the run is recorded FAILED before the
  start API returns. The error and run id are returned together, so the caller
  can never observe a RUNNING record with nothing behind it.
* If the API process dies mid-run, the row is left in RUNNING. On the next
  start-up, every RUNNING row inherited from the previous instance is marked
  FAILED (single-instance deployment: no other instance can be supervising
  them).
* Waiting for workers to exit does not hold a database transaction or a global
  lock, so other sample runs for the same job keep writing logs meanwhile.
"""
from __future__ import annotations

import logging
import subprocess
import sys
import threading
import time
from pathlib import Path

from sqlalchemy import select
from sqlalchemy.orm import Session

from .config import get_settings
from .database import get_sessionmaker
from .models import SampleRun, utcnow

# project root = parent of the `app` package this module lives in
PROJECT_ROOT = Path(__file__).resolve().parent.parent

log = logging.getLogger(__name__)


class _Group:
    """Live worker processes for one run plus their supervisor thread."""

    def __init__(self, run_id: int, procs: list[subprocess.Popen]):
        self.run_id = run_id
        self.procs = procs
        self.stop_requested = threading.Event()
        self.thread = threading.Thread(
            target=self._supervise, name=f"sample-run-{run_id}", daemon=True
        )

    def _supervise(self) -> None:
        outputs: list[str] = []
        failed: list[int] = []
        for p in self.procs:
            # communicate() drains the pipe while waiting, so a chatty child
            # can never block on a full pipe buffer.
            try:
                out, _ = p.communicate()
            except Exception:  # noqa: BLE001 - finalization must not crash
                out = b""
            if out:
                outputs.append(out.decode(errors="replace").strip())
            if p.returncode is not None and p.returncode != 0:
                failed.append(p.returncode)
        try:
            self._finish(outputs, failed)
        except Exception:  # noqa: BLE001 - never lose the RUNNING -> terminal step
            log.exception("failed to persist final status for sample run %s", self.run_id)
            with _locks_guard:
                if _running.get(self.run_id) is self:
                    _running.pop(self.run_id, None)

    def _finish(self, outputs: list[str], failed: list[int]) -> None:
        SessionLocal = get_sessionmaker()
        with SessionLocal() as db:
            run = db.get(SampleRun, self.run_id)
            # Only close an in-flight RUNNING row; another path (e.g. start-up
            # reconciliation) may already have finalized it.
            if run is not None and run.status == "RUNNING":
                if self.stop_requested.is_set():
                    run.status = "FAILED"
                    reason = "interrupted by API shutdown; workers terminated"
                elif failed:
                    run.status = "FAILED"
                    reason = f"worker failure (exit codes {failed})"
                else:
                    run.status = "DONE"
                    reason = "all workers exited cleanly"
                run.finished_at = utcnow()
                run.detail = "\n".join(outputs + [reason]) if outputs else reason
                db.commit()
        with _locks_guard:
            if _running.get(self.run_id) is self:
                _running.pop(self.run_id, None)


# In-memory registry of live process groups (durable state lives in the DB).
# The guard is held only for dict reads/writes; never while waiting on a child
# or touching the database.
_locks_guard = threading.Lock()
_running: dict[int, _Group] = {}

# Fault-injection counter (test only): fail the Nth Popen attempt of a single
# launch request, 1-based. Thread-local so concurrent test runs do not perturb
# each other; reset at the start of every spawn_sample_run.
_spawn_attempts = threading.local()


class SampleRunStartError(Exception):
    """Partial/failed launch. Carries the run id so the API can report it."""

    def __init__(
        self,
        run_id: int,
        detail: str,
        terminated: list[tuple[int, int | None]] | None = None,
    ):
        self.run_id = run_id
        self.detail = detail
        # (pid, returncode) of workers that had been started and were awaited
        # before this error was raised.
        self.terminated = terminated or []
        super().__init__(detail)


class _PartialLaunchError(Exception):
    """Internal: one worker launch failed after others had already started."""

    def __init__(
        self, cause: BaseException, terminated: list[tuple[int, int | None]]
    ):
        self.cause = cause
        self.terminated = terminated
        super().__init__(str(cause))


def reset_spawn_counter() -> None:
    _spawn_attempts.n = 0


def _maybe_inject_spawn_failure() -> None:
    at = get_settings().sample_spawn_fail_at
    if at <= 0:
        return
    _spawn_attempts.n = getattr(_spawn_attempts, "n", 0) + 1
    if _spawn_attempts.n == at:
        delay = get_settings().sample_spawn_fail_delay_seconds
        if delay > 0:
            time.sleep(delay)
        raise OSError(
            f"injected spawn failure on worker launch attempt #{_spawn_attempts.n}"
        )


def _signal_stop(procs: list[subprocess.Popen]) -> None:
    for p in procs:
        if p.poll() is None:
            try:
                p.terminate()
            except ProcessLookupError:
                pass


def _escalate_one(p: subprocess.Popen, grace: float | None = None) -> None:
    """Wait up to ``grace`` seconds for one process, then SIGKILL it."""
    grace = get_settings().sample_stop_grace_seconds if grace is None else grace
    try:
        p.wait(timeout=grace)
    except subprocess.TimeoutExpired:
        try:
            p.kill()
        except ProcessLookupError:
            pass
        try:
            p.wait(timeout=5)
        except subprocess.TimeoutExpired:
            pass


def _escalate_after_grace(procs: list[subprocess.Popen]) -> None:
    """SIGKILL anything still alive once one shared grace period has elapsed."""
    deadline = time.monotonic() + get_settings().sample_stop_grace_seconds
    for p in procs:
        remaining = max(0.0, deadline - time.monotonic())
        _escalate_one(p, grace=remaining or 0.001)


def _terminate_and_wait(procs: list[subprocess.Popen]) -> list[tuple[int, int | None]]:
    """Terminate ``procs`` and block until they have exited.

    Used on the partial-launch path, where no supervisor thread exists yet to
    drain pipes. SIGTERM first, SIGKILL for stragglers after the configured
    grace period. Returns (pid, returncode) pairs. The returncodes let the
    persisting caller report that the workers really stopped.
    """
    _signal_stop(procs)
    _escalate_after_grace(procs)
    for p in procs:
        if p.stdout is not None:
            try:
                p.stdout.close()
            except OSError:
                pass
    return [(p.pid, p.returncode) for p in procs]


def _launch_workers(
    job_id: str,
    processes: int,
    lines_per_process: int,
    debug_ratio: float,
    max_delay_seconds: float,
    seed: int | None,
    base_url: str,
) -> list[subprocess.Popen]:
    procs: list[subprocess.Popen] = []
    try:
        for i in range(processes):
            _maybe_inject_spawn_failure()
            cmd = [
                sys.executable,
                "-m",
                "sample.worker",
                "--base-url",
                base_url,
                "--job-id",
                job_id,
                "--shard",
                f"shard-{i}",
                "--lines",
                str(lines_per_process),
                "--debug-ratio",
                str(debug_ratio),
                "--max-delay",
                str(max_delay_seconds),
                "--seed",
                str((seed or 0) + i),
            ]
            procs.append(
                subprocess.Popen(
                    cmd,
                    cwd=PROJECT_ROOT,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT,
                )
            )
    except BaseException as exc:
        # A later launch failed: stop what already started and wait it out
        # before unwinding, so no orphan keeps posting logs after the caller
        # has been told the launch failed.
        terminated = _terminate_and_wait(procs)
        raise _PartialLaunchError(exc, terminated) from exc
    return procs


def _start_reaper(run_id: int, procs: list[subprocess.Popen]) -> None:
    """Register and start the supervisor thread for a freshly launched run."""
    group = _Group(run_id, procs)
    with _locks_guard:
        _running[run_id] = group
    group.thread.start()


def spawn_sample_run(
    job_id: str,
    processes: int,
    lines_per_process: int,
    debug_ratio: float,
    max_delay_seconds: float,
    seed: int | None,
    base_url: str,
) -> SampleRun:
    """Create the run row, launch workers and return the live run.

    No database session, transaction or lock is held while workers are being
    launched or awaited: a partial-launch cleanup can take up to the stop
    grace period, and during that time other runs must remain free to write
    logs.
    """
    reset_spawn_counter()
    SessionLocal = get_sessionmaker()
    with SessionLocal() as db:
        run = SampleRun(
            job_id=job_id,
            status="RUNNING",
            processes=processes,
            lines_per_process=lines_per_process,
            detail="workers starting",
        )
        db.add(run)
        db.flush()
        run_id = run.id
        created_at = run.created_at
        db.commit()

    try:
        procs = _launch_workers(
            job_id=job_id,
            processes=processes,
            lines_per_process=lines_per_process,
            debug_ratio=debug_ratio,
            max_delay_seconds=max_delay_seconds,
            seed=seed,
            base_url=base_url,
        )
    except _PartialLaunchError as exc:
        # _launch_workers has already terminated and awaited earlier workers.
        # Persist FAILED before returning: the caller sees the final record.
        detail = f"launch failed: {exc.cause}"
        if exc.terminated:
            detail += "; stopped already-started workers " + ", ".join(
                f"pid {pid} (exit {rc})" for pid, rc in exc.terminated
            )
        with SessionLocal() as db:
            fresh = db.get(SampleRun, run_id)
            if fresh is not None:
                fresh.status = "FAILED"
                fresh.detail = detail
                fresh.finished_at = utcnow()
                # Record the first launched pid even though it has now exited:
                # it is the worker this failure cleaned up.
                fresh.pid = exc.terminated[0][0] if exc.terminated else None
                db.commit()
        raise SampleRunStartError(
            run_id, detail, terminated=exc.terminated
        ) from exc.cause

    # Hand the live processes to a supervisor BEFORE touching the DB again: if
    # the worker already exited, its thread must still see a registered group
    # so the RUNNING row is closed even if the update below fails.
    _start_reaper(run_id, procs)

    with SessionLocal() as db:
        fresh = db.get(SampleRun, run_id)
        if fresh is not None:
            fresh.pid = procs[0].pid
            fresh.detail = (
                f"workers running: pids {', '.join(str(p.pid) for p in procs)}"
            )
            db.commit()
            # Return a detached snapshot with all columns loaded.
            db.refresh(fresh)
            db.expunge(fresh)
        else:  # pragma: no cover - only if the row vanished mid-launch
            fresh = SampleRun(
                id=run_id,
                job_id=job_id,
                status="RUNNING",
                processes=processes,
                lines_per_process=lines_per_process,
                detail="workers running",
                created_at=created_at,
            )

    return fresh


def reap_orphaned_runs() -> int:
    """Mark RUNNING rows inherited from a previous API instance as FAILED.

    Called once during app start-up. This deployment runs a single API
    instance, so any RUNNING row present before this instance could have
    launched a worker is by definition un-supervised (child processes and
    reaper thread died with the old instance).
    """
    now = utcnow()
    SessionLocal = get_sessionmaker()
    with SessionLocal() as db:
        rows = db.scalars(
            select(SampleRun).where(SampleRun.status == "RUNNING")
        ).all()
        for run in rows:
            run.status = "FAILED"
            run.finished_at = now
            run.detail = (
                "interrupted: API instance restarted while this sample run was "
                "RUNNING; no supervisor survived, marked FAILED on start-up"
            )
        if rows:
            db.commit()
        stale = {run.id for run in rows}
    with _locks_guard:
        for run_id in stale:
            _running.pop(run_id, None)
    return len(stale)


def stop_all_workers() -> int:
    """Terminate every worker group owned by this process and let supervisors
    persist the outcome (shutdown path).

    Only the supervisor threads call wait()/communicate() on a child; this
    function sends signals, joins, and SIGKILLs stragglers via Popen.kill().
    """
    with _locks_guard:
        groups = list(_running.values())
    if not groups:
        return 0
    grace = get_settings().sample_stop_grace_seconds
    for g in groups:
        g.stop_requested.set()
        _signal_stop(g.procs)
    for g in groups:
        g.thread.join(timeout=grace + 5)
    for g in groups:
        if not g.thread.is_alive():
            continue
        for p in g.procs:
            if p.poll() is None:
                try:
                    p.kill()
                except ProcessLookupError:
                    pass
        g.thread.join(timeout=5)
    return sum(len(g.procs) for g in groups)


def list_runs(db: Session, job_id: str | None = None) -> list[SampleRun]:
    stmt = select(SampleRun).order_by(SampleRun.id.desc())
    if job_id:
        stmt = stmt.where(SampleRun.job_id == job_id)
    return list(db.scalars(stmt).all())
