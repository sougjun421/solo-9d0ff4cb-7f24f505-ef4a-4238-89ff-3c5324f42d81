"""Failure-finalization tests for sample runs.

Two production faults are covered:

1. Partial launch: a later shard process fails to start while earlier ones are
   already running. The start API must wait for the already-started workers to
   exit, then return an error that carries the run id. The record must be
   FAILED with a reason and finished_at, while other runs for the same job keep
   writing logs during the wait.
2. API restart: a RUNNING row orphaned by a dead API instance must be marked
   FAILED on the next start-up, queryable by id with reason and finished_at.

Both must preserve pre-existing terminal runs, stored logs and the quota
charged for them.
"""
from __future__ import annotations

import os
import socket
import threading
import time
from pathlib import Path

import httpx
import pytest

PROJECT_ROOT = Path(__file__).resolve().parent.parent


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class _Server:
    """Run a real uvicorn API process as a subprocess so it can be killed."""

    def __init__(self, db_file: Path, extra_env: dict[str, str] | None = None):
        self.db_file = db_file
        self.port = _free_port()
        self.base_url = f"http://127.0.0.1:{self.port}"
        env = os.environ.copy()
        env["DATABASE_URL"] = f"sqlite:///{db_file}"
        env["FAIL_EVERY_NTH_DEBUG"] = "0"
        env["SAMPLE_BASE_URL"] = self.base_url
        env["SAMPLE_STOP_GRACE_SECONDS"] = "1"
        env["SAMPLE_SPAWN_FAIL_AT"] = "0"
        env["SAMPLE_SPAWN_FAIL_DELAY_SECONDS"] = "0"
        env["PYTHONPATH"] = str(PROJECT_ROOT)
        env.update(extra_env or {})
        self._env = env
        self.proc = None

    def start(self) -> "_Server":
        import subprocess
        import sys

        self.proc = subprocess.Popen(
            [
                sys.executable,
                "-m",
                "uvicorn",
                "app.main:app",
                "--host",
                "127.0.0.1",
                "--port",
                str(self.port),
                "--log-level",
                "warning",
            ],
            cwd=PROJECT_ROOT,
            env=self._env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
        )
        deadline = time.time() + 30
        while time.time() < deadline:
            if self.proc.poll() is not None:
                out = self.proc.stdout.read().decode(errors="replace")
                raise RuntimeError(f"server exited early:\n{out}")
            try:
                r = httpx.get(f"{self.base_url}/health", timeout=1.0)
                if r.status_code == 200:
                    return self
            except httpx.TransportError:
                time.sleep(0.1)
        raise RuntimeError("server did not start in time")

    def stop(self, timeout: float = 15) -> None:
        if self.proc is None:
            return
        self.proc.terminate()
        try:
            self.proc.wait(timeout=timeout)
        except Exception:  # noqa: BLE001
            self.proc.kill()
            self.proc.wait(timeout=5)
        if self.proc.stdout is not None:
            self.proc.stdout.close()


@pytest.fixture()
def api_factory(tmp_path):
    started: list[_Server] = []

    def make(extra_env: dict[str, str] | None = None) -> _Server:
        srv = _Server(tmp_path / "runs.db", extra_env=extra_env).start()
        started.append(srv)
        return srv

    yield make
    for srv in started:
        srv.stop()


def _wait_status(base: str, run_id: int, want: str, timeout: float = 60) -> dict:
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        r = httpx.get(f"{base}/api/v1/sample-runs/{run_id}", timeout=10)
        assert r.status_code == 200, r.text
        last = r.json()
        if last["status"] == want:
            return last
        time.sleep(0.2)
    raise AssertionError(f"run {run_id} did not reach {want}: {last}")


def _pid_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    # Reap-safe: a zombie child of the (still running) server would still be
    # "alive" from os.kill's point of view; inspect /proc for its state.
    try:
        state = Path(f"/proc/{pid}/stat").read_text().split(") ", 1)[1][0]
        return state != "Z"
    except (OSError, IndexError):
        return False


def test_partial_start_waits_then_fails_and_preserves_other_run(api_factory):
    """Second shard fails to spawn; first is stopped and awaited; a concurrent
    run on the same job keeps writing logs and keeps its own record."""
    base_server = api_factory(
        {
            "SAMPLE_SPAWN_FAIL_AT": "2",
            "SAMPLE_SPAWN_FAIL_DELAY_SECONDS": "1.0",
            "SAMPLE_WORKER_IGNORE_SIGTERM": "1",  # force the SIGKILL escalation
            "SAMPLE_STOP_GRACE_SECONDS": "1",  # keep the test quick
        }
    )
    base = base_server.base_url
    job = "job-partial"

    # A DEBUG window so the healthy run charges quota that must survive.
    r = httpx.post(
        f"{base}/api/v1/debug/sessions",
        json={"job_id": job, "quota_limit": 500, "ttl_seconds": 3600},
        timeout=10,
    )
    assert r.status_code == 201
    session_id = r.json()["id"]

    # Healthy long-running run on the SAME job, started first. It must keep
    # working while the failing start request is stuck waiting on cleanup.
    r = httpx.post(
        f"{base}/api/v1/sample-runs",
        json={
            "job_id": job,
            "processes": 1,
            "lines_per_process": 30,
            "debug_ratio": 1.0,
            "max_delay_seconds": 0.4,
            "seed": 7,
        },
        timeout=10,
    )
    assert r.status_code == 201, r.text
    healthy = r.json()
    assert healthy["status"] == "RUNNING"

    # Failing start: worker #1 is launched, then worker #2's launch fails after
    # a 1s delay. The request must not return until worker #1 has exited.
    result: dict = {}

    def failing_start():
        try:
            rr = httpx.post(
                f"{base}/api/v1/sample-runs",
                json={
                    "job_id": job,
                    "processes": 3,
                    "lines_per_process": 1,
                    "debug_ratio": 1.0,
                    "max_delay_seconds": 0.1,
                },
                timeout=60,
            )
            result["resp"] = rr
        except Exception as exc:  # noqa: BLE001
            result["exc"] = exc

    t = threading.Thread(target=failing_start)
    t.start()

    # While the failing start is still waiting, the healthy run must still be
    # able to write and store logs (ingest endpoint not blocked).
    time.sleep(0.5)
    assert t.is_alive(), "failing start returned before cleanup wait"
    ingest = httpx.post(
        f"{base}/api/v1/logs",
        json={
            "logs": [
                {
                    "job_id": job,
                    "shard_id": "shard-0",
                    "level": "DEBUG",
                    "message": "written while another start waits",
                }
            ]
        },
        timeout=15,
    )
    assert ingest.status_code == 200
    assert ingest.json()["accepted"] == 1, ingest.text

    t.join(timeout=60)
    assert not t.is_alive()
    assert "exc" not in result, result.get("exc")
    rr = result["resp"]
    assert rr.status_code == 500, rr.text
    body = rr.json()["detail"]
    assert body["status"] == "FAILED"
    failed_run_id = body["run_id"]
    assert isinstance(failed_run_id, int)
    assert "injected spawn failure" in body["message"]
    assert "stopped already-started workers" in body["message"]

    # By id: FAILED, reason, finished_at — immediately, not eventually.
    rec = httpx.get(f"{base}/api/v1/sample-runs/{failed_run_id}", timeout=10).json()
    assert rec["status"] == "FAILED"
    assert rec["finished_at"] is not None
    assert "injected spawn failure" in rec["detail"]
    # The launched worker's pid was stopped and reaped before returning.
    launched_pid = rec["pid"]
    assert launched_pid is not None
    assert not _pid_alive(launched_pid), f"worker pid {launched_pid} still alive"

    # No record of the failed run remains RUNNING anywhere.
    listing = httpx.get(f"{base}/api/v1/sample-runs", params={"job_id": job}).json()
    assert [x["status"] for x in listing if x["id"] == failed_run_id] == ["FAILED"]

    # The healthy run finished normally; its record and logs are intact.
    done = _wait_status(base, healthy["id"], "DONE", timeout=90)
    assert done["finished_at"] is not None

    logs = httpx.get(
        f"{base}/api/v1/logs/{job}", params={"include_debug": "true"}, timeout=10
    ).json()
    debug_rows = [x for x in logs["items"] if x["level"] == "DEBUG"]
    assert len(debug_rows) >= 30
    stored = [x for x in debug_rows if x["session_id"] == session_id]
    # The manual in-flight line plus the healthy worker's 1 DEBUG line at minimum.
    assert len(stored) >= 2
    sess = httpx.get(f"{base}/api/v1/debug/sessions/{job}/active", timeout=10).json()
    assert sess["quota_used"] == len(stored)


def test_restart_marks_orphaned_running_as_failed(api_factory):
    """A RUNNING row left by a killed API instance becomes FAILED on restart."""
    srv = api_factory()
    base = srv.base_url
    job = "job-restart"

    r = httpx.post(
        f"{base}/api/v1/debug/sessions",
        json={"job_id": job, "quota_limit": 10, "ttl_seconds": 3600},
        timeout=10,
    )
    assert r.status_code == 201
    session_id = r.json()["id"]

    # Start a long run, let it write some logs and charge quota.
    r = httpx.post(
        f"{base}/api/v1/sample-runs",
        json={
            "job_id": job,
            "processes": 2,
            "lines_per_process": 40,
            "debug_ratio": 1.0,
            "max_delay_seconds": 0.5,
            "seed": 3,
        },
        timeout=10,
    )
    assert r.status_code == 201, r.text
    orphan_id = r.json()["id"]
    assert r.json()["status"] == "RUNNING"

    deadline = time.time() + 30
    rows = []
    while time.time() < deadline:
        rows = httpx.get(
            f"{base}/api/v1/logs/{job}",
            params={"include_debug": "true", "level": "DEBUG"},
            timeout=10,
        ).json()["items"]
        if len(rows) >= 3:
            break
        time.sleep(0.2)
    assert len(rows) >= 3, "orphan run wrote no logs before restart"
    # The run is still writing while we sample, so read quota BEFORE logs:
    # quota only grows with stored rows, guaranteeing charged <= len(rows).
    charged = httpx.get(
        f"{base}/api/v1/debug/sessions/{job}/active", timeout=10
    ).json()["quota_used"]
    rows = httpx.get(
        f"{base}/api/v1/logs/{job}",
        params={"include_debug": "true", "level": "DEBUG"},
        timeout=10,
    ).json()["items"]
    assert len(rows) >= charged >= 3
    stored_ids = {x["id"] for x in rows}
    assert all(x["session_id"] == session_id for x in rows)

    # Simulate a crash: SIGKILL the API with no chance to finalize.
    srv.proc.kill()
    srv.proc.wait(timeout=10)
    assert srv.proc.returncode != 0

    # Restart the same instance/deployment (same DB).
    srv2 = api_factory()
    base2 = srv2.base_url

    # Reconciliation happens during start-up, below uvicorn's serving lifespan;
    # by the time /health answers it is already done.
    rec = httpx.get(f"{base2}/api/v1/sample-runs/{orphan_id}", timeout=10).json()
    assert rec["status"] == "FAILED"
    assert rec["finished_at"] is not None
    assert "restarted" in rec["detail"]
    # The old record's creation time and the failure's finish time are sane.
    assert rec["created_at"] < rec["finished_at"]

    # Previously stored logs and the quota they charged are untouched.
    logs = httpx.get(
        f"{base2}/api/v1/logs/{job}",
        params={"include_debug": "true", "level": "DEBUG"},
        timeout=10,
    ).json()
    now_ids = {x["id"] for x in logs["items"]}
    assert stored_ids.issubset(now_ids)
    assert all(x["session_id"] == session_id for x in logs["items"])
    sess = httpx.get(f"{base2}/api/v1/debug/sessions/{job}/active", timeout=10).json()
    # Quota is conserved exactly: every stored DEBUG row was charged once.
    assert sess["quota_used"] == len(logs["items"]) >= charged


def test_restart_preserves_existing_terminal_runs(api_factory):
    """Finalized DONE/FAILED records are not rewritten by reconciliation."""
    srv = api_factory()
    base = srv.base_url
    job = "job-terminal"

    r = httpx.post(
        f"{base}/api/v1/sample-runs",
        json={
            "job_id": job,
            "processes": 1,
            "lines_per_process": 2,
            "debug_ratio": 0.0,
            "max_delay_seconds": 0.1,
            "seed": 1,
        },
        timeout=10,
    )
    assert r.status_code == 201
    done_id = r.json()["id"]
    done = _wait_status(base, done_id, "DONE", timeout=60)
    done_finished = done["finished_at"]

    # Also a FAILED record from the partial-launch path, in the same DB but a
    # process whose Nth spawn attempt is injected to fail. With N=2 the first
    # worker launches, the second fails, and the first is stopped and awaited.
    srv.proc.kill()
    srv.proc.wait(timeout=10)
    srv_fail = api_factory({"SAMPLE_SPAWN_FAIL_AT": "2"})
    base = srv_fail.base_url
    r = httpx.post(
        f"{base}/api/v1/sample-runs",
        json={
            "job_id": job,
            "processes": 2,
            "lines_per_process": 1,
            "debug_ratio": 0.0,
            "max_delay_seconds": 0.1,
        },
        timeout=30,
    )
    assert r.status_code == 500, r.text
    failed_id = r.json()["detail"]["run_id"]
    failed = httpx.get(f"{base}/api/v1/sample-runs/{failed_id}", timeout=10).json()
    assert failed["status"] == "FAILED"
    failed_finished = failed["finished_at"]

    srv_fail.proc.kill()
    srv_fail.proc.wait(timeout=10)
    srv2 = api_factory()
    base2 = srv2.base_url

    again = httpx.get(f"{base2}/api/v1/sample-runs/{done_id}", timeout=10).json()
    assert again["status"] == "DONE"
    assert again["finished_at"] == done_finished
    assert "restarted" not in (again["detail"] or "")

    again_failed = httpx.get(
        f"{base2}/api/v1/sample-runs/{failed_id}", timeout=10
    ).json()
    assert again_failed["status"] == "FAILED"
    assert again_failed["finished_at"] == failed_finished
    assert "restarted" not in (again_failed["detail"] or "")
