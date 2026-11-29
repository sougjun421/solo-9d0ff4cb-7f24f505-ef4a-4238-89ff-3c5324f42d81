"""Runtime configuration, driven entirely by environment variables."""
from __future__ import annotations

import os
from functools import lru_cache


class Settings:
    def __init__(self) -> None:
        # docker-compose sets DATABASE_URL=postgresql+psycopg://...
        # Local self-tests use sqlite:///./data/app.db
        self.database_url = os.getenv("DATABASE_URL", "sqlite:///./data/app.db")
        # Fail every Nth accepted DEBUG insert (0 disables). Test-only fault
        # injection, used to prove "入库失败不扣额".
        self.fail_every_nth_debug = int(os.getenv("FAIL_EVERY_NTH_DEBUG", "0"))
        # Fail the launch of the Nth sample shard process of one start request
        # (1-based, 0 disables). Test-only fault injection used to prove
        # partial-start cleanup. It raises from Popen, exactly like an OS-level
        # fork/exec failure, so nothing is spawned for that shard.
        self.sample_spawn_fail_at = int(os.getenv("SAMPLE_SPAWN_FAIL_AT", "0"))
        # Test-only: delay before the injected launch failure, so a previously
        # launched worker has time to become observably live.
        self.sample_spawn_fail_delay_seconds = float(
            os.getenv("SAMPLE_SPAWN_FAIL_DELAY_SECONDS", "0")
        )
        # When a partial start fails, already-launched workers are SIGTERMed.
        # This bounds how long the start request waits for them to actually
        # exit before escalating to SIGKILL. (The worker-side test switch
        # SAMPLE_WORKER_IGNORE_SIGTERM is read by sample/worker.py itself.)
        self.sample_stop_grace_seconds = float(
            os.getenv("SAMPLE_STOP_GRACE_SECONDS", "5")
        )


@lru_cache
def get_settings() -> Settings:
    return Settings()
