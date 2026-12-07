"""Background migration worker.

The worker is deliberately dumb about restarts: its only durable state lives
in SQLite (``migration_state`` + the ``is_legacy`` flags, and
``rollup_state`` + the surviving ``migration_runs`` rows).  On startup it
re-reads that state and continues with whatever rows are still legacy /
un-rolled, so a process restart simply resumes both jobs.

Two independent jobs share the one thread:

* the policy migration batch, which only runs while ``migration_state.running``
  says so and legacy rows remain;
* the migration-run detail rollup, which runs regardless of the migration
  pause switch — pausing migration must not stop the daily ledger housekeeping.
"""
from __future__ import annotations

import logging
import os
import threading

from app import db, repository

log = logging.getLogger("migration.worker")

# At most this many old detail rows may be folded away per rollup transaction.
ROLLUP_BATCH_CAP = 100


class MigrationWorker:
    def __init__(self, db_path: str | None = None) -> None:
        self.db_path = db_path or db.get_db_path()
        self.batch_size = int(os.environ.get("MIGRATION_BATCH_SIZE", "2"))
        self.interval = float(os.environ.get("MIGRATION_INTERVAL", "0.25"))
        # Default 100; tests/demo may shrink it to exercise multi-tick resumes.
        self.rollup_batch_size = min(
            ROLLUP_BATCH_CAP,
            int(os.environ.get("ROLLUP_BATCH_SIZE", str(ROLLUP_BATCH_CAP))),
        )
        # The rollup job is enabled by default; test harnesses disable it to
        # keep deterministic control over when details get folded away.
        self.rollup_enabled = os.environ.get("ROLLUP_AUTOSTART", "1") == "1"
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._wake = threading.Event()

    # ------------------------------------------------------------------ #
    def start(self) -> None:
        if self._thread and self._thread.is_alive():
            return
        self._stop.clear()
        self._thread = threading.Thread(
            target=self._run, name="migration-worker", daemon=True
        )
        self._thread.start()
        log.info(
            "migration worker started (batch_size=%s, rollup_batch_size=%s)",
            self.batch_size, self.rollup_batch_size,
        )

    def stop(self, timeout: float = 5.0) -> None:
        self._stop.set()
        self._wake.set()
        if self._thread:
            self._thread.join(timeout=timeout)

    def kick(self) -> None:
        """Wake the loop immediately after a manual start/batch request."""
        self._wake.set()

    # ------------------------------------------------------------------ #
    def _run(self) -> None:
        while not self._stop.is_set():
            self._tick_migration()
            self._tick_rollup()
            self._wake.clear()
            self._wake.wait(timeout=self.interval)

    def _tick_migration(self) -> None:
        try:
            with db.write_tx(self.db_path) as conn:
                state = repository.get_migration_state(conn)
                running = bool(state["running"])
                batch_size = state["batch_size"] or self.batch_size
                if running and repository.count_legacy(conn) > 0:
                    result = repository.batch_migrate(conn, batch_size)
                    log.info(
                        "batch done: migrated=%s conflicts=%s remaining=%s",
                        result["migrated"], result["conflicts"],
                        result["remaining_legacy"],
                    )
                    if result["remaining_legacy"] == 0:
                        repository.set_migration_running(conn, False)
        except Exception:  # pragma: no cover - worker must not die
            log.exception("migration batch failed; will retry")

    def _tick_rollup(self) -> None:
        # Independent of migration_state.running: the daily ledger keeps being
        # consolidated even while the policy migration is paused.
        if not self.rollup_enabled:
            return
        try:
            with db.write_tx(self.db_path) as conn:
                if repository.count_rollup_candidates(conn) == 0:
                    return
                result = repository.rollup_old_runs(conn, self.rollup_batch_size)
                if result["rolled_up"]:
                    log.info(
                        "rollup done: folded=%s days=%s remaining=%s",
                        result["rolled_up"], result["days"], result["remaining"],
                    )
        except Exception:  # pragma: no cover - worker must not die
            log.exception("rollup batch failed; will retry")
