"""Daily ledger rollup: retention window, batching, combined queries, resume.

Covers the duty-handoff requirements:
* the latest 20 migration-run details always stay as per-batch rows;
* older details are folded into per-UTC-day totals, <= 100 rows per tx;
* daily queries count each batch exactly once, merged or not;
* rollup keeps running while the policy migration is paused;
* progress is durable: a fresh worker resumes after a restart mid-rollup;
* totals and detail cleanup commit atomically.
"""
from __future__ import annotations

import threading
import time

from app import db, repository
from app.worker import MigrationWorker

RETENTION = repository.DETAIL_RETENTION  # 20
CAP = 100


def _insert_runs(count: int, day: str, *, start_id: int | None = None) -> None:
    """Insert bare migration_runs rows stamped on one UTC day."""
    with db.write_tx() as conn:
        for i in range(count):
            hour = (i % 14) + 8
            stamp = f"{day}T{hour:02d}:{(i * 7) % 60:02d}:00+00:00"
            candidates = 1 + (i % 3)
            migrated = max(0, candidates - (1 if i % 4 == 0 else 0))
            conn.execute(
                "INSERT INTO migration_runs (kind, candidates, migrated, "
                "conflicts, remaining, finished_at) "
                "VALUES ('batch', ?, ?, ?, 0, ?)",
                (candidates, migrated, candidates - migrated, stamp),
            )


def _runs_count(conn) -> int:
    return conn.execute("SELECT COUNT(*) AS c FROM migration_runs").fetchone()["c"]


def _expected_totals(conn, day: str) -> tuple[int, int, int, int]:
    row = conn.execute(
        "SELECT COUNT(*) AS batches, SUM(candidates) AS candidates, "
        "SUM(migrated) AS migrated, SUM(conflicts) AS conflicts "
        "FROM migration_runs WHERE substr(finished_at, 1, 10) = ?",
        (day,),
    ).fetchone()
    return (row["batches"], row["candidates"] or 0,
            row["migrated"] or 0, row["conflicts"] or 0)


# --------------------------------------------------------------------------- #

def test_nothing_rolled_up_until_more_than_retention_rows_exist(client):
    _insert_runs(RETENTION, "2026-12-01")
    r = client.post("/admin/migration/rollup")
    assert r.status_code == 200
    assert r.json()["rolledUp"] == 0
    with db.read_tx() as conn:
        assert _runs_count(conn) == RETENTION
        assert repository.count_rollup_candidates(conn) == 0


def test_latest_retention_details_are_always_kept(client):
    _insert_runs(RETENTION + 25, "2026-12-01")
    r = client.post("/admin/migration/rollup", params={"batchSize": 100})
    assert r.json()["rolledUp"] == 25
    with db.read_tx() as conn:
        # Exactly the newest 20 details survive, and they are the highest ids.
        assert _runs_count(conn) == RETENTION
        ids = [r["id"] for r in conn.execute(
            "SELECT id FROM migration_runs ORDER BY id").fetchall()]
        assert ids == list(range(26, 46))


def test_rollup_totals_and_delete_commit_together_and_match_details(client):
    day = "2026-12-01"
    _insert_runs(RETENTION + 30, day)
    with db.read_tx() as conn:
        expected = _expected_totals(conn, day)

    r = client.post("/admin/migration/rollup")
    assert r.status_code == 200
    body = r.json()
    assert body["rolledUp"] == 30
    assert body["days"] == [day]
    assert body["remaining"] == 0

    with db.read_tx() as conn:
        # The 30 folded rows live in the daily total; 20 details remain.
        assert _runs_count(conn) == RETENTION
        rollup = dict(conn.execute(
            "SELECT * FROM migration_daily_rollups WHERE day=?", (day,)
        ).fetchone())
        assert rollup["batches"] == 30
        state = repository.get_rollup_state(conn)
        assert state["rows_rolled_up"] == 30
        assert state["last_day"] == day

    # Daily ledger merges rolled-up total + surviving same-day details once.
    ledger = client.get("/admin/migration/ledger/daily", params={"day": day}).json()[0]
    assert (ledger["batches"], ledger["candidates"],
            ledger["migrated"], ledger["conflicts"]) == expected
    assert ledger["rolledUpBatches"] == 30
    assert ledger["detailBatches"] == 20


def test_each_transaction_processes_at_most_100_rows(client):
    day = "2026-12-01"
    _insert_runs(RETENTION + 250, day)  # 250 eligible
    r = client.post("/admin/migration/rollup")  # default batchSize=100
    assert r.json()["rolledUp"] == 100
    assert r.json()["remaining"] == 150
    with db.read_tx() as conn:
        assert _runs_count(conn) == 20 + 150  # window + still-pending details
        assert repository.count_rollup_candidates(conn) == 150

    # Two more transactions drain the rest; window stays at 20.
    client.post("/admin/migration/rollup")
    last = client.post("/admin/migration/rollup").json()
    assert last["rolledUp"] == 50 and last["remaining"] == 0
    with db.read_tx() as conn:
        assert _runs_count(conn) == RETENTION
        total = conn.execute(
            "SELECT batches FROM migration_daily_rollups WHERE day=?", (day,)
        ).fetchone()["batches"]
        assert total == 250


def test_multi_day_rollup_groups_by_utc_day(client):
    day1, day2, day3 = "2026-11-29", "2026-11-30", "2026-12-01"
    for day in (day1, day2, day3):
        _insert_runs(15, day)
    with db.read_tx() as conn:
        expected = {d: _expected_totals(conn, d) for d in (day1, day2, day3)}

    r = client.post("/admin/migration/rollup")
    assert r.json()["rolledUp"] == 45 - RETENTION  # 25 eligible
    rows = client.get("/admin/migration/ledger/daily").json()
    by_day = {row["day"]: row for row in rows}
    assert list(by_day) == [day3, day2, day1]  # newest first
    for day in (day1, day2, day3):
        got = by_day[day]
        assert (got["batches"], got["candidates"], got["migrated"],
                got["conflicts"]) == expected[day]
        assert got["rolledUpBatches"] + got["detailBatches"] == got["batches"]


def test_rollup_runs_while_migration_is_paused(tmp_db):
    day = "2026-12-02"
    _insert_runs(RETENTION + 40, day)
    # Migration explicitly paused (and no legacy rows anyway).
    with db.write_tx() as conn:
        repository.set_migration_running(conn, False)

    w = MigrationWorker(tmp_db)
    w.interval = 0.02
    w.rollup_batch_size = 10
    w.rollup_enabled = True  # fixture disables autostart for deterministic API tests
    w.start()
    try:
        deadline = time.time() + 10
        while time.time() < deadline:
            with db.read_tx() as conn:
                if repository.count_rollup_candidates(conn) == 0:
                    break
            time.sleep(0.03)
        with db.read_tx() as conn:
            assert repository.count_rollup_candidates(conn) == 0
            assert _runs_count(conn) == RETENTION
            assert conn.execute(
                "SELECT batches FROM migration_daily_rollups WHERE day=?", (day,)
            ).fetchone()["batches"] == 40
            # Pause flag was never touched by the rollup job.
            assert repository.get_migration_state(conn)["running"] == 0
    finally:
        w.stop()


def test_worker_resumes_rollup_after_restart(tmp_db):
    day = "2026-12-03"
    _insert_runs(RETENTION + 75, day)

    # First "process": one small batch then die.
    w1 = MigrationWorker(tmp_db)
    w1.rollup_batch_size = 10
    with db.write_tx() as conn:
        first = repository.rollup_old_runs(conn, 10)
    assert first["rolled_up"] == 10 and first["remaining"] == 65

    # Restart: brand-new worker instance, same DB file, continues the rollup.
    w2 = MigrationWorker(tmp_db)
    w2.interval = 0.02
    w2.rollup_batch_size = 25
    w2.rollup_enabled = True
    w2.start()
    try:
        deadline = time.time() + 10
        while time.time() < deadline:
            with db.read_tx() as conn:
                if repository.count_rollup_candidates(conn) == 0:
                    break
            time.sleep(0.03)
        with db.read_tx() as conn:
            assert repository.count_rollup_candidates(conn) == 0
            assert _runs_count(conn) == RETENTION
            assert conn.execute(
                "SELECT batches FROM migration_daily_rollups WHERE day=?", (day,)
            ).fetchone()["batches"] == 75
            assert repository.get_rollup_state(conn)["rows_rolled_up"] == 75
    finally:
        w2.stop()


def test_ledger_queries_stay_correct_during_concurrent_rollup(client):
    day = "2026-12-04"
    _insert_runs(RETENTION + 120, day)
    with db.read_tx() as conn:
        expected = _expected_totals(conn, day)

    stop = threading.Event()
    errors: list[Exception] = []
    snapshots: list[tuple[int, int]] = []

    def reader() -> None:
        try:
            while not stop.is_set():
                with db.read_tx() as conn:
                    row = conn.execute(
                        # Mirror repository.list_daily_ledger: the rollup row
                        # already carries N batches, so SUM(batches) — not
                        # COUNT(*) — or a whole day would collapse into 1.
                        "SELECT SUM(batches) AS batches, "
                        "COALESCE(SUM(candidates),0) AS candidates, "
                        "COALESCE(SUM(migrated),0) AS migrated, "
                        "COALESCE(SUM(conflicts),0) AS conflicts FROM ("
                        "SELECT day, batches, candidates, migrated, conflicts "
                        "FROM migration_daily_rollups WHERE day=? "
                        "UNION ALL SELECT substr(finished_at,1,10), 1, "
                        "candidates, migrated, conflicts FROM migration_runs "
                        "WHERE substr(finished_at,1,10)=?)",
                        (day, day),
                    ).fetchone()
                    snapshots.append((row["batches"], row["candidates"]))
                time.sleep(0.002)
        except Exception as exc:  # pragma: no cover
            errors.append(exc)

    t = threading.Thread(target=reader)
    t.start()
    # Rollup in small batches while the reader keeps querying both sources.
    for _ in range(6):
        with db.write_tx() as conn:
            repository.rollup_old_runs(conn, 20)
        time.sleep(0.005)
    stop.set()
    t.join(timeout=5)

    assert errors == []
    # Every intermediate snapshot must already equal the final totals:
    # no double counting and no disappearing batches while rollup is running.
    assert snapshots, "reader produced no snapshots"
    assert all((b, c) == (expected[0], expected[1]) for b, c in snapshots), \
        snapshots[:5]
    final = client.get("/admin/migration/ledger/daily", params={"day": day}).json()[0]
    assert (final["batches"], final["candidates"], final["migrated"],
            final["conflicts"]) == expected


def test_unknown_day_returns_404_and_bad_date_returns_400(client):
    r = client.get("/admin/migration/ledger/daily",
                   params={"day": "2026-12-05"})
    assert r.status_code == 404
    assert r.json()["error"] == "NotFound"

    r = client.get("/admin/migration/ledger/daily",
                   params={"day": "2026-12-xx"})
    assert r.status_code == 400


def test_manual_migration_batches_keep_working_during_rollup(client):
    import seed as seed_mod
    seed_mod.main()  # 6 legacy policies
    _insert_runs(RETENTION + 30, "2026-12-06")

    # Interleave rollup transactions with manual migration batches.
    rolled = client.post("/admin/migration/rollup").json()
    assert rolled["rolledUp"] == 30
    batch = client.post("/admin/migration/batch", params={"batchSize": 3}).json()
    assert len(batch["migrated"]) == 3 and batch["remainingLegacy"] == 3

    # The fresh manual batch sits inside the retention window, not rolled up.
    # Each new detail pushes the window's lower boundary forward, so some
    # previously retained details newly become rollup-eligible.
    status = client.get("/admin/migration/status").json()
    assert status["runs"][0]["migrated"] == 3
    pending_after_first = status["rollup"]["pending_candidates"]
    assert pending_after_first >= 1

    remaining = client.post("/admin/migration/batch",
                            params={"batchSize": 10}).json()
    assert remaining["remainingLegacy"] == 0
    # The second new batch pushes at least one more detail out of the window.
    status = client.get("/admin/migration/status").json()
    pending_after_second = status["rollup"]["pending_candidates"]
    assert pending_after_second > pending_after_first

    # A rollup transaction drains every pushed-out detail and leaves the
    # newest 20 (the retention window) untouched.
    drain = client.post("/admin/migration/rollup").json()
    assert drain["rolledUp"] == pending_after_second
    assert drain["remaining"] == 0
    with db.read_tx() as conn:
        assert _runs_count(conn) == RETENTION


def test_rollup_uses_utc_day_not_local_calendar_day(client):
    # 23:30 UTC still belongs to the stamped UTC date, regardless of locale.
    stamp = "2026-12-06T23:30:00+00:00"
    with db.write_tx() as conn:
        for i in range(RETENTION + 1):
            conn.execute(
                "INSERT INTO migration_runs (kind, candidates, migrated, "
                "conflicts, remaining, finished_at) "
                "VALUES ('batch', 2, 2, 0, 0, ?)",
                (stamp,),
            )
    client.post("/admin/migration/rollup")
    rows = client.get("/admin/migration/ledger/daily").json()
    assert [r["day"] for r in rows] == ["2026-12-06"]
    assert rows[0]["batches"] == RETENTION + 1


def test_rollup_endpoint_rejects_batch_over_100(client):
    r = client.post("/admin/migration/rollup", params={"batchSize": 101})
    assert r.status_code == 422
