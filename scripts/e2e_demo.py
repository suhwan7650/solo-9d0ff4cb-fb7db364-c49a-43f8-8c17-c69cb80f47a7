"""End-to-end drill against a REAL uvicorn process over HTTP.

Scenarios covered (all driven through the public HTTP API, not in-process):
  1. v1/v2 reads of the same legacy row show the two different shapes.
  2. Both versions are writable during migration; storage stays v2.
  3. Decommission is refused (409) while legacy rows remain, names listed.
  4. Batched migration runs concurrently with v1/v2 writers and never
     clobbers a concurrently written new config (optimistic resource_version).
  5. The process is KILLED mid-migration; a fresh process resumes from
     SQLite state and finishes the remaining rows.
  6. Decommission then succeeds; a late v1 write is rejected (410) while
     v1 reads and v2 writes keep working.
  7. /docs and /openapi.json are served.
  8. Daily ledger: old migration-run details are folded into per-UTC-day
     totals (latest 20 details retained), queries count each batch once
     while rollup is running, and a restart resumes the rollup where it
     stopped.

Usage: .venv/bin/python scripts/e2e_demo.py
"""
from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import threading
import time
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parent.parent
DB = ROOT / "data" / "e2e.db"
PORT = 8010
BASE = f"http://127.0.0.1:{PORT}"
VENV_PY = str(ROOT / ".venv" / "bin" / "python")

PASS = "\033[92mPASS\033[0m"
FAIL = "\033[91mFAIL\033[0m"
results: list[tuple[str, bool, str]] = []


def check(name: str, ok: bool, detail: str = "") -> None:
    results.append((name, ok, detail))
    print(f"[{PASS if ok else FAIL}] {name}" + (f" — {detail}" if detail else ""))
    if not ok:
        raise AssertionError(name)


def step(title: str) -> None:
    print("\n" + "=" * 72 + f"\n{title}\n" + "=" * 72)


def wait_healthy(timeout: float = 20.0) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            if httpx.get(f"{BASE}/healthz", timeout=1.0).status_code == 200:
                return
        except httpx.TransportError:
            time.sleep(0.2)
    raise RuntimeError("server did not become healthy")


def start_server(autostart: int, rollup_batch: int = 100,
                 rollup_autostart: int = 1) -> subprocess.Popen:
    env = dict(os.environ, DRAIN_DB_PATH=str(DB),
               MIGRATION_AUTOSTART=str(autostart),
               MIGRATION_INTERVAL="0.2", MIGRATION_BATCH_SIZE="2",
               ROLLUP_AUTOSTART=str(rollup_autostart),
               ROLLUP_BATCH_SIZE=str(rollup_batch))
    log = open(f"/tmp/e2e-uvicorn-{autostart}.log", "w")
    proc = subprocess.Popen(
        [VENV_PY, "-m", "uvicorn", "app.main:app",
         "--host", "127.0.0.1", "--port", str(PORT)],
        cwd=ROOT, env=env, stdout=log, stderr=subprocess.STDOUT,
    )
    wait_healthy()
    return proc


def stop_server(proc: subprocess.Popen) -> None:
    proc.send_signal(signal.SIGTERM)
    proc.wait(timeout=10)


def v1_payload(name: str, cap: int) -> dict:
    return {
        "apiVersion": "drain.platform.example.com/v1",
        "kind": "NodeDrainPolicy",
        "metadata": {"name": name},
        "spec": {
            "nodeSelector": {"pool": "edge"},
            "maxWaitSeconds": cap,
            "drainConfig": {"gracePeriodSeconds": 30, "forceAfterGrace": False},
            "evictPVCs": True,
        },
    }


def v2_payload(name: str, cap: int) -> dict:
    return {
        "apiVersion": "drain.platform.example.com/v2",
        "kind": "NodeDrainPolicy",
        "metadata": {"name": name},
        "spec": {
            "nodeSelector": {"pool": "gpu"},
            "drainConfig": {
                "maxWaitSeconds": cap,
                "gracePeriodSeconds": 45,
                "forceAfterGrace": False,
            },
            "evictPVCs": True,
        },
    }


def main() -> int:
    if DB.exists():
        DB.unlink()
    for suffix in ("-wal", "-shm"):
        p = Path(str(DB) + suffix)
        if p.exists():
            p.unlink()

    # Fresh seed: 6 legacy + 1 v2.
    subprocess.run([VENV_PY, "seed.py", "--reset", "--db", str(DB)],
                   cwd=ROOT, check=True, capture_output=True)

    step("1) 启动服务（后台迁移先关闭，便于手工演示分批）")
    proc = start_server(autostart=0)
    try:
        step("2) 双版本读：同一旧策略的 v1 / v2 形态")
        r1 = httpx.get(f"{BASE}/api/v1/nodedrainpolicies/drain-pool-edge").json()
        r2 = httpx.get(f"{BASE}/api/v2/nodedrainpolicies/drain-pool-edge").json()
        check("v1 读：等待上限在 spec 顶层",
              r1["spec"]["maxWaitSeconds"] == 120
              and "maxWaitSeconds" not in r1["spec"]["drainConfig"])
        check("v2 读：等待上限在 drainConfig 内（待迁行也输出 v2 形态）",
              "maxWaitSeconds" not in r2["spec"]
              and r2["spec"]["drainConfig"]["maxWaitSeconds"] == 120
              and r2["isLegacy"] is True)

        step("3) 迁移期两版都能写，落库统一 v2")
        r = httpx.post(f"{BASE}/api/v1/nodedrainpolicies",
                       json=v1_payload("written-via-v1", 222))
        check("v1 写入 201 且存储为 v2",
              r.status_code == 201
              and "maxWaitSeconds" not in r.json()["spec"]
              and r.json()["spec"]["drainConfig"]["maxWaitSeconds"] == 222
              and r.json()["isLegacy"] is False,
              f"status={r.status_code}")
        r = httpx.post(f"{BASE}/api/v2/nodedrainpolicies",
                       json=v2_payload("written-via-v2", 333))
        check("v2 写入 201", r.status_code == 201
              and r.json()["spec"]["drainConfig"]["maxWaitSeconds"] == 333)
        # v2 endpoint must reject the old top-level shape.
        bad = v2_payload("bad-shape", 1)
        bad["spec"]["maxWaitSeconds"] = 1
        r = httpx.post(f"{BASE}/api/v2/nodedrainpolicies", json=bad)
        check("v2 拒绝顶层 maxWaitSeconds 旧形态", r.status_code == 422)

        step("4) 还有旧格式策略时，停用被拒绝并列出清单")
        r = httpx.post(f"{BASE}/admin/decommission/legacy")
        body = r.json()
        check("停用返回 409 且列出 6 条旧策略",
              r.status_code == 409 and body["count"] == 6
              and body["legacyPolicies"][0] == "drain-critical",
              json.dumps(body, ensure_ascii=False))
        check("闸口仍保持开启",
              httpx.get(f"{BASE}/admin/decommission/status").json()
              ["legacyWriteAllowed"] is True)

        step("5) 分批迁移 + 并发改写（资源版本乐观锁保护新配置）")
        # Start the background worker, then hammer the API while it batches.
        httpx.post(f"{BASE}/admin/migration/start", params={"batchSize": 2})
        stop_spinners = threading.Event()
        write_errors: list[str] = []

        def writer(version: str) -> None:
            i = 0
            while not stop_spinners.is_set():
                name = f"live-{version}-{i}"
                payload = (v1_payload if version == "v1" else v2_payload)(name, 400 + i)
                rr = httpx.post(f"{BASE}/api/{version}/nodedrainpolicies", json=payload)
                if rr.status_code != 201:
                    write_errors.append(f"{version} {name}: {rr.status_code} {rr.text}")
                i += 1
                time.sleep(0.01)

        threads = [threading.Thread(target=writer, args=("v1",)),
                   threading.Thread(target=writer, args=("v2",))]
        for t in threads:
            t.start()

        # Also keep re-writing a legacy row concurrently with the batches.
        def legacy_rewriter() -> None:
            cap = 900
            while not stop_spinners.is_set():
                rr = httpx.put(f"{BASE}/api/v2/nodedrainpolicies/drain-zone-a",
                               json=v2_payload("drain-zone-a", cap))
                if rr.status_code not in (200, 404):
                    write_errors.append(f"rewrite: {rr.status_code} {rr.text}")
                cap += 1
                time.sleep(0.01)
        threads.append(threading.Thread(target=legacy_rewriter))
        threads[-1].start()

        # Drive a couple of manual batches in parallel with the worker.
        time.sleep(0.4)
        rb = httpx.post(f"{BASE}/admin/migration/batch", params={"batchSize": 2})
        check("手工批次返回结构正确",
              rb.status_code == 200 and set(rb.json()) >=
              {"migrated", "conflicts", "remainingLegacy", "running"})
        time.sleep(0.6)
        stop_spinners.set()
        for t in threads:
            t.join(timeout=5)
        check("并发期间所有写入均成功", write_errors == [], str(write_errors[:3]))

        # The concurrently rewritten legacy row must keep the newest cap.
        zone = httpx.get(f"{BASE}/api/v2/nodedrainpolicies/drain-zone-a").json()
        check("并发改写的新配置未被迁移批次覆盖",
              zone["isLegacy"] is False and zone["spec"]["drainConfig"]
              ["maxWaitSeconds"] >= 900,
              f"final cap={zone['spec']['drainConfig']['maxWaitSeconds']}")

        legacy_left = httpx.get(f"{BASE}/admin/decommission/status").json()
        print(f"    当前剩余旧格式策略: {legacy_left['legacyPolicyCount']} "
              f"{legacy_left['legacyPolicies']}")

        step("6) 迁移未完成时杀掉进程，重启后续迁")
        # Pause the worker so some legacy rows survive the kill (if already
        # zero, seed a few more legacy rows to make the restart meaningful).
        httpx.post(f"{BASE}/admin/migration/pause")
        status = httpx.get(f"{BASE}/admin/decommission/status").json()
        if status["legacyPolicyCount"] == 0:
            for i in range(3):
                subprocess.run(
                    [VENV_PY, "scripts/add_legacy_policy.py",
                     f"extra-legacy-{i}", "500", "--db", str(DB)],
                    cwd=ROOT, check=True, capture_output=True)
        before = httpx.get(f"{BASE}/admin/decommission/status").json()
        check("重启前确有未迁旧策略", before["legacyPolicyCount"] > 0,
              f"{before['legacyPolicyCount']} 条")
        stop_server(proc)
        proc = None

        proc = start_server(autostart=1)  # fresh process, same DB file
        deadline = time.time() + 15
        remaining = -1
        while time.time() < deadline:
            remaining = httpx.get(f"{BASE}/admin/decommission/status").json()[
                "legacyPolicyCount"]
            if remaining == 0:
                break
            time.sleep(0.25)
        check("重启后自动续迁并清零旧格式策略", remaining == 0,
              f"remaining={remaining}")
        rows = httpx.get(f"{BASE}/api/v2/nodedrainpolicies").json()
        check("全部行存储均为 v2 形态",
              all("maxWaitSeconds" not in r["spec"]
                  and r["spec"]["drainConfig"]["maxWaitSeconds"] >= 1
                  for r in rows),
              f"{len(rows)} rows")
        check("迁移审计记录已落库",
              len(httpx.get(f"{BASE}/admin/migration/status").json()["runs"]) > 0)

        step("7) 清零后停用旧版入口")
        r = httpx.post(f"{BASE}/admin/decommission/legacy")
        check("停用成功", r.status_code == 200
              and r.json()["legacyWriteAllowed"] is False, r.text)

        step("8) 迟到的旧版写入被拒绝；v1 读 / v2 写照常")
        r = httpx.post(f"{BASE}/api/v1/nodedrainpolicies",
                       json=v1_payload("late-v1-write", 111))
        check("停用后 v1 POST 返回 410",
              r.status_code == 410
              and r.json()["error"] == "LegacyEntryDecommissioned", r.text)
        r = httpx.put(f"{BASE}/api/v1/nodedrainpolicies/drain-critical",
                      json=v1_payload("drain-critical", 111))
        check("停用后 v1 PUT 同样返回 410", r.status_code == 410)
        check("迟到写入确实未落库",
              httpx.get(f"{BASE}/api/v2/nodedrainpolicies/late-v1-write")
              .status_code == 404)
        check("v1 读仍然可用",
              httpx.get(f"{BASE}/api/v1/nodedrainpolicies/drain-critical")
              .status_code == 200)
        r = httpx.post(f"{BASE}/api/v2/nodedrainpolicies",
                       json=v2_payload("after-cutoff-v2", 555))
        check("v2 写仍然可用", r.status_code == 201
              and r.json()["spec"]["drainConfig"]["maxWaitSeconds"] == 555)

        step("9) /docs 与 OpenAPI 文档")
        check("/docs 可访问", httpx.get(f"{BASE}/docs").status_code == 200)
        spec = httpx.get(f"{BASE}/openapi.json").json()
        paths = set(spec["paths"])
        check("OpenAPI 包含 v1/v2 与 admin 路由",
              {"/api/v1/nodedrainpolicies", "/api/v2/nodedrainpolicies",
               "/admin/migration/batch", "/admin/decommission/legacy"} <= paths,
              f"{len(paths)} paths")
        check("OpenAPI 包含日账归并路由",
              {"/admin/migration/ledger/daily",
               "/admin/migration/rollup",
               "/admin/migration/rollup/status"} <= paths)

        step("10) 日账：旧明细按 UTC 日归并，保留最近 20 条明细（迁移暂停期同样可归并）")
        # Deterministic window: restart once with the background rollup
        # switched off; the policy migration stays paused as well, proving
        # rollup is driven independently and still works via manual batches.
        stop_server(proc)
        proc = start_server(autostart=0, rollup_batch=100,
                            rollup_autostart=0)
        httpx.post(f"{BASE}/admin/migration/pause")

        # 3 UTC 天、共 75 条历史批次明细（直插，API 无法补历史时间戳）。
        for day, count in (("2026-12-03", 25), ("2026-12-04", 25),
                           ("2026-12-05", 25)):
            subprocess.run(
                [VENV_PY, "scripts/seed_ledger_runs.py", str(count),
                 "--day", day, "--db", str(DB)],
                cwd=ROOT, check=True, capture_output=True)

        def ledger(day):
            r = httpx.get(f"{BASE}/admin/migration/ledger/daily",
                          params={"day": day})
            assert r.status_code == 200, r.text
            return r.json()[0]

        before = {d: ledger(d) for d in ("2026-12-03", "2026-12-04", "2026-12-05")}
        check("归并前日账四指标齐全且全部来自明细",
              all(e["rolledUpBatches"] == 0 and e["detailBatches"] == e["batches"]
                  and {"batches", "candidates", "migrated", "conflicts"} <= set(e)
                  for e in before.values())
              and sum(e["batches"] for e in before.values()) == 75)
        check("后台归并关闭时明细不会被自动折叠",
              httpx.get(f"{BASE}/admin/migration/rollup/status").json()[
                  "rowsRolledUp"] == 0)

        # Eligible count is dynamic: earlier migration steps also left
        # migration_runs rows (e.g. today's batches); the window always keeps
        # exactly the newest 20 details regardless.
        pending = httpx.get(f"{BASE}/admin/migration/rollup/status").json()[
            "pendingCandidates"]
        check("保留窗口之外存在待归并旧明细", pending >= 55, f"pending={pending}")
        r = httpx.post(f"{BASE}/admin/migration/rollup")  # 默认每事务 100 条
        body = r.json()
        check("一次事务清空待归并明细且保留最近 20 条窗口",
              r.status_code == 200 and body["rolledUp"] == pending
              and body["remaining"] == 0 and body["rolledUp"] <= 100,
              json.dumps(body))
        after = {d: ledger(d) for d in before}
        check("归并前后每日批次数/候选/迁成/冲突完全一致（不重不漏）",
              all(after[d]["batches"] == before[d]["batches"]
                  and after[d]["candidates"] == before[d]["candidates"]
                  and after[d]["migrated"] == before[d]["migrated"]
                  and after[d]["conflicts"] == before[d]["conflicts"]
                  for d in before))
        # The newest 20 details all belong to the last seeded day (12-05), so
        # that day keeps 20 live details and only 5 go into its daily total.
        check("前两天全部归并；最后一天仅窗口外 5 条归并、窗口 20 条留明细",
              all(after[d]["detailBatches"] == 0 for d in
                  ("2026-12-03", "2026-12-04"))
              and after["2026-12-05"]["rolledUpBatches"] == 5
              and after["2026-12-05"]["detailBatches"] == 20
              and sum(after[d]["rolledUpBatches"] for d in after) == 55
              and len(httpx.get(f"{BASE}/admin/migration/status").json()[
                  "runs"]) == 20)
        listing = httpx.get(f"{BASE}/admin/migration/ledger/daily").json()
        listed_days = [e["day"] for e in listing]
        check("无参数按日期新到旧列出全部日账",
              listed_days == sorted(listed_days, reverse=True)
              and {"2026-12-03", "2026-12-04", "2026-12-05"} <= set(listed_days),
              str(listed_days[:6]))
        check("无记录日期 404、坏日期 400",
              httpx.get(f"{BASE}/admin/migration/ledger/daily",
                        params={"day": "2000-01-01"}).status_code == 404
              and httpx.get(f"{BASE}/admin/migration/ledger/daily",
                            params={"day": "not-a-date"}).status_code == 400)
        check("每事务上限 100：batchSize=101 被 422 拒绝",
              httpx.post(f"{BASE}/admin/migration/rollup",
                         params={"batchSize": 101}).status_code == 422)
        # Migration stays paused; manual migration batches still work.
        mb = httpx.post(f"{BASE}/admin/migration/batch",
                        params={"batchSize": 1}).json()
        check("迁移暂停期间手工迁批照常可用",
              mb["remainingLegacy"] == 0 and mb["running"] is False)

        step("11) 归并进行中持续查账：任意时刻合计恒定")
        # 再造 130 条跨天旧明细，分小批归并，期间并发轮询日账。
        for day, count in (("2026-11-30", 60), ("2026-12-01", 70)):
            subprocess.run(
                [VENV_PY, "scripts/seed_ledger_runs.py", str(count),
                 "--day", day, "--db", str(DB)],
                cwd=ROOT, check=True, capture_output=True)
        expected = {d: ledger(d) for d in ("2026-11-30", "2026-12-01")}
        check("新明细归并前完整可查",
              expected["2026-11-30"]["batches"] == 60
              and expected["2026-12-01"]["batches"] == 70)
        pending_130 = httpx.get(f"{BASE}/admin/migration/rollup/status").json()[
            "pendingCandidates"]
        check("130 条新明细推高待归并数", pending_130 >= 110,
              f"pending={pending_130}")
        poll_errors: list[str] = []
        stop_poll = threading.Event()

        def poll_ledger() -> None:
            while not stop_poll.is_set():
                for d in expected:
                    got = ledger(d)
                    if (got["batches"], got["candidates"], got["migrated"],
                            got["conflicts"]) != (
                            expected[d]["batches"], expected[d]["candidates"],
                            expected[d]["migrated"], expected[d]["conflicts"]):
                        poll_errors.append(f"{d}: {got}")
                time.sleep(0.005)

        pt = threading.Thread(target=poll_ledger)
        pt.start()
        # Explicit transactions of at most 30 rows each drain every eligible
        # detail; the retention window keeps the newest 20 as live rows.
        rolled_total = 0
        for _ in range(8):
            rr = httpx.post(f"{BASE}/admin/migration/rollup",
                            params={"batchSize": 30})
            assert rr.status_code == 200, rr.text
            rolled_total += rr.json()["rolledUp"]
            time.sleep(0.02)
        stop_poll.set()
        pt.join(timeout=5)
        check("归并过程中每日合计始终恒定（无重复计数/无丢失）",
              poll_errors == [], str(poll_errors[:3]))
        check("分批归并每事务不超过 30 条且最终清零待归并",
              rolled_total == pending_130 and rolled_total > 100
              and httpx.get(f"{BASE}/admin/migration/rollup/status").json()[
                  "pendingCandidates"] == 0, f"rolled={rolled_total}")

        step("12) 归并中断后重启，新进程接着归并（沿用同一数据卷）")
        # 灌入足够多的旧明细，在自动归并跑完之前 SIGTERM 杀掉进程。
        for day in ("2026-11-27", "2026-11-28", "2026-11-29"):
            subprocess.run(
                [VENV_PY, "scripts/seed_ledger_runs.py", "40",
                 "--day", day, "--db", str(DB)],
                cwd=ROOT, check=True, capture_output=True)
        pending_before = httpx.get(
            f"{BASE}/admin/migration/rollup/status").json()["pendingCandidates"]
        check("重启前确有待归并旧明细", pending_before >= 100,
              f"pending={pending_before}")
        stop_server(proc)
        proc = None

        # 新进程、同一 SQLite 文件；小批量多事务，启动即自动续跑。
        proc = start_server(autostart=1, rollup_batch=25)
        deadline = time.time() + 20
        pending = -1
        while time.time() < deadline:
            pending = httpx.get(f"{BASE}/admin/migration/rollup/status"
                                ).json()["pendingCandidates"]
            if pending == 0:
                break
            time.sleep(0.25)
        check("重启后自动续跑完所有待归并明细", pending == 0, f"pending={pending}")
        check("最近20条明细始终保留、更早的全部进日合计",
              len(httpx.get(f"{BASE}/admin/migration/status").json()["runs"]) == 20)
        # Newest 20 details are all 11-29 rows; the older two days (and the
        # other 20 rows of 11-29) are folded into their UTC-day totals.
        for day in ("2026-11-27", "2026-11-28"):
            e = ledger(day)
            check(f"{day} 日账为 40 批且全部已归并",
                  e["batches"] == 40 and e["rolledUpBatches"] == 40
                  and e["detailBatches"] == 0, json.dumps(e))
        last = ledger("2026-11-29")
        check("2026-11-29 共 40 批：20 条已归并 + 20 条保留为明细，不重不漏",
              last["batches"] == 40 and last["rolledUpBatches"] == 20
              and last["detailBatches"] == 20, json.dumps(last))
    finally:
        if proc is not None:
            stop_server(proc)

    step("实测汇总")
    for name, ok, detail in results:
        print(f"  [{PASS if ok else FAIL}] {name}")
    return 0 if all(ok for _, ok, _ in results) else 1


if __name__ == "__main__":
    sys.exit(main())
