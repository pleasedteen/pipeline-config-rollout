#!/usr/bin/env python3
"""端到端演练 / 自检命令：

    python3 scripts/demo.py

在全新的 runtime/demo 目录中自动拉起 1 个发布控制进程 + 多个工序副本，
用 data/input 下的测试数据完整复现并断言：

  1. v2 配置加载阻塞时，批次切换被两道工序门禁拦截；
  2. 只要两道工序各有一个新鲜的新版副本，其他副本卡在配置加载不影响切换；
  3. 多批次切换、暂停期间按当前版本接单、恢复后推进剩余批次；
  4. 回退后各入口恢复本轮发布前版本；
  5. 任务接单即钉版，暂停/回退/再次发布/进程重启后两道工序仍用接单版本；
  6. 暂停 index 工序制造“工序间积压”，恢复后排空；
  7. kill -9 处理实例后同名重启，遗留认领被恢复、任务接着做完、结果唯一；
  8. kill -9 发布控制进程期间，worker 链直连 SQLite 做完所有已接任务；
     控制进程重启后 CLI/API 可继续操作；
  9. v1/v2/v3 三套配套规则产出可区分的结果；每个任务恰好一份最终结果，
     且可查到 organize / index 各自实际使用的版本。

脚本在 80 秒内跑完，退出码 0 表示全部断言通过。完整报告写入
runtime/demo_report.txt，进程日志在 runtime/demo/logs/。
"""

from __future__ import annotations

import json
import os
import shutil
import socket
import sqlite3
import subprocess
import sys
import time
import traceback
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

try:
    sys.stdout.reconfigure(encoding="utf-8")  # type: ignore[attr-defined]
except Exception:
    pass

from release_system.db import init_db  # noqa: E402

RUNTIME = ROOT / "runtime"
DEMO_DIR = RUNTIME / "demo"
LOG_DIR = DEMO_DIR / "logs"
DB_PATH = DEMO_DIR / "release.db"
WORK_DIR = DEMO_DIR / "work"
REPORT_PATH = RUNTIME / "demo_report.txt"
INPUT_DIR = ROOT / "data" / "input"

FILES_A = ["news_01.txt", "orders.csv"]
FILES_B = ["logs_02.txt", "config_03.ini"]
FILES_ONE = ["news_01.txt"]

CHILD_ENV = {
    **os.environ,
    "PYTHONPATH": str(ROOT),
    "PYTHONUNBUFFERED": "1",
}


# ---------------------------------------------------------------------------
# 报告
# ---------------------------------------------------------------------------

class Reporter:
    def __init__(self) -> None:
        self.lines: List[str] = []
        self.checks = 0
        self.failures: List[str] = []

    def section(self, title: str) -> None:
        bar = "=" * 78
        block = f"\n{bar}\n{title}\n{bar}"
        print(block)
        self.lines.extend(block.splitlines())

    def info(self, msg: str = "") -> None:
        for line in str(msg).splitlines() or [""]:
            print(line)
            self.lines.append(line)

    def check(self, cond: bool, ok_msg: str, fail_msg: Optional[str] = None) -> bool:
        self.checks += 1
        if cond:
            line = f"  [PASS] {ok_msg}"
            print(line)
            self.lines.append(line)
            return True
        msg = fail_msg or ok_msg
        line = f"  [FAIL] {msg}"
        print(line)
        self.lines.append(line)
        self.failures.append(msg)
        return False


# ---------------------------------------------------------------------------
# HTTP 客户端与进程管理
# ---------------------------------------------------------------------------

class Api:
    def __init__(self, base_url: str):
        self.base = base_url.rstrip("/")

    def call(self, method: str, path: str, body: Optional[Dict[str, Any]] = None,
             query: Optional[Dict[str, Any]] = None, timeout: float = 15.0) -> Tuple[int, Any]:
        url = self.base + path
        if query:
            url += "?" + urllib.parse.urlencode({k: v for k, v in query.items() if v is not None})
        data = json.dumps(body, ensure_ascii=False).encode("utf-8") if body is not None else None
        headers = {"Accept": "application/json"}
        if data is not None:
            headers["Content-Type"] = "application/json; charset=utf-8"
        req = urllib.request.Request(url, data=data, method=method, headers=headers)
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                raw = resp.read().decode("utf-8")
                return resp.status, (json.loads(raw) if raw else {})
        except urllib.error.HTTPError as exc:
            try:
                payload = json.loads(exc.read().decode("utf-8"))
            except Exception:
                payload = {}
            return exc.code, payload
        except (urllib.error.URLError, ConnectionError, OSError) as exc:
            return 0, {"_url_error": str(exc)}

    def get(self, path: str, query: Optional[Dict[str, Any]] = None) -> Tuple[int, Any]:
        return self.call("GET", path, query=query)

    def post(self, path: str, body: Optional[Dict[str, Any]] = None) -> Tuple[int, Any]:
        return self.call("POST", path, body=body or {})


class Proc:
    def __init__(self, name: str, cmd: List[str], log_path: Path):
        self.name = name
        self.log_path = log_path
        self.log_fh = log_path.open("wb")
        self.proc = subprocess.Popen(
            cmd, cwd=str(ROOT), env=CHILD_ENV,
            stdout=self.log_fh, stderr=subprocess.STDOUT,
        )

    def alive(self) -> bool:
        return self.proc.poll() is None

    def kill9(self) -> None:
        if self.proc.poll() is None:
            self.proc.kill()
            self.proc.wait(timeout=10)

    def stop(self) -> None:
        if self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=5)
        try:
            self.log_fh.close()
        except Exception:
            pass


def free_port() -> int:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()
    return port


def wait_for(label: str, fn: Callable[[], Any], timeout: float = 20.0,
             interval: float = 0.2) -> Any:
    deadline = time.time() + timeout
    last_err = ""
    while time.time() < deadline:
        try:
            value = fn()
        except Exception as exc:  # noqa: BLE001
            value = None
            last_err = repr(exc)
        if value:
            return value
        time.sleep(interval)
    raise RuntimeError(f"等待条件超时: {label}（最后错误: {last_err or '条件未满足'}）")


def wait_http_ready(api: Api, timeout: float = 12.0) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        status, body = api.get("/api/health")
        if status == 200 and body.get("ok"):
            return True
        time.sleep(0.2)
    return False


def wait_task_done(api: Api, task_id: str, timeout: float = 25.0) -> Dict[str, Any]:
    return wait_task_status(api, task_id, {"done"}, timeout)


def wait_task_status(api: Api, task_id: str, statuses: set[str], timeout: float = 25.0) -> Dict[str, Any]:
    statuses = set(statuses)
    deadline = time.time() + timeout
    while time.time() < deadline:
        status, body = api.get(f"/api/tasks/{urllib.parse.quote(task_id)}")
        if status == 200:
            task = body["task"]
            if task["status"] in statuses or task["status"] == "failed":
                return task
        time.sleep(0.15)
    raise RuntimeError(f"任务 {task_id} 在 {timeout}s 内未进入 {sorted(statuses)}")


def db_snapshot() -> Tuple[List[Tuple[Any, ...]], Dict[str, int]]:
    conn = sqlite3.connect(str(DB_PATH), timeout=10)
    try:
        rows = conn.execute(
            "SELECT id, status, accept_version, org_version_used, idx_version_used FROM tasks"
        ).fetchall()
        result_counts = dict(conn.execute(
            "SELECT task_id, COUNT(*) FROM task_results GROUP BY task_id"
        ).fetchall())
        dup = conn.execute(
            "SELECT task_id, COUNT(*) c FROM task_results GROUP BY task_id HAVING c>1"
        ).fetchall()
        if dup:
            raise AssertionError(f"存在重复最终结果: {dup}")
        return rows, result_counts
    finally:
        conn.close()


def make_worker(procs: List[Proc], name: str, stage: str, instance: str,
                versions: str, load_gate: Optional[str] = None) -> Proc:
    cmd = [
        sys.executable, "-u", "-m", "release_system.worker",
        "--db", str(DB_PATH), "--input-dir", str(INPUT_DIR), "--work-dir", str(WORK_DIR),
        "--stage", stage, "--instance", instance, "--versions", versions,
    ]
    if load_gate:
        cmd += ["--load-gate", load_gate]
    proc = Proc(name, cmd, LOG_DIR / f"{name}.log")
    procs.append(proc)
    return proc


def make_control(procs: List[Proc], port: int, name: str = "control") -> Proc:
    cmd = [
        sys.executable, "-u", "-m", "release_system.control_server",
        "--db", str(DB_PATH), "--input-dir", str(INPUT_DIR),
        "--host", "127.0.0.1", "--port", str(port),
    ]
    proc = Proc(name, cmd, LOG_DIR / f"{name}.log")
    procs.append(proc)
    return proc


def compact_readiness(rd: Dict[str, Any]) -> str:
    lines = [f"目标 {rd['version']} 可切换={rd['can_switch_batch']}"]
    for stage, title in (("organize", "整理"), ("index", "索引")):
        s = rd["stages"][stage]
        pending = ", ".join(f"{p['instance_id']}({p['state']})" for p in s["pending_replicas"]) or "无"
        lines.append(f"  {title}工序 ready=[{', '.join(s['ready_replicas']) or '空'}] pending=[{pending}]")
    return "\n".join(lines)


def run_cli(args: List[str], base_url: str, timeout: float = 25.0) -> subprocess.CompletedProcess:
    env = {**CHILD_ENV, "RELEASE_BASE_URL": base_url}
    return subprocess.run(
        [sys.executable, "-m", "release_system.cli", *args],
        cwd=str(ROOT), env=env, capture_output=True, text=True, timeout=timeout,
    )


# ---------------------------------------------------------------------------
# 主场景
# ---------------------------------------------------------------------------

def run_scenario(rep: Reporter, procs: List[Proc]) -> List[Dict[str, Any]]:
    all_task_ids: List[str] = []

    def submit(api: Api, entry: str, files: List[str], ref: str,
               options: Optional[Dict[str, Any]] = None) -> str:
        status, body = api.post(f"/api/entries/{urllib.parse.quote(entry)}/tasks",
                                 {"files": files, "options": options or {}, "ref": ref})
        if status != 201:
            raise AssertionError(f"提交任务失败 {entry}/{ref}: HTTP {status} {json.dumps(body, ensure_ascii=False)}")
        tid = body["task"]["id"]
        all_task_ids.append(tid)
        return tid

    # -- 0. 干净环境 ---------------------------------------------------------
    rep.section("阶段 0  准备：全新 SQLite、规则包 v1/v2/v3、入口 web/api/ftp/batch")
    if shutil.which("pkill"):
        subprocess.run(["pkill", "-f", "runtime/demo/release.db"], capture_output=True)
        time.sleep(0.4)
    shutil.rmtree(DEMO_DIR, ignore_errors=True)
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    WORK_DIR.mkdir(parents=True, exist_ok=True)
    init_db(DB_PATH)
    rep.info(f"项目根目录 : {ROOT}")
    rep.info(f"演练数据库 : {DB_PATH}")
    rep.info(f"输入测试数据: {INPUT_DIR} -> {sorted(p.name for p in INPUT_DIR.iterdir())}")
    rep.info(f"产物目录   : {WORK_DIR}")

    port = free_port()
    api = Api(f"http://127.0.0.1:{port}")
    control = make_control(procs, port)
    rep.check(wait_http_ready(api), "发布控制进程启动，GET /api/health 正常")

    # -- 1. 首批副本：制造 v2 配置加载阻塞 -----------------------------------
    rep.section("阶段 1  启动工序副本：org-blocked 的 v2 配置卡在加载，organize 组暂无 v2 就绪副本")
    org_blocked = make_worker(procs, "org-blocked", "organize", "org-blocked", "v1,v2", load_gate="v2")
    org_v1 = make_worker(procs, "org-v1", "organize", "org-v1", "v1")
    idx_v2 = make_worker(procs, "idx-v2", "index", "idx-v2", "v1,v2")
    idx_v1 = make_worker(procs, "idx-v1", "index", "idx-v1", "v1")

    rd0 = wait_for("org-blocked/v2 进入 blocked 且 idx-v2/v2 ready", lambda: (
        lambda s, b: b if s == 200 and (
            "idx-v2" in b["stages"]["index"]["ready_replicas"]
            and any(p["instance_id"] == "org-blocked" and p["state"] == "blocked"
                    for p in b["stages"]["organize"]["pending_replicas"])
        ) else None
    )(*api.get("/api/readiness", {"version": "v2"})), timeout=15)
    rep.info(compact_readiness(rd0))
    rep.check("org-blocked" not in rd0["stages"]["organize"]["ready_replicas"],
              "org-blocked 的 v2 配置确实卡在 blocked（复现配置加载阻塞）")
    rep.check(not rd0["can_switch_batch"], "此时门禁判定不通过：整理工序没有可用的 v2 副本")
    rep.check(org_blocked.alive() and org_v1.alive() and idx_v2.alive() and idx_v1.alive(),
              "四个副本进程均存活（阻塞只影响该版本加载，不拖垮进程）")

    # -- 2. 基线 v1 任务 -----------------------------------------------------
    rep.section("阶段 2  基线任务：web 仍在 v1 时接单，两道工序按 v1 跑出可区分结果")
    t0 = submit(api, "web", FILES_A, "baseline-v1")
    t0done = wait_task_done(api, t0)
    rep.info(f"  {t0done['id']} web 钉版={t0done['accept_version']} "
             f"整理={t0done['org_version_used']} 索引={t0done['idx_version_used']}")
    rep.info(f"  {t0done['result']['headline']}")
    rep.check(t0done["status"] == "done" and t0done["accept_version"] == "v1"
              and t0done["org_version_used"] == "v1" and t0done["idx_version_used"] == "v1",
              "基线任务两道工序实际都使用 v1")
    rep.check("IDX-RULE-v1" in json.dumps(t0done["result"], ensure_ascii=False),
              "v1 结果带可区分标记 IDX-RULE-v1（token-list 口径）")

    # -- 3. 创建 R1 并尝试切换第一批（应被门禁拦截） --------------------------
    rep.section("阶段 3  创建轮次 R1（目标 v2）：第1批 [web,api]，第2批 [ftp,batch]；首次切换应被拦截")
    status, body = api.post("/api/rounds", {
        "target_version": "v2",
        "batches": [["web", "api"], ["ftp", "batch"]],
        "note": "演练轮次 R1",
    })
    rep.check(status == 201, f"轮次 R1 已创建（HTTP {status}）")
    rid = body["round"]["id"]
    snap = {s["entry_name"]: s["base_version"] for s in body["round"]["snapshots"]}
    rep.check(snap == {"web": "v1", "api": "v1", "ftp": "v1", "batch": "v1"},
              f"已记录各入口本轮发布前版本快照: {snap}")

    status, body = api.post(f"/api/rounds/{rid}/switch", {})
    rep.info(f"  切换响应 HTTP {status}：{body.get('error', {}).get('code')} - "
             f"{body.get('error', {}).get('message', '')}")
    rep.check(status == 409 and body["error"]["code"] == "GATE_NOT_READY",
              "门禁在切换前拦截：两道工序必须各有至少一个可用新版副本")
    rep.check(body["error"]["details"]["organize"]["can_serve_new_version"] is False
              and body["error"]["details"]["index"]["can_serve_new_version"] is True,
              "拦截详情精确指出缺的是 organize 组的 v2 可用副本")
    _, entries_body = api.get("/api/entries")
    versions_now = {e["name"]: e["current_version"] for e in entries_body["entries"]}
    rep.check(all(v == "v1" for v in versions_now.values()), "被拦截后所有入口接单版本保持 v1 不变")

    # -- 4. 启动 org-fast 后切换第 1 批（卡住的 org-blocked 不影响） ---------
    rep.section("阶段 4  启动已加载 v2 的整理副本 org-fast；org-blocked 仍卡在加载 —— 第1批切换应成功")
    org_fast = make_worker(procs, "org-fast", "organize", "org-fast", "v1,v2")
    rd1 = wait_for("org-fast/v2 ready", lambda: (
        lambda s, b: b if s == 200 and "org-fast" in b["stages"]["organize"]["ready_replicas"]
        else None
    )(*api.get("/api/readiness", {"version": "v2"})), timeout=15)
    rep.info(compact_readiness(rd1))
    rep.check("org-blocked" in [p["instance_id"] for p in rd1["stages"]["organize"]["pending_replicas"]],
              "org-blocked 依然卡在 v2 配置加载")

    status, body = api.post(f"/api/rounds/{rid}/switch", {})
    rep.check(status == 200, f"第1批切换成功（HTTP {status}）")
    batch1 = body.get("switched_batch", {})
    rep.check(batch1.get("seq") == 1 and set(batch1.get("entries", [])) == {"web", "api"},
              f"第1批确实只切换 web/api: {batch1.get('entries')}")
    versions_now = {e["name"]: e["current_version"] for e in body["entries_after"]}
    rep.check(versions_now == {"web": "v2", "api": "v2", "ftp": "v1", "batch": "v1"},
              f"切换后接单版本符合批次边界: {versions_now}")
    rep.check(body["readiness"]["can_switch_batch"] is True
              and "org-blocked" in [p["instance_id"] for p in body["readiness"]["stages"]["organize"]["pending_replicas"]],
              "门禁视角：两组都有 ready 的 v2（org-fast/idx-v2），卡住的 org-blocked 不耽误切换")

    # -- 5. 各入口接单 + 暂停 -------------------------------------------------
    rep.section("阶段 5  分批后提交任务并暂停 R1：暂停时入口照当前版本接单，推进被拒绝")
    id_web = submit(api, "web", FILES_A, "after-b1-web")
    id_api = submit(api, "api", FILES_B, "after-b1-api")
    id_ftp = submit(api, "ftp", FILES_A, "after-b1-ftp")
    id_batch = submit(api, "batch", FILES_B, "after-b1-batch")
    expected_pin = {id_web: "v2", id_api: "v2", id_ftp: "v1", id_batch: "v1"}
    for tid, want in expected_pin.items():
        t = wait_task_done(api, tid, timeout=20)
        rep.check(t["accept_version"] == want and t["org_version_used"] == want
                  and t["idx_version_used"] == want,
                  f"{tid} 接单钉版={want}，两道工序实际版本均为 {want}")

    status, body = api.post(f"/api/rounds/{rid}/pause", {})
    rep.check(status == 200 and body["round"]["status"] == "paused", "R1 已暂停")
    status, body = api.post(f"/api/rounds/{rid}/switch", {})
    rep.check(status == 409 and body["error"]["code"] == "ROUND_PAUSED",
              "暂停状态下切换下一批被拒绝（恢复后才能继续本轮剩余批次）")

    t_paused_id = submit(api, "web", FILES_ONE, "during-pause-web")
    t_paused = wait_task_done(api, t_paused_id, timeout=20)
    rep.check(t_paused["accept_version"] == "v2",
              "暂停期间 web 仍按当前版本 v2 接新任务（没有被回退或冻结）")
    _, entries_body = api.get("/api/entries")
    versions_now = {e["name"]: e["current_version"] for e in entries_body["entries"]}
    rep.check(versions_now == {"web": "v2", "api": "v2", "ftp": "v1", "batch": "v1"},
              "暂停不改变任何入口的当前接单版本")

    # -- 6. 工序间积压 -------------------------------------------------------
    rep.section("阶段 6  复现工序间积压：暂停 index 认领，连提 4 个 api(v2) 任务，使其停在 organized")
    status, body = api.post("/api/stage-control", {"stage": "index", "paused": True})
    rep.check(status == 200 and body["paused"] is True, "index 工序组已暂停认领新任务")
    wait_for("stage_control.index=1", lambda: (
        lambda s, b: b if s == 200 and b.get("index_paused") else None
    )(*api.get("/api/stage-control")), timeout=5)

    backlog_ids = [submit(api, "api", FILES_A if i % 2 == 0 else FILES_B, f"backlog-{i + 1}")
                   for i in range(4)]

    def backlog_ready():
        status, body = api.get("/api/tasks", {"status": "organized", "limit": 50})
        if status != 200:
            return None
        organized = {t["id"]: t for t in body["tasks"]}
        if all(tid in organized for tid in backlog_ids):
            status_q, q = api.get("/api/queue")
            return q if status_q == 200 else None
        return None

    q_backlog = wait_for("4 个任务在两道工序之间积压", backlog_ready, timeout=15)
    rep.info(f"  队列统计: {json.dumps(q_backlog['status_counts'], ensure_ascii=False)}")
    rep.info(f"  organized 积压数 = {q_backlog['organized_backlog']}；"
             f"organize 认领 = {q_backlog['claims_by_stage'].get('organize', 0)}")
    rep.check(q_backlog["organized_backlog"] >= 4, "至少 4 个任务已完成整理、卡在两道工序之间")
    for tid in backlog_ids:
        status, body = api.get(f"/api/tasks/{tid}")
        task = body["task"]
        rep.check(task["status"] == "organized" and task["org_version_used"] == "v2"
                  and bool(task.get("org_instance")),
                  f"{tid} 停在 organized：整理已由 {task.get('org_instance')} 按 {task['org_version_used']} 完成，索引未启动")

    # -- 7. 处理实例重启 -----------------------------------------------------
    rep.section("阶段 7  复现处理实例单独重启：慢任务被唯一 v2 整理副本 org-fast 认领后 kill -9，同名重启")
    t_restart_id = submit(api, "api", FILES_ONE, "restart-org-fast",
                          options={"org_delay_ms": 3000})

    def claimed_by_org_fast():
        status, body = api.get(f"/api/tasks/{t_restart_id}")
        if status != 200:
            return None
        t = body["task"]
        if t["status"] == "organizing" and t.get("org_instance") == "org-fast":
            return t
        return None

    slow_task = wait_for("慢任务进入 organizing 且归属 org-fast", claimed_by_org_fast, timeout=10)
    rep.info(f"  {t_restart_id} 已被 org-fast 认领（注入 3s 整理耗时），当前状态 organizing")
    org_fast.kill9()
    rep.check(not org_fast.alive(), "org-fast 进程已被 SIGKILL（模拟处理实例崩溃）")
    time.sleep(0.3)
    org_fast2 = make_worker(procs, "org-fast-restart", "organize", "org-fast", "v1,v2")
    # 此刻 index 工序仍处于阶段 6 的暂停状态，所以重启后整理应被重新接续并完成，
    # 任务停在 organized（工序间队列）；它的最终 done 在阶段 8 恢复 index 后排空验证。
    t_restart = wait_task_status(api, t_restart_id, {"organized", "done"}, timeout=30)
    rep.check(t_restart["status"] in ("organized", "done"),
              "同名实例重启后恢复遗留认领，慢任务的整理被重新执行并完成（任务接着推进）")
    rep.check(t_restart["accept_version"] == "v2" and t_restart.get("org_version_used") == "v2",
              "重启后整理仍按接单钉版 v2 处理（没有因重启换版本）")
    rep.check(t_restart.get("org_instance") == "org-fast",
              "接续处理的是同名重启副本 org-fast")
    restart_log = (LOG_DIR / "org-fast-restart.log").read_text(encoding="utf-8", errors="replace")
    rep.check("启动恢复" in restart_log and "释放并回退了 1 条" in restart_log,
              "重启日志可证明：启动时恢复了上一进程遗留的 1 条认领")
    rep.check("工序一完成 T-" in restart_log and t_restart_id.split("-")[1] in restart_log,
              "重启副本日志记录了该任务整理工序的重新完成")
    rep.info(f"  重启后续跑整理完成：{t_restart['id']} -> {t_restart.get('org_version_used')}；"
             f"任务当前状态={t_restart['status']}（待阶段 8 恢复索引后排空）")

    # -- 8. 恢复 index + 杀掉控制进程，worker 独立排空 ----------------------
    rep.section("阶段 8  恢复 index 排空积压；kill -9 发布控制进程，验证处理链独立做完所有已接任务")
    status, body = api.post("/api/stage-control", {"stage": "index", "paused": False})
    rep.check(status == 200 and body["paused"] is False, "index 工序恢复认领，开始排空积压")
    t_ctrl_down_id = submit(api, "web", FILES_B, "while-control-down")

    control.kill9()
    rep.check(not control.alive(), "发布控制进程已被 SIGKILL（此时运维 API 不可用）")
    kill_ts = time.time()

    def all_tasks_settled():
        rows, _ = db_snapshot()
        pending = [r[0] for r in rows if r[1] not in ("done", "failed")]
        return rows if not pending else None

    rows = wait_for("控制进程缺席期间全部任务由 worker 链做完", all_tasks_settled, timeout=40)
    down_seconds = time.time() - kill_ts
    rows, result_map = db_snapshot()
    bad_pin = [f"{r[0]}({r[1]}/{r[2]}->{r[3]}/{r[4]})" for r in rows
               if r[1] != "done" or r[3] != r[2] or r[4] != r[2]]
    missing_result = [r[0] for r in rows if result_map.get(r[0]) != 1]
    rep.info(f"  控制进程退出后约 {down_seconds:.1f}s 内，{len(rows)} 个已接任务全部到达 done")
    rep.check(not bad_pin, f"全部 {len(rows)} 个任务的两道工序实际版本都等于接单钉版（异常: {bad_pin}）")
    rep.check(not missing_result, f"每个任务恰好一份最终结果（缺失/重复: {missing_result}）")

    # -- 9. 重启控制进程，CLI 继续操作并完成 R1 第二批 -----------------------
    rep.section("阶段 9  单独重启发布控制进程：SQLite 状态完整，CLI 可继续运维并推进 R1 剩余批次")
    control2 = make_control(procs, port, name="control-restart")
    rep.check(wait_http_ready(api), "重启后的控制服务恢复响应")

    cli_entries = run_cli(["entries"], api.base)
    rep.info("$ python -m release_system.cli entries")
    rep.info(cli_entries.stdout.strip() or cli_entries.stderr.strip())
    rep.check(cli_entries.returncode == 0 and "web" in cli_entries.stdout and "v2" in cli_entries.stdout,
              "重启后 CLI 能查到各入口当前接单版本")

    status, body = api.post(f"/api/rounds/{rid}/resume", {})
    rep.check(status == 200 and body["round"]["status"] == "running", "R1 从暂停恢复为 running")
    status, body = api.post(f"/api/rounds/{rid}/switch", {})
    rep.check(status == 200, f"恢复后成功切换 R1 第2批（HTTP {status}）")
    b2 = body.get("switched_batch", {})
    rep.check(b2.get("seq") == 2 and set(b2.get("entries", [])) == {"ftp", "batch"},
              f"本轮剩下的第2批 [ftp,batch] 已切换: {b2.get('entries')}")
    rep.check(body["round"]["status"] == "done", "R1 全部批次完成")
    versions_now = {e["name"]: e["current_version"] for e in body["entries_after"]}
    rep.check(versions_now == {"web": "v2", "api": "v2", "ftp": "v2", "batch": "v2"},
              f"R1 完成后四个入口均接单 v2: {versions_now}")

    # -- 10. R2 发布 v3 + 回退 ----------------------------------------------
    rep.section("阶段 10  R2 发布 v3：v3 副本就绪后切换第1批，提交 v3 任务，然后回退验证版本语义")
    org_v3 = make_worker(procs, "org-v3", "organize", "org-v3", "v1,v2,v3")
    idx_v3 = make_worker(procs, "idx-v3", "index", "idx-v3", "v1,v2,v3")
    rd3 = wait_for("两道工序 v3 均有 ready 副本", lambda: (
        lambda s, b: b if s == 200 and b["can_switch_batch"]
        and "org-v3" in b["stages"]["organize"]["ready_replicas"]
        and "idx-v3" in b["stages"]["index"]["ready_replicas"] else None
    )(*api.get("/api/readiness", {"version": "v3"})), timeout=15)
    rep.info(compact_readiness(rd3))

    status, body = api.post("/api/rounds", {
        "target_version": "v3",
        "batches": [["web", "api"], ["ftp", "batch"]],
        "note": "演练轮次 R2-回退",
    })
    rep.check(status == 201, f"轮次 R2 已创建（HTTP {status}）")
    rid2 = body["round"]["id"]
    snap2 = {s["entry_name"]: s["base_version"] for s in body["round"]["snapshots"]}
    rep.check(snap2 == {"web": "v2", "api": "v2", "ftp": "v2", "batch": "v2"},
              f"R2 快照记录本轮发布前版本均为 v2: {snap2}")

    status, body = api.post(f"/api/rounds/{rid2}/switch", {})
    rep.check(status == 200 and set(body["switched_batch"]["entries"]) == {"web", "api"},
              "R2 第1批 [web,api] 切换到 v3（v3 门禁通过）")

    t_v3_id = submit(api, "web", ["news_01.txt", "logs_02.txt", "config_03.ini", "orders.csv"],
                      "r2-v3-task")
    t_v3 = wait_task_done(api, t_v3_id, timeout=20)
    rep.check(t_v3["accept_version"] == "v3" and t_v3["org_version_used"] == "v3"
              and t_v3["idx_version_used"] == "v3",
              "v3 新任务两道工序实际都使用 v3 配套规则")
    rep.check(t_v3["result"]["scheme"] == "category-shard"
              and "IDX-RULE-v3" in json.dumps(t_v3["result"], ensure_ascii=False),
              "v3 产出类别分片索引，与 v1/v2 结构可区分")
    rep.info(f"  {t_v3['result']['headline']}")

    t_v2_late_id = submit(api, "ftp", FILES_B, "r2-ftp-still-v2")
    t_v2_late = wait_task_done(api, t_v2_late_id, timeout=20)
    rep.check(t_v2_late["accept_version"] == "v2" and t_v2_late["idx_version_used"] == "v2",
              "R2 第2批尚未切换，ftp 仍按本轮前版本 v2 接单")

    status, body = api.post(f"/api/rounds/{rid2}/rollback", {})
    rep.check(status == 200, f"R2 已回退（HTTP {status}）")
    restored = {item["entry"]: item["restored_version"] for item in body["restored_entries"]}
    rep.check(restored == {"web": "v2", "api": "v2", "ftp": "v2", "batch": "v2"},
              f"回退后各入口按自己本轮发布前的版本接单: {restored}")
    _, entries_body = api.get("/api/entries")
    versions_now = {e["name"]: e["current_version"] for e in entries_body["entries"]}
    rep.check(versions_now == {"web": "v2", "api": "v2", "ftp": "v2", "batch": "v2"},
               f"回退后入口当前版本: {versions_now}")

    t_rb_id = submit(api, "web", FILES_ONE, "after-rollback-web")
    t_rb = wait_task_done(api, t_rb_id, timeout=20)
    rep.check(t_rb["accept_version"] == "v2" and t_rb["org_version_used"] == "v2"
              and t_rb["idx_version_used"] == "v2",
              "回退之后的新任务按回退版本 v2 处理")
    status, body = api.get(f"/api/tasks/{t_v3_id}")
    t_v3_after = body["task"]
    rep.check(t_v3_after["org_version_used"] == "v3" and t_v3_after["idx_version_used"] == "v3",
              "回退不影响已接单的 v3 任务：它永远保留 v3 的两道工序实际版本")
    status, body = api.post(f"/api/rounds/{rid2}/switch", {})
    rep.check(status == 409 and body["error"]["code"] == "ROUND_NOT_ACTIVE",
              "已回退轮次不能再切换批次")

    # -- 11. 放行最初的阻塞副本 ----------------------------------------------
    rep.section("阶段 11  放行 org-blocked 的 v2 配置门禁，卡住的副本随后转为可用")
    status, body = api.post("/api/config-gates",
                            {"instance_id": "org-blocked", "version": "v2", "blocked": False})
    rep.check(status == 200 and body["gate"]["blocked"] is False, "门禁已放行")
    rd_unblock = wait_for("org-blocked/v2 转为 ready", lambda: (
        lambda s, b: b if s == 200 and "org-blocked" in b["stages"]["organize"]["ready_replicas"]
        else None
    )(*api.get("/api/readiness", {"version": "v2"})), timeout=10)
    rep.check("org-blocked" in rd_unblock["stages"]["organize"]["ready_replicas"],
              "org-blocked 完成 v2 配置加载并加入可用副本集合")

    # -- 12. 最终汇总与可读结果表 --------------------------------------------
    rep.section("阶段 12  最终核验：唯一结果、双版本可查、版本产出可区分、队列清空")
    status, body = api.get("/api/tasks", {"limit": 200})
    all_tasks = sorted(body["tasks"], key=lambda t: t["created_ts"])
    total_tasks = len(all_task_ids)
    rep.check(len(all_tasks) == total_tasks,
              f"演练共创建 {total_tasks} 个任务，API 可见 {len(all_tasks)} 个")
    rows, result_map = db_snapshot()
    rep.check(len(rows) == total_tasks and all(result_map.get(r[0]) == 1 for r in rows),
              f"{total_tasks} 个任务全部完成，且每个任务在 task_results 中恰好一行")
    qstatus, q = api.get("/api/queue")
    rep.check(set(q["status_counts"].keys()) == {"done"},
              f"队列中只剩 done 状态: {q['status_counts']}")
    rep.check(not q["claims_by_stage"], f"没有残留认领: {q['claims_by_stage']}")

    by_version: Dict[str, Dict[str, Any]] = {}
    for t in all_tasks:
        by_version.setdefault(t["accept_version"], t)
    schemes = {v: by_version[v]["result"]["scheme"] for v in ("v1", "v2", "v3") if v in by_version}
    rep.check(schemes == {"v1": "token-list", "v2": "inverted-json", "v3": "category-shard"},
              f"三个版本的索引口径互不相同: {schemes}")
    headlines = {v: by_version[v]["result"]["headline"] for v in by_version}
    rep.check(len(set(headlines.values())) == len(headlines), "各版本结果摘要文本互不相同")

    rep.info("")
    rep.info("任务最终结果一览（接单钉版 vs 两道工序实际版本）：")
    header = f"{'任务ID':<17}{'入口':<7}{'接单':<5}{'整理实际':<8}{'索引实际':<8}{'状态':<8}结果摘要"
    rep.info(header)
    rep.info("-" * 110)
    for t in all_tasks:
        headline = t.get("result", {}).get("headline", t.get("error") or "") if t.get("result") else (t.get("error") or "")
        rep.info(f"{t['id']:<17}{t['entry_name']:<7}{t['accept_version']:<5}"
                 f"{t.get('org_version_used') or '-':<8}{t.get('idx_version_used') or '-':<8}"
                 f"{t['status']:<8}{headline[:72]}")

    rep.info("")
    rep.info("三个版本的代表性结果摘要：")
    for v in ("v1", "v2", "v3"):
        if v in by_version:
            rep.info(f"  [{v}] {by_version[v]['result']['headline']}")
            for preview in by_version[v]["result"].get("preview", [])[:4]:
                rep.info(f"        · {preview}")

    cli_status = run_cli(["status"], api.base)
    rep.info("")
    rep.info("$ python -m release_system.cli status")
    rep.info(cli_status.stdout.strip() or cli_status.stderr.strip())
    rep.check(cli_status.returncode == 0 and "运维总览" in cli_status.stdout,
              "CLI status 在演练末尾可正常输出运维总览")

    # 把完整任务结果落一份 JSON，便于人工检查
    (DEMO_DIR / "tasks.json").write_text(
        json.dumps(all_tasks, ensure_ascii=False, indent=2), encoding="utf-8")
    rep.info(f"\n完整任务结果 JSON 已写入: {DEMO_DIR / 'tasks.json'}")
    rep.info(f"各进程日志目录: {LOG_DIR}")
    return all_tasks


# ---------------------------------------------------------------------------
# 入口
# ---------------------------------------------------------------------------

def main() -> int:
    started = time.time()
    rep = Reporter()
    procs: List[Proc] = []
    scenario_error: Optional[str] = None
    try:
        run_scenario(rep, procs)
    except Exception as exc:  # noqa: BLE001
        scenario_error = f"{type(exc).__name__}: {exc}\n{traceback.format_exc()}"
        rep.section("演练中断")
        rep.info(scenario_error)
        rep.failures.append(f"场景异常中断: {exc}")
    finally:
        for proc in reversed(procs):
            try:
                proc.stop()
            except Exception:  # noqa: BLE001
                pass

    elapsed = time.time() - started
    rep.section("演练结论")
    rep.info(f"断言总数: {rep.checks}；通过: {rep.checks - len(rep.failures)}；失败: {len(rep.failures)}")
    rep.info(f"端到端耗时: {elapsed:.1f} 秒（要求 80 秒内）")
    if elapsed >= 80:
        rep.failures.append(f"耗时 {elapsed:.1f}s 超过 80s 限制")
    if rep.failures:
        rep.info("失败项:")
        for f in rep.failures:
            rep.info(f"  - {f}")
        verdict = "DEMO FAILED"
        code = 1
    else:
        rep.info("全部断言通过 ✔  配置加载阻塞 / 工序间积压 / 进程重启 / 暂停恢复 / 回退钉版 均已复现并验证")
        verdict = "DEMO PASSED"
        code = 0
    rep.info(f"结论: {verdict}")

    RUNTIME.mkdir(parents=True, exist_ok=True)
    REPORT_PATH.write_text("\n".join(rep.lines) + "\n", encoding="utf-8")
    print(f"\n报告已写入: {REPORT_PATH}")
    print(f"== {verdict}（{elapsed:.1f}s，{rep.checks - len(rep.failures)}/{rep.checks} 项断言通过）==")
    return code


if __name__ == "__main__":
    raise SystemExit(main())
