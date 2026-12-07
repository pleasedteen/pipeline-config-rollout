"""核心领域逻辑：发布轮次、批次切换门禁、任务接单与版本钉住、
工序认领租约、崩溃恢复、最终结果与各类查询。

控制服务、CLI、worker、测试与演练脚本都复用这里的函数，
所有状态以 SQLite 为准，进程本身不持有权威状态。
"""

from __future__ import annotations

import json
import socket
import time
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence

from . import rules
from .db import connect, init_db  # noqa: F401  (init_db 供外部便捷使用)

# 租约时长与心跳刷新间隔的关系：心跳线程每秒续租，12s 租约足够稳健
LEASE_SECONDS = 12.0
HEARTBEAT_FRESH_SECONDS = 8.0

ACTIVE_ROUND_STATUSES = ("planned", "running", "paused")
ROUND_STATUS_LABELS = {
    "planned": "已计划（尚未切换批次）",
    "running": "推进中",
    "paused": "已暂停（入口仍按当前版本接单）",
    "done": "全部批次已切换",
    "rolled_back": "已回退（入口恢复本轮前版本）",
}


class ApiError(Exception):
    """可直接映射为 HTTP 错误响应的业务异常。"""

    def __init__(self, status: int, code: str, message: str, details: Optional[Dict[str, Any]] = None):
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message
        self.details = details or {}


def now_iso() -> str:
    dt = datetime.now(timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%S.") + f"{dt.microsecond // 1000:03d}Z"


def now_ts() -> float:
    return time.time()


@contextmanager
def transaction(conn):
    """显式写事务（autocommit 连接上使用 BEGIN IMMEDIATE 串行化写者）。"""
    conn.execute("BEGIN IMMEDIATE")
    try:
        yield conn
    except Exception:
        conn.execute("ROLLBACK")
        raise
    else:
        conn.execute("COMMIT")


# ---------------------------------------------------------------------------
# 通用查询
# ---------------------------------------------------------------------------

def list_versions(db_path: str | Path) -> List[Dict[str, Any]]:
    conn = connect(db_path)
    try:
        rows = conn.execute("SELECT version, label, pack_json FROM rule_versions ORDER BY version").fetchall()
        out = []
        for r in rows:
            pack = json.loads(r["pack_json"])
            out.append({
                "version": r["version"],
                "label": r["label"],
                "description": pack.get("description", ""),
                "organize_marker": pack.get("org_marker"),
                "index_marker": pack.get("idx_marker"),
                "organize_mode": pack.get("org_mode"),
                "index_mode": pack.get("idx_mode"),
            })
        return out
    finally:
        conn.close()


def list_entries(db_path: str | Path) -> List[Dict[str, Any]]:
    conn = connect(db_path)
    try:
        rows = conn.execute(
            "SELECT e.name, e.current_version, v.label AS version_label "
            "FROM entries e LEFT JOIN rule_versions v ON v.version=e.current_version "
            "ORDER BY e.name"
        ).fetchall()
        return [dict(r) for r in rows]
    finally:
        conn.close()


def _round_dict(conn, row) -> Dict[str, Any]:
    rid = row["id"]
    batches = []
    groups = conn.execute(
        "SELECT id, seq, status, switched_at FROM batch_groups WHERE round_id=? ORDER BY seq", (rid,)
    ).fetchall()
    for g in groups:
        entries = [r["entry_name"] for r in conn.execute(
            "SELECT entry_name FROM batch_entries WHERE batch_id=? ORDER BY entry_name", (g["id"],)
        )]
        batches.append({
            "seq": g["seq"], "status": g["status"], "switched_at": g["switched_at"],
            "entries": entries,
        })
    snapshots = [dict(r) for r in conn.execute(
        "SELECT entry_name, base_version FROM round_entry_snapshots WHERE round_id=? ORDER BY entry_name", (rid,)
    )]
    d = dict(row)
    d["status_label"] = ROUND_STATUS_LABELS.get(row["status"], row["status"])
    d["batches"] = batches
    d["snapshots"] = snapshots
    d["total_batches"] = len(batches)
    d["switched_batches"] = sum(1 for b in batches if b["status"] == "switched")
    return d


def list_rounds(db_path: str | Path) -> List[Dict[str, Any]]:
    conn = connect(db_path)
    try:
        rows = conn.execute("SELECT * FROM rounds ORDER BY id DESC").fetchall()
        return [_round_dict(conn, r) for r in rows]
    finally:
        conn.close()


def get_round(db_path: str | Path, round_id: int) -> Dict[str, Any]:
    conn = connect(db_path)
    try:
        row = conn.execute("SELECT * FROM rounds WHERE id=?", (round_id,)).fetchone()
        if row is None:
            raise ApiError(404, "ROUND_NOT_FOUND", f"发布轮次 {round_id} 不存在")
        return _round_dict(conn, row)
    finally:
        conn.close()


def active_round(db_path: str | Path) -> Optional[Dict[str, Any]]:
    conn = connect(db_path)
    try:
        row = conn.execute(
            "SELECT * FROM rounds WHERE status IN ('planned','running','paused') ORDER BY id DESC LIMIT 1"
        ).fetchone()
        return _round_dict(conn, row) if row else None
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# 副本 / 就绪门禁
# ---------------------------------------------------------------------------

def register_replica(db_path: str | Path, instance_id: str, stage: str,
                    versions: Sequence[str], pid: Optional[int] = None) -> None:
    conn = connect(db_path)
    try:
        with transaction(conn):
            conn.execute(
                "INSERT INTO replicas(instance_id, stage, pid, host, started_at, "
                "last_heartbeat_ts, status, configured_versions_json) "
                "VALUES (?,?,?,?,?,?, 'online', ?) "
                "ON CONFLICT(instance_id) DO UPDATE SET stage=excluded.stage, pid=excluded.pid, "
                "host=excluded.host, last_heartbeat_ts=excluded.last_heartbeat_ts, "
                "status='online', configured_versions_json=excluded.configured_versions_json",
                (instance_id, stage, pid or _safe_pid(), socket.gethostname(),
                 now_iso(), now_ts(), json.dumps(list(versions))),
            )
            for version in versions:
                conn.execute(
                    "INSERT INTO replica_versions(instance_id, version, state, detail, updated_ts) "
                    "VALUES (?,?, 'loading','进程注册，等待配置加载',?) "
                    "ON CONFLICT(instance_id, version) DO NOTHING",
                    (instance_id, version, now_ts()),
                )
    finally:
        conn.close()


def _safe_pid() -> int:
    import os
    return os.getpid()


def heartbeat(db_path: str | Path, instance_id: str) -> None:
    conn = connect(db_path)
    try:
        ts = now_ts()
        conn.execute("UPDATE replicas SET last_heartbeat_ts=?, status='online' WHERE instance_id=?",
                     (ts, instance_id))
        # 续租该实例持有的全部工序认领
        conn.execute("UPDATE stage_claims SET lease_until=? WHERE instance_id=?",
                     (ts + LEASE_SECONDS, instance_id))
    finally:
        conn.close()


def set_version_state(db_path: str | Path, instance_id: str, version: str,
                      state: str, detail: Optional[str] = None) -> None:
    conn = connect(db_path)
    try:
        conn.execute(
            "INSERT INTO replica_versions(instance_id, version, state, detail, updated_ts) "
            "VALUES (?,?,?,?,?) ON CONFLICT(instance_id, version) DO UPDATE SET "
            "state=excluded.state, detail=excluded.detail, updated_ts=excluded.updated_ts",
            (instance_id, version, state, detail, now_ts()),
        )
    finally:
        conn.close()


def set_config_gate(db_path: str | Path, instance_id: str, version: str, blocked: bool) -> None:
    conn = connect(db_path)
    try:
        conn.execute(
            "INSERT INTO config_gates(instance_id, version, blocked, updated_ts) VALUES (?,?,?,?) "
            "ON CONFLICT(instance_id, version) DO UPDATE SET blocked=excluded.blocked, updated_ts=excluded.updated_ts",
            (instance_id, version, 1 if blocked else 0, now_ts()),
        )
    finally:
        conn.close()


def get_config_gate(db_path: str | Path, instance_id: str, version: str) -> Optional[Dict[str, Any]]:
    conn = connect(db_path)
    try:
        row = conn.execute(
            "SELECT blocked FROM config_gates WHERE instance_id=? AND version=?",
            (instance_id, version),
        ).fetchone()
        return {"blocked": bool(row["blocked"])} if row else None
    finally:
        conn.close()


def set_stage_paused(db_path: str | Path, stage: str, paused: bool) -> None:
    if stage not in ("organize", "index"):
        raise ApiError(400, "BAD_STAGE", f"未知工序: {stage}")
    conn = connect(db_path)
    try:
        conn.execute(
            "INSERT INTO stage_control(stage, paused, updated_ts) VALUES (?,?,?) "
            "ON CONFLICT(stage) DO UPDATE SET paused=excluded.paused, updated_ts=excluded.updated_ts",
            (stage, 1 if paused else 0, now_ts()),
        )
    finally:
        conn.close()


def is_stage_paused(db_path: str | Path, stage: str) -> bool:
    conn = connect(db_path)
    try:
        row = conn.execute("SELECT paused FROM stage_control WHERE stage=?", (stage,)).fetchone()
        return bool(row and row["paused"])
    finally:
        conn.close()


def stage_readiness(conn: sqlite3.Connection, stage: str, version: str,
                    now: Optional[float] = None) -> Dict[str, Any]:
    now = now if now is not None else now_ts()
    rows = conn.execute(
        """
        SELECT r.instance_id AS instance_id, r.last_heartbeat_ts AS hb,
               rv.state AS state, rv.detail AS detail
        FROM replicas r
        JOIN replica_versions rv ON rv.instance_id = r.instance_id
        WHERE r.stage = ? AND rv.version = ?
        """,
        (stage, version),
    ).fetchall()
    ready: List[str] = []
    pending: List[Dict[str, Any]] = []
    reported = set()
    for r in rows:
        reported.add(r["instance_id"])
        fresh = (now - float(r["hb"] or 0)) < HEARTBEAT_FRESH_SECONDS
        if r["state"] == "ready" and fresh:
            ready.append(r["instance_id"])
        else:
            pending.append({
                "instance_id": r["instance_id"],
                "state": r["state"],
                "heartbeat_fresh": fresh,
                "detail": r["detail"],
                "reason": ("副本心跳过期（进程可能已退出）" if not fresh else
                           f"版本配置状态为 {r['state']}，尚不可用"),
            })
    # 该工序组里存在但根本没配置过这个版本的副本
    for r in conn.execute("SELECT instance_id, last_heartbeat_ts FROM replicas WHERE stage=?", (stage,)).fetchall():
        if r["instance_id"] not in reported:
            fresh = (now - float(r["last_heartbeat_ts"] or 0)) < HEARTBEAT_FRESH_SECONDS
            pending.append({
                "instance_id": r["instance_id"], "state": "not_configured",
                "heartbeat_fresh": fresh, "detail": None,
                "reason": "副本未配置该版本规则",
            })
    ready.sort()
    return {
        "stage": stage,
        "version": version,
        "can_serve_new_version": bool(ready),
        "ready_replicas": ready,
        "pending_replicas": pending,
    }


def readiness(db_path: str | Path, version: str) -> Dict[str, Any]:
    conn = connect(db_path)
    try:
        org = stage_readiness(conn, "organize", version)
        idx = stage_readiness(conn, "index", version)
    finally:
        conn.close()
    return {
        "version": version,
        "can_switch_batch": org["can_serve_new_version"] and idx["can_serve_new_version"],
        "rule": "每批切换前，organize 与 index 两组都至少有 1 个心跳新鲜且已加载目标版本的副本",
        "stages": {"organize": org, "index": idx},
    }


def list_replicas(db_path: str | Path) -> List[Dict[str, Any]]:
    conn = connect(db_path)
    try:
        reps = [dict(r) for r in conn.execute("SELECT * FROM replicas ORDER BY stage, instance_id").fetchall()]
        now = now_ts()
        for rep in reps:
            rep["heartbeat_fresh"] = (now - float(rep["last_heartbeat_ts"] or 0)) < HEARTBEAT_FRESH_SECONDS
            rep["versions"] = [dict(r) for r in conn.execute(
                "SELECT version, state, detail, updated_ts FROM replica_versions "
                "WHERE instance_id=? ORDER BY version", (rep["instance_id"],)
            )]
        return reps
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# 发布轮次：计划 / 切换批次 / 暂停 / 恢复 / 回退
# ---------------------------------------------------------------------------

def create_round(db_path: str | Path, target_version: str,
                 batches: Sequence[Sequence[str]], note: Optional[str] = None) -> Dict[str, Any]:
    if target_version not in rules.PACKS:
        raise ApiError(400, "UNKNOWN_VERSION", f"目标版本 {target_version} 不存在")
    norm_batches: List[List[str]] = []
    seen: set[str] = set()
    for i, batch in enumerate(batches, start=1):
        entries = [str(e).strip() for e in batch if str(e).strip()]
        if not entries:
            raise ApiError(400, "EMPTY_BATCH", f"第 {i} 批没有入口")
        dup = [e for e in entries if e in seen]
        if dup:
            raise ApiError(400, "DUP_ENTRY_IN_BATCHES", f"入口在多个批次中重复出现: {dup}")
        seen.update(entries)
        norm_batches.append(entries)
    if not norm_batches:
        raise ApiError(400, "NO_BATCHES", "至少需要指定一个切换批次")

    conn = connect(db_path)
    try:
        with transaction(conn):
            active = conn.execute(
                "SELECT id FROM rounds WHERE status IN ('planned','running','paused') LIMIT 1"
            ).fetchone()
            if active is not None:
                raise ApiError(409, "ACTIVE_ROUND_EXISTS",
                               f"已存在未结束的发布轮次 #{active['id']}，请先完成或回退")
            for name in seen:
                row = conn.execute("SELECT name FROM entries WHERE name=?", (name,)).fetchone()
                if row is None:
                    raise ApiError(400, "UNKNOWN_ENTRY", f"入口不存在: {name}")
            ts = now_iso()
            cur = conn.execute(
                "INSERT INTO rounds(target_version, status, current_batch, note, created_at, updated_at) "
                "VALUES (?, 'planned', 0, ?, ?, ?)",
                (target_version, note, ts, ts),
            )
            rid = cur.lastrowid
            for seq, entries in enumerate(norm_batches, start=1):
                bg = conn.execute(
                    "INSERT INTO batch_groups(round_id, seq, status) VALUES (?,?, 'pending')",
                    (rid, seq),
                )
                bid = bg.lastrowid
                for name in entries:
                    conn.execute("INSERT INTO batch_entries(batch_id, entry_name) VALUES (?,?)",
                                 (bid, name))
                    base = conn.execute("SELECT current_version FROM entries WHERE name=?", (name,)).fetchone()
                    conn.execute(
                        "INSERT INTO round_entry_snapshots(round_id, entry_name, base_version) VALUES (?,?,?)",
                        (rid, name, base["current_version"]),
                    )
        return get_round(db_path, rid)
    finally:
        conn.close()


def _resolve_round_id(conn, round_id: Optional[int]) -> int:
    if round_id is not None:
        row = conn.execute("SELECT id FROM rounds WHERE id=?", (round_id,)).fetchone()
        if row is None:
            raise ApiError(404, "ROUND_NOT_FOUND", f"发布轮次 {round_id} 不存在")
        return round_id
    row = conn.execute(
        "SELECT id FROM rounds WHERE status IN ('planned','running','paused') ORDER BY id DESC LIMIT 1"
    ).fetchone()
    if row is None:
        raise ApiError(404, "NO_ACTIVE_ROUND", "当前没有进行中的发布轮次")
    return row["id"]


def switch_next_batch(db_path: str | Path, round_id: Optional[int] = None) -> Dict[str, Any]:
    """切换下一个待切换批次；切换前强制两道工序门禁。"""
    conn = connect(db_path)
    try:
        with transaction(conn):
            rid = _resolve_round_id(conn, round_id)
            rnd = conn.execute("SELECT * FROM rounds WHERE id=?", (rid,)).fetchone()
            if rnd["status"] == "paused":
                raise ApiError(409, "ROUND_PAUSED",
                               f"轮次 #{rid} 处于暂停状态，请先恢复再推进批次（入口仍按当前版本接单）")
            if rnd["status"] not in ("planned", "running"):
                raise ApiError(409, "ROUND_NOT_ACTIVE",
                               f"轮次 #{rid} 状态为 {rnd['status']}，不能再切换批次")
            target = rnd["target_version"]

            # 门禁：两道工序各至少一个新鲜的、已加载目标版本的副本
            org_gate = stage_readiness(conn, "organize", target)
            idx_gate = stage_readiness(conn, "index", target)
            if not (org_gate["can_serve_new_version"] and idx_gate["can_serve_new_version"]):
                raise ApiError(
                    409, "GATE_NOT_READY",
                    f"批次切换被门禁拦截：目标版本 {target} 尚未在两道工序都具备可用新版副本",
                    {"target_version": target,
                     "organize": org_gate, "index": idx_gate},
                )

            bg = conn.execute(
                "SELECT * FROM batch_groups WHERE round_id=? AND status='pending' ORDER BY seq LIMIT 1",
                (rid,),
            ).fetchone()
            if bg is None:
                raise ApiError(409, "NO_PENDING_BATCH", f"轮次 #{rid} 已没有待切换批次")
            entries = [r["entry_name"] for r in conn.execute(
                "SELECT entry_name FROM batch_entries WHERE batch_id=? ORDER BY entry_name", (bg["id"],)
            )]
            ts = now_iso()
            for name in entries:
                conn.execute("UPDATE entries SET current_version=? WHERE name=?", (target, name))
            conn.execute("UPDATE batch_groups SET status='switched', switched_at=? WHERE id=?",
                         (ts, bg["id"]))
            remaining = conn.execute(
                "SELECT COUNT(*) c FROM batch_groups WHERE round_id=? AND status='pending'", (rid,)
            ).fetchone()["c"]
            new_status = "done" if remaining == 0 else "running"
            conn.execute(
                "UPDATE rounds SET current_batch=?, status=?, switched_at=?, updated_at=? WHERE id=?",
                (bg["seq"], new_status, ts, ts, rid),
            )
            switched = {"seq": bg["seq"], "entries": entries, "switched_at": ts}
        round_detail = get_round(db_path, rid)
        return {
            "ok": True,
            "round_id": rid,
            "target_version": target,
            "switched_batch": switched,
            "round": round_detail,
            "entries_after": list_entries(db_path),
            "readiness": readiness(db_path, target),
        }
    finally:
        conn.close()


def pause_round(db_path: str | Path, round_id: Optional[int] = None) -> Dict[str, Any]:
    conn = connect(db_path)
    try:
        with transaction(conn):
            rid = _resolve_round_id(conn, round_id)
            rnd = conn.execute("SELECT * FROM rounds WHERE id=?", (rid,)).fetchone()
            if rnd["status"] not in ("planned", "running"):
                raise ApiError(409, "ROUND_NOT_PAUSABLE",
                               f"轮次 #{rid} 状态为 {rnd['status']}，不能暂停")
            ts = now_iso()
            conn.execute("UPDATE rounds SET status='paused', paused_at=?, updated_at=? WHERE id=?",
                         (ts, ts, rid))
        return {"ok": True, "round": get_round(db_path, rid),
                "note": "暂停期间各入口继续按当前接单版本接新任务，不改变任何入口版本"}
    finally:
        conn.close()


def resume_round(db_path: str | Path, round_id: Optional[int] = None) -> Dict[str, Any]:
    conn = connect(db_path)
    try:
        with transaction(conn):
            rid = _resolve_round_id(conn, round_id)
            rnd = conn.execute("SELECT * FROM rounds WHERE id=?", (rid,)).fetchone()
            if rnd["status"] != "paused":
                raise ApiError(409, "ROUND_NOT_PAUSED",
                               f"轮次 #{rid} 当前状态为 {rnd['status']}，无需恢复")
            ts = now_iso()
            # 一批都没切过时恢复为 planned，否则 running
            switched = conn.execute(
                "SELECT COUNT(*) c FROM batch_groups WHERE round_id=? AND status='switched'", (rid,)
            ).fetchone()["c"]
            new_status = "running" if switched > 0 else "planned"
            conn.execute("UPDATE rounds SET status=?, resumed_at=?, updated_at=? WHERE id=?",
                         (new_status, ts, ts, rid))
        return {"ok": True, "round": get_round(db_path, rid),
                "note": "已恢复，可继续切换本轮剩余批次"}
    finally:
        conn.close()


def rollback_round(db_path: str | Path, round_id: Optional[int] = None) -> Dict[str, Any]:
    """回退：本轮参与入口各自恢复到“本轮发布前”的版本（快照按入口分别保存）。"""
    conn = connect(db_path)
    try:
        with transaction(conn):
            rid = _resolve_round_id(conn, round_id)
            rnd = conn.execute("SELECT * FROM rounds WHERE id=?", (rid,)).fetchone()
            if rnd["status"] in ("done", "rolled_back"):
                raise ApiError(409, "ROUND_NOT_ROLLBACKABLE",
                               f"轮次 #{rid} 状态为 {rnd['status']}，不能再回退")
            snaps = conn.execute(
                "SELECT entry_name, base_version FROM round_entry_snapshots WHERE round_id=?", (rid,)
            ).fetchall()
            restored = []
            for s in snaps:
                conn.execute("UPDATE entries SET current_version=? WHERE name=?",
                             (s["base_version"], s["entry_name"]))
                restored.append({"entry": s["entry_name"], "restored_version": s["base_version"]})
            ts = now_iso()
            conn.execute("UPDATE rounds SET status='rolled_back', rolled_back_at=?, updated_at=? WHERE id=?",
                         (ts, ts, rid))
        return {"ok": True, "round": get_round(db_path, rid),
                "restored_entries": restored,
                "entries_after": list_entries(db_path),
                "note": "回退后新任务按各入口本轮发布前版本接单；已接单任务仍按接单时版本走完两道工序"}
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# 任务接单（版本钉住的唯一入口）
# ---------------------------------------------------------------------------

def accept_task(db_path: str | Path, entry_name: str, files: Sequence[str],
                options: Optional[Dict[str, Any]] = None, ref: Optional[str] = None,
                input_dir: Optional[str | Path] = None) -> Dict[str, Any]:
    options = options or {}
    if input_dir is not None:
        rules.validate_files(input_dir, files)
    conn = connect(db_path)
    try:
        with transaction(conn):
            entry = conn.execute("SELECT * FROM entries WHERE name=?", (entry_name,)).fetchone()
            if entry is None:
                raise ApiError(404, "ENTRY_NOT_FOUND", f"入口不存在: {entry_name}")
            pinned = entry["current_version"]  # 接单瞬间钉住
            count = conn.execute("SELECT COUNT(*) c FROM tasks").fetchone()["c"]
            tid = f"T-{count + 1:04d}-{uuid.uuid4().hex[:6].upper()}"
            payload = {"files": list(files), "options": options, "ref": ref}
            conn.execute(
                "INSERT INTO tasks(id, entry_name, accept_version, status, payload_json, "
                "created_ts, accepted_at) VALUES (?,?,?, 'accepted', ?, ?, ?)",
                (tid, entry_name, pinned, json.dumps(payload, ensure_ascii=False), now_ts(), now_iso()),
            )
        return get_task(db_path, tid)
    finally:
        conn.close()


def _task_dict(row: sqlite3.Row, result_row: Optional[sqlite3.Row] = None) -> Dict[str, Any]:
    d = dict(row)
    try:
        d["payload"] = json.loads(row["payload_json"])
    except Exception:
        d["payload"] = None
    d.pop("payload_json", None)
    if result_row is not None:
        d["result"] = json.loads(result_row["result_json"])
        d["result_created_at"] = result_row["created_at"]
    return d


def get_task(db_path: str | Path, task_id: str) -> Dict[str, Any]:
    conn = connect(db_path)
    try:
        row = conn.execute("SELECT * FROM tasks WHERE id=?", (task_id,)).fetchone()
        if row is None:
            raise ApiError(404, "TASK_NOT_FOUND", f"任务不存在: {task_id}")
        result = conn.execute("SELECT * FROM task_results WHERE task_id=?", (task_id,)).fetchone()
        d = _task_dict(row, result)
        d["outputs"] = [dict(r) for r in conn.execute(
            "SELECT stage, version, instance_id, path, created_at FROM stage_outputs WHERE task_id=? ORDER BY stage",
            (task_id,),
        )]
        d["claims"] = [dict(r) for r in conn.execute(
            "SELECT stage, instance_id, claimed_ts, lease_until FROM stage_claims WHERE task_id=?",
            (task_id,),
        )]
        d["result_row_count"] = conn.execute(
            "SELECT COUNT(*) c FROM task_results WHERE task_id=?", (task_id,)
        ).fetchone()["c"]
        return d
    finally:
        conn.close()


def list_tasks(db_path: str | Path, entry: Optional[str] = None,
               status: Optional[str] = None, limit: int = 200) -> List[Dict[str, Any]]:
    sql = ("SELECT t.*, r.result_json AS result_json "
           "FROM tasks t LEFT JOIN task_results r ON r.task_id=t.id WHERE 1=1")
    args: List[Any] = []
    if entry:
        sql += " AND t.entry_name=?"
        args.append(entry)
    if status:
        sql += " AND t.status=?"
        args.append(status)
    sql += " ORDER BY t.created_ts DESC, t.id DESC LIMIT ?"
    args.append(max(1, min(int(limit), 1000)))
    conn = connect(db_path)
    try:
        rows = conn.execute(sql, args).fetchall()
        out = []
        for r in rows:
            d = dict(r)
            raw_payload = d.pop("payload_json", None)
            d["payload"] = json.loads(raw_payload) if raw_payload else None
            raw_result = d.pop("result_json", None)
            if raw_result:
                d["result"] = json.loads(raw_result)
            out.append(d)
        return out
    finally:
        conn.close()


def queue_stats(db_path: str | Path) -> Dict[str, Any]:
    conn = connect(db_path)
    try:
        counts = {r["status"]: r["c"] for r in conn.execute(
            "SELECT status, COUNT(*) c FROM tasks GROUP BY status"
        ).fetchall()}
        claims = {r["stage"]: r["c"] for r in conn.execute(
            "SELECT stage, COUNT(*) c FROM stage_claims GROUP BY stage"
        ).fetchall()}
        paused = {r["stage"]: bool(r["paused"]) for r in conn.execute(
            "SELECT stage, paused FROM stage_control"
        ).fetchall()}
        active_replicas = conn.execute(
            "SELECT stage, COUNT(*) c FROM replicas WHERE last_heartbeat_ts > ? GROUP BY stage",
            (now_ts() - HEARTBEAT_FRESH_SECONDS,),
        ).fetchall()
        return {
            "status_counts": counts,
            "claims_by_stage": claims,
            "organized_backlog": counts.get("organized", 0),
            "active_replicas_by_stage": {r["stage"]: r["c"] for r in active_replicas},
            "stage_paused": paused,
        }
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Worker 认领 / 完成 / 恢复
# ---------------------------------------------------------------------------

def claim_next(db_path: str | Path, stage: str, instance_id: str) -> Optional[Dict[str, Any]]:
    """原子认领该实例具备已加载版本的下一个任务。返回任务行（dict）或 None。"""
    if stage not in ("organize", "index"):
        raise ApiError(400, "BAD_STAGE", stage)
    conn = connect(db_path)
    try:
        with transaction(conn):
            versions = [r["version"] for r in conn.execute(
                "SELECT version FROM replica_versions WHERE instance_id=? AND state='ready'",
                (instance_id,),
            ).fetchall()]
            if not versions:
                return None
            placeholders = ",".join("?" * len(versions))
            if stage == "organize":
                candidate = conn.execute(
                    f"""
                    SELECT t.* FROM tasks t
                    WHERE t.status='accepted'
                      AND t.accept_version IN ({placeholders})
                      AND NOT EXISTS (SELECT 1 FROM stage_claims c
                                      WHERE c.stage='organize' AND c.task_id=t.id)
                    ORDER BY t.created_ts, t.id LIMIT 1
                    """,
                    versions,
                ).fetchone()
                if candidate is None:
                    return None
                ts = now_ts()
                conn.execute(
                    "INSERT INTO stage_claims(stage, task_id, instance_id, claimed_ts, lease_until) "
                    "VALUES ('organize', ?, ?, ?, ?)",
                    (candidate["id"], instance_id, ts, ts + LEASE_SECONDS),
                )
                cur = conn.execute(
                    "UPDATE tasks SET status='organizing', org_instance=?, org_started_at=? "
                    "WHERE id=? AND status='accepted'",
                    (instance_id, now_iso(), candidate["id"]),
                )
                if cur.rowcount != 1:
                    return None
            else:
                candidate = conn.execute(
                    f"""
                    SELECT t.* FROM tasks t
                    WHERE t.status='organized'
                      AND t.accept_version IN ({placeholders})
                      AND NOT EXISTS (SELECT 1 FROM stage_claims c
                                      WHERE c.stage='index' AND c.task_id=t.id)
                    ORDER BY t.created_ts, t.id LIMIT 1
                    """,
                    versions,
                ).fetchone()
                if candidate is None:
                    return None
                ts = now_ts()
                conn.execute(
                    "INSERT INTO stage_claims(stage, task_id, instance_id, claimed_ts, lease_until) "
                    "VALUES ('index', ?, ?, ?, ?)",
                    (candidate["id"], instance_id, ts, ts + LEASE_SECONDS),
                )
                cur = conn.execute(
                    "UPDATE tasks SET status='indexing', idx_instance=?, idx_started_at=? "
                    "WHERE id=? AND status='organized'",
                    (instance_id, now_iso(), candidate["id"]),
                )
                if cur.rowcount != 1:
                    return None
            return dict(candidate)
    finally:
        conn.close()


def complete_organize(db_path: str | Path, task_id: str, instance_id: str,
                      version: str, artifact: Dict[str, Any], artifact_path: Optional[str]) -> bool:
    conn = connect(db_path)
    try:
        with transaction(conn):
            cur = conn.execute(
                "UPDATE tasks SET status='organized', org_finished_at=?, org_version_used=? "
                "WHERE id=? AND status='organizing' AND org_instance=?",
                (now_iso(), version, task_id, instance_id),
            )
            if cur.rowcount != 1:
                return False
            conn.execute(
                "INSERT INTO stage_outputs(task_id, stage, version, instance_id, path, payload_json, created_at) "
                "VALUES (?, 'organize', ?, ?, ?, ?, ?) "
                "ON CONFLICT(task_id, stage) DO UPDATE SET version=excluded.version, "
                "instance_id=excluded.instance_id, path=excluded.path, payload_json=excluded.payload_json, "
                "created_at=excluded.created_at",
                (task_id, version, instance_id, artifact_path,
                 json.dumps(artifact, ensure_ascii=False), now_iso()),
            )
            conn.execute("DELETE FROM stage_claims WHERE stage='organize' AND task_id=?", (task_id,))
        return True
    finally:
        conn.close()


def complete_index(db_path: str | Path, task_id: str, instance_id: str,
                   version: str, result: Dict[str, Any], result_path: Optional[str] = None) -> bool:
    conn = connect(db_path)
    try:
        with transaction(conn):
            cur = conn.execute(
                "UPDATE tasks SET status='done', idx_finished_at=?, idx_version_used=? "
                "WHERE id=? AND status='indexing' AND idx_instance=?",
                (now_iso(), version, task_id, instance_id),
            )
            if cur.rowcount != 1:
                return False
            # 每个任务仅一行最终结果（主键 + INSERT OR IGNORE 双保险）
            conn.execute(
                "INSERT OR IGNORE INTO task_results(task_id, entry_name, accept_version, "
                "org_version_used, idx_version_used, result_json, created_at) "
                "SELECT id, entry_name, accept_version, ?, ?, ?, ? FROM tasks WHERE id=?",
                (version, version, json.dumps(result, ensure_ascii=False), now_iso(), task_id),
            )
            conn.execute(
                "INSERT INTO stage_outputs(task_id, stage, version, instance_id, path, payload_json, created_at) "
                "VALUES (?, 'index', ?, ?, ?, ?, ?) "
                "ON CONFLICT(task_id, stage) DO UPDATE SET version=excluded.version, "
                "instance_id=excluded.instance_id, path=excluded.path, payload_json=excluded.payload_json, "
                "created_at=excluded.created_at",
                (task_id, version, instance_id, result_path,
                 json.dumps(result, ensure_ascii=False), now_iso()),
            )
            conn.execute("DELETE FROM stage_claims WHERE stage='index' AND task_id=?", (task_id,))
        return True
    finally:
        conn.close()


def fail_task(db_path: str | Path, task_id: str, stage: str, error: str) -> None:
    conn = connect(db_path)
    try:
        with transaction(conn):
            active_status = "organizing" if stage == "organize" else "indexing"
            conn.execute(
                "UPDATE tasks SET status='failed', error=? WHERE id=? AND status=?",
                (error[:2000], task_id, active_status),
            )
            conn.execute("DELETE FROM stage_claims WHERE stage=? AND task_id=?", (stage, task_id))
    finally:
        conn.close()


def get_stage_output(db_path: str | Path, task_id: str, stage: str) -> Optional[Dict[str, Any]]:
    conn = connect(db_path)
    try:
        row = conn.execute(
            "SELECT * FROM stage_outputs WHERE task_id=? AND stage=?", (task_id, stage)
        ).fetchone()
        return dict(row) if row else None
    finally:
        conn.close()


def recover_instance(db_path: str | Path, instance_id: str) -> int:
    """进程重启后的自我恢复：释放本实例上一轮遗留的认领并回退任务状态。

    整理中死亡 -> 回到 accepted 重新整理（产物只在完成时原子落库）；
    索引中死亡 -> 回到 organized 重新索引（最终结果只在完成时写入）。
    """
    conn = connect(db_path)
    recovered = 0
    try:
        with transaction(conn):
            claims = conn.execute(
                "SELECT stage, task_id FROM stage_claims WHERE instance_id=?", (instance_id,)
            ).fetchall()
            for c in claims:
                if c["stage"] == "organize":
                    conn.execute(
                        "UPDATE tasks SET status='accepted' WHERE id=? AND status='organizing'",
                        (c["task_id"],),
                    )
                else:
                    conn.execute(
                        "UPDATE tasks SET status='organized' WHERE id=? AND status='indexing'",
                        (c["task_id"],),
                    )
                recovered += 1
            conn.execute("DELETE FROM stage_claims WHERE instance_id=?", (instance_id,))
        return recovered
    finally:
        conn.close()


def reap_expired_claims(db_path: str | Path) -> int:
    """接管租约过期的认领（例如副本被 kill -9 且没有以相同 id 重启）。"""
    conn = connect(db_path)
    reaped = 0
    try:
        with transaction(conn):
            rows = conn.execute("SELECT stage, task_id FROM stage_claims WHERE lease_until < ?",
                                (now_ts(),)).fetchall()
            for c in rows:
                if c["stage"] == "organize":
                    conn.execute(
                        "UPDATE tasks SET status='accepted' WHERE id=? AND status='organizing'",
                        (c["task_id"],),
                    )
                else:
                    conn.execute(
                        "UPDATE tasks SET status='organized' WHERE id=? AND status='indexing'",
                        (c["task_id"],),
                    )
                conn.execute("DELETE FROM stage_claims WHERE stage=? AND task_id=?",
                             (c["stage"], c["task_id"]))
                reaped += 1
        return reaped
    finally:
        conn.close()


def count_results(db_path: str | Path) -> Dict[str, int]:
    conn = connect(db_path)
    try:
        total_tasks = conn.execute("SELECT COUNT(*) c FROM tasks").fetchone()["c"]
        total_results = conn.execute("SELECT COUNT(*) c FROM task_results").fetchone()["c"]
        dup = conn.execute(
            "SELECT task_id, COUNT(*) c FROM task_results GROUP BY task_id HAVING c > 1"
        ).fetchall()
        return {"tasks": total_tasks, "results": total_results, "duplicate_result_groups": len(dup)}
    finally:
        conn.close()
