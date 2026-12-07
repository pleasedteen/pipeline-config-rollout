"""SQLite 持久化层。

所有进程（控制服务、多个工序副本、演练脚本、CLI）共用同一个 SQLite 文件：
- WAL 模式允许“控制进程写接单 / worker 抢任务”并发；
- 任务队列、租约、副本心跳、发布轮次、批次、快照全部落库；
- 任何单个进程退出都不丢失已接单任务，重启后可继续。
"""

from __future__ import annotations

import json
import sqlite3
import time
from pathlib import Path
from typing import Any, Dict, List, Optional

from .rules import PACKS

SCHEMA = """
-- 说明：刻意使用 SQLite 默认的 DELETE（回滚日志）而非 WAL。
-- 本项目的数据库位于本地挂载目录（某些沙箱/宿主共享文件系统对 WAL 依赖的
-- 共享内存与锁支持不可靠，多进程并发写时可能损坏索引）；DELETE 模式配合
-- busy_timeout 与毫秒级短事务，在这类文件系统上经并发压测验证可靠。
PRAGMA synchronous=NORMAL;

CREATE TABLE IF NOT EXISTS rule_versions (
    version      TEXT PRIMARY KEY,
    label        TEXT NOT NULL,
    pack_json    TEXT NOT NULL,
    created_at   TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS entries (
    name            TEXT PRIMARY KEY,
    current_version TEXT NOT NULL REFERENCES rule_versions(version),
    created_at      TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS rounds (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    target_version  TEXT NOT NULL REFERENCES rule_versions(version),
    status          TEXT NOT NULL CHECK (status IN ('planned','running','paused','done','rolled_back')),
    current_batch   INTEGER NOT NULL DEFAULT 0,
    note            TEXT,
    created_at      TEXT NOT NULL,
    updated_at      TEXT NOT NULL,
    switched_at     TEXT,
    paused_at       TEXT,
    resumed_at      TEXT,
    rolled_back_at  TEXT
);

CREATE TABLE IF NOT EXISTS batch_groups (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    round_id     INTEGER NOT NULL REFERENCES rounds(id) ON DELETE CASCADE,
    seq          INTEGER NOT NULL,
    status       TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending','switched')),
    switched_at  TEXT,
    UNIQUE (round_id, seq)
);

CREATE TABLE IF NOT EXISTS batch_entries (
    batch_id   INTEGER NOT NULL REFERENCES batch_groups(id) ON DELETE CASCADE,
    entry_name TEXT NOT NULL REFERENCES entries(name),
    PRIMARY KEY (batch_id, entry_name)
);

-- 轮次创建时每个参与入口“本轮发布前的接单版本”，回退时按此恢复
CREATE TABLE IF NOT EXISTS round_entry_snapshots (
    round_id     INTEGER NOT NULL REFERENCES rounds(id) ON DELETE CASCADE,
    entry_name   TEXT NOT NULL REFERENCES entries(name),
    base_version TEXT NOT NULL REFERENCES rule_versions(version),
    PRIMARY KEY (round_id, entry_name)
);

CREATE TABLE IF NOT EXISTS tasks (
    id                 TEXT PRIMARY KEY,
    entry_name         TEXT NOT NULL REFERENCES entries(name),
    accept_version     TEXT NOT NULL REFERENCES rule_versions(version),
    status             TEXT NOT NULL CHECK (status IN
                           ('accepted','organizing','organized','indexing','done','failed')),
    payload_json       TEXT NOT NULL,
    created_ts         REAL NOT NULL,
    accepted_at        TEXT NOT NULL,
    org_instance       TEXT,
    org_started_at     TEXT,
    org_finished_at    TEXT,
    org_version_used   TEXT,
    idx_instance       TEXT,
    idx_started_at     TEXT,
    idx_finished_at    TEXT,
    idx_version_used   TEXT,
    error              TEXT
);
CREATE INDEX IF NOT EXISTS idx_tasks_status  ON tasks(status, created_ts);
CREATE INDEX IF NOT EXISTS idx_tasks_entry   ON tasks(entry_name);
CREATE INDEX IF NOT EXISTS idx_tasks_version ON tasks(accept_version);

-- 每个任务恰好一行最终结果（task_id 主键）
CREATE TABLE IF NOT EXISTS task_results (
    task_id          TEXT PRIMARY KEY REFERENCES tasks(id),
    entry_name       TEXT NOT NULL,
    accept_version   TEXT NOT NULL,
    org_version_used TEXT NOT NULL,
    idx_version_used TEXT NOT NULL,
    result_json      TEXT NOT NULL,
    created_at       TEXT NOT NULL
);

-- 两道工序各自的中间/最终产物（整理产物在工序间可查、可被索引副本读取）
CREATE TABLE IF NOT EXISTS stage_outputs (
    task_id      TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    stage        TEXT NOT NULL CHECK (stage IN ('organize','index')),
    version      TEXT NOT NULL,
    instance_id  TEXT NOT NULL,
    path         TEXT,
    payload_json TEXT NOT NULL,
    created_at   TEXT NOT NULL,
    PRIMARY KEY (task_id, stage)
);

-- 工序级认领租约：worker 崩溃后由启动恢复 / 过期回收接管
CREATE TABLE IF NOT EXISTS stage_claims (
    stage       TEXT NOT NULL CHECK (stage IN ('organize','index')),
    task_id     TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    instance_id TEXT NOT NULL,
    claimed_ts  REAL NOT NULL,
    lease_until REAL NOT NULL,
    PRIMARY KEY (stage, task_id)
);
CREATE INDEX IF NOT EXISTS idx_claims_lease    ON stage_claims(lease_until);
CREATE INDEX IF NOT EXISTS idx_claims_instance ON stage_claims(instance_id);

CREATE TABLE IF NOT EXISTS replicas (
    instance_id            TEXT PRIMARY KEY,
    stage                  TEXT NOT NULL CHECK (stage IN ('organize','index')),
    pid                    INTEGER,
    host                   TEXT,
    started_at             TEXT NOT NULL,
    last_heartbeat_ts      REAL NOT NULL,
    status                 TEXT NOT NULL DEFAULT 'starting',
    configured_versions_json TEXT NOT NULL DEFAULT '[]'
);

CREATE TABLE IF NOT EXISTS replica_versions (
    instance_id TEXT NOT NULL REFERENCES replicas(instance_id) ON DELETE CASCADE,
    version     TEXT NOT NULL,
    state       TEXT NOT NULL CHECK (state IN ('loading','ready','blocked','error')),
    detail      TEXT,
    updated_ts  REAL NOT NULL,
    PRIMARY KEY (instance_id, version)
);

-- 配置加载门禁：blocked=1 时副本加载该版本会停在这里，直到运维放行
CREATE TABLE IF NOT EXISTS config_gates (
    instance_id TEXT NOT NULL,
    version     TEXT NOT NULL,
    blocked     INTEGER NOT NULL DEFAULT 1,
    updated_ts  REAL NOT NULL,
    PRIMARY KEY (instance_id, version)
);

-- 工序级流量开关：暂停后副本不再认领新任务（已在处理的不受影响），用于制造工序间积压
CREATE TABLE IF NOT EXISTS stage_control (
    stage      TEXT PRIMARY KEY CHECK (stage IN ('organize','index')),
    paused     INTEGER NOT NULL DEFAULT 0,
    updated_ts REAL NOT NULL
);
"""

DEFAULT_ENTRIES = ["web", "api", "ftp", "batch"]
DEFAULT_BASE_VERSION = "v1"


def connect(db_path: str | Path) -> sqlite3.Connection:
    """打开一个短连接。autocommit 模式，事务由调用方显式 BEGIN IMMEDIATE。"""
    path = Path(db_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(path), timeout=20.0, isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout=20000")
    conn.execute("PRAGMA foreign_keys=ON")
    return conn


def init_db(db_path: str | Path, seed_entries: list[str] | None = None) -> None:
    """建表并幂等写入规则包与默认入口。

    多个进程可能在同一时刻首次初始化同一个库（例如一次性拉起全部副本）；
    在某些挂载文件系统上并发建库会瞬时返回 disk I/O / locked，
    因此这里用全新连接做有限次重试（所有 DDL/种子均幂等）。
    """
    path = Path(db_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    entries = seed_entries or DEFAULT_ENTRIES
    last_exc: Optional[Exception] = None
    for attempt in range(8):
        conn = None
        try:
            conn = connect(db_path)
            # 显式确保回滚日志模式（若历史库是 WAL，这里会执行一次转换）
            conn.execute("PRAGMA journal_mode=DELETE")
            conn.executescript(SCHEMA)
            for version, pack in PACKS.items():
                conn.execute(
                    "INSERT INTO rule_versions(version, label, pack_json) VALUES (?,?,?) "
                    "ON CONFLICT(version) DO UPDATE SET label=excluded.label, pack_json=excluded.pack_json",
                    (version, pack["label"], json.dumps(pack, ensure_ascii=False)),
                )
            for name in entries:
                conn.execute(
                    "INSERT INTO entries(name, current_version) VALUES (?,?) "
                    "ON CONFLICT(name) DO NOTHING",
                    (name, DEFAULT_BASE_VERSION),
                )
            return
        except sqlite3.OperationalError as exc:
            last_exc = exc
            time.sleep(0.25 * (attempt + 1))
        finally:
            if conn is not None:
                try:
                    conn.close()
                except sqlite3.Error:
                    pass
    raise RuntimeError(f"初始化数据库失败（已重试 8 次）: {db_path}: {last_exc}")


def load_pack_from_db(conn: sqlite3.Connection, version: str) -> Dict[str, Any]:
    row = conn.execute(
        "SELECT pack_json FROM rule_versions WHERE version=?", (version,)
    ).fetchone()
    if row is None:
        raise KeyError(version)
    return json.loads(row["pack_json"])
