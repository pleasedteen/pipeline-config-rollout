"""工序处理副本（worker）。

每个进程是某一道工序（organize 整理文件 / index 生成索引）的一个可用副本，
以 ``--instance`` 标识（如 org-a、idx-a），并声明启动时要加载哪些版本的配套规则。

关键行为：
- 启动时先登记副本并恢复“上一轮自己遗留的认领”，因此同名实例重启后，
  被杀时正在处理的任务会回到队列并被继续处理；
- 配置加载在独立线程中按版本进行；``--load-gate v2`` 会设置/等待配置门禁，
  用于复现“某个副本卡在新版配置加载上”，不影响其他已就绪副本；
- 心跳线程每秒刷新副本存活时间并续租认领租约；
- 只认领“任务钉住版本”在本实例已 ready 的任务；
- 所有状态切换/结果写入都是 SQLite 事务，最终结果主键唯一，崩溃重放不产生第二份结果。

启动示例：
    python -m release_system.worker --db runtime/local/release.db \
        --input-dir data/input --work-dir runtime/local/work \
        --stage organize --instance org-a --versions v1,v2
"""

from __future__ import annotations

import argparse
import json
import os
import signal
import sys
import threading
import time
import traceback
from pathlib import Path
from typing import List, Optional

from . import core, rules
from .db import init_db

CONFIG_LOAD_STEP_SECONDS = 0.15
GATE_POLL_SECONDS = 0.2
IDLE_SLEEP_SECONDS = 0.25
REAP_INTERVAL_SECONDS = 2.0


class Worker:
    def __init__(self, db_path: str, input_dir: str, work_dir: str,
                 stage: str, instance_id: str, versions: List[str],
                 load_gate: Optional[str] = None):
        self.db_path = str(db_path)
        self.input_dir = str(input_dir)
        self.work_dir = Path(work_dir)
        self.stage = stage
        self.instance_id = instance_id
        self.versions = versions
        self.load_gate = load_gate
        self.stop_event = threading.Event()
        self._last_reap = 0.0
        self._heartbeat_thread: Optional[threading.Thread] = None
        self._loader_thread: Optional[threading.Thread] = None

    # -- 日志与可中断等待 ---------------------------------------------------
    def log(self, message: str) -> None:
        print(f"[{self.instance_id}|{self.stage}] {message}", flush=True)

    def wait(self, seconds: float) -> None:
        """处理规则中的模拟耗时；分片等待以便及时响应停止信号，期间心跳线程续租。"""
        end = time.time() + max(0.0, seconds)
        while time.time() < end:
            if self.stop_event.is_set():
                raise WorkerStopping()
            time.sleep(min(0.1, max(0.0, end - time.time())))

    # -- 生命周期 -----------------------------------------------------------
    def start_background(self) -> None:
        init_db(self.db_path)
        core.register_replica(self.db_path, self.instance_id, self.stage,
                              self.versions, pid=os.getpid())
        recovered = core.recover_instance(self.db_path, self.instance_id)
        if recovered:
            self.log(f"启动恢复：释放并回退了 {recovered} 条上一进程遗留的认领，任务将重新接续")
        else:
            self.log(f"副本登记完成 pid={os.getpid()}，配置版本={self.versions}")

        self._heartbeat_thread = threading.Thread(target=self._heartbeat_loop, name="heartbeat", daemon=True)
        self._loader_thread = threading.Thread(target=self._load_configs, name="config-loader", daemon=True)
        self._heartbeat_thread.start()
        self._loader_thread.start()

    def request_stop(self, *_) -> None:  # noqa: ANN002
        self.log("收到停止信号，将在当前任务的安全边界退出…")
        self.stop_event.set()

    def _heartbeat_loop(self) -> None:
        while not self.stop_event.is_set():
            try:
                core.heartbeat(self.db_path, self.instance_id)
            except Exception:  # noqa: BLE001
                self.log("心跳写入失败：\n" + traceback.format_exc())
            self.stop_event.wait(1.0)

    def _load_configs(self) -> None:
        """逐个加载版本配置；被门禁阻塞时停在 blocked 状态并轮询放行。

        加载在后台线程进行：即使某版本被门禁卡住，本副本已加载的旧版本
        仍可立即处理对应任务。
        """
        for version in self.versions:
            try:
                core.set_version_state(self.db_path, self.instance_id, version,
                                      "loading", "开始加载版本配套规则配置")
                self.wait(CONFIG_LOAD_STEP_SECONDS)
                if self.load_gate == version:
                    # 演练/运维显式要求在该版本加载处设置阻塞门禁
                    core.set_config_gate(self.db_path, self.instance_id, version, True)
                    self.log(f"版本 {version} 配置加载已设置阻塞门禁（等待 unblock-config / API 放行）")
                while True:
                    gate = core.get_config_gate(self.db_path, self.instance_id, version)
                    if gate is None or not gate["blocked"]:
                        break
                    core.set_version_state(
                        self.db_path, self.instance_id, version, "blocked",
                        "配置加载阻塞：等待 config-gate 放行",
                    )
                    self.stop_event.wait(GATE_POLL_SECONDS)
                    if self.stop_event.is_set():
                        return
                # 真正“载入”规则包（这里校验规则包存在且可构造）
                rules.get_pack(version)
                core.set_version_state(self.db_path, self.instance_id, version, "ready",
                                       f"版本 {version} 两道工序配套规则已加载")
                self.log(f"版本 {version} 配置加载完成，可处理钉版为 {version} 的任务")
            except WorkerStopping:
                return
            except Exception as exc:  # noqa: BLE001
                core.set_version_state(self.db_path, self.instance_id, version, "error", repr(exc))
                self.log(f"版本 {version} 配置加载失败: {exc}\n{traceback.format_exc()}")

    # -- 单轮处理（也供测试直接调用） ---------------------------------------
    def run_one_cycle(self) -> Optional[str]:
        if core.is_stage_paused(self.db_path, self.stage):
            return None
        task = core.claim_next(self.db_path, self.stage, self.instance_id)
        if task is None:
            now = time.time()
            if now - self._last_reap > REAP_INTERVAL_SECONDS:
                reaped = core.reap_expired_claims(self.db_path)
                if reaped:
                    self.log(f"回收了 {reaped} 条租约过期的认领")
                self._last_reap = now
            return None

        tid = task["id"]
        pinned = task["accept_version"]
        try:
            payload = json.loads(task.get("payload_json") or "{}")
            files = payload.get("files") or []
            options = payload.get("options") or {}
            self.log(f"认领任务 {tid}（入口 {task['entry_name']}，接单钉版 {pinned}）")

            if self.stage == "organize":
                artifact = rules.organize_rule(
                    pinned, tid, files, self.input_dir,
                    wait=self.wait, extra_delay_ms=int(options.get("org_delay_ms", 0) or 0),
                )
                task_dir = self.work_dir / tid
                task_dir.mkdir(parents=True, exist_ok=True)
                artifact_path = task_dir / "organized.json"
                tmp_path = task_dir / "organized.tmp.json"
                tmp_path.write_text(json.dumps(artifact, ensure_ascii=False, indent=2), encoding="utf-8")
                os.replace(tmp_path, artifact_path)  # 原子落盘
                ok = core.complete_organize(
                    self.db_path, tid, self.instance_id, pinned, artifact, str(artifact_path)
                )
                if not ok:
                    self.log(f"任务 {tid} 的整理完成提交未生效（认领可能已被回收），放弃本次结果")
                    return tid
                self.log(f"工序一完成 {tid}：实际使用 {artifact['marker']}，"
                         f"产物 {artifact_path}，指纹 {artifact['fingerprint']}")
            else:
                output = core.get_stage_output(self.db_path, tid, "organize")
                if output is None:
                    raise RuntimeError(f"找不到任务 {tid} 的整理产物，无法生成索引")
                artifact = json.loads(output["payload_json"])
                result = rules.index_rule(
                    pinned, artifact, wait=self.wait,
                    extra_delay_ms=int(options.get("idx_delay_ms", 0) or 0),
                )
                task_dir = self.work_dir / tid
                task_dir.mkdir(parents=True, exist_ok=True)
                result_path = task_dir / "index-result.json"
                tmp_path = task_dir / "index-result.tmp.json"
                tmp_path.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
                os.replace(tmp_path, result_path)
                ok = core.complete_index(
                    self.db_path, tid, self.instance_id, pinned, result, str(result_path)
                )
                if not ok:
                    self.log(f"任务 {tid} 的索引完成提交未生效（认领可能已被回收），放弃本次结果")
                    return tid
                self.log(f"工序二完成 {tid}：实际使用 {result['markers']['index']}；{result['headline']}")
            return tid
        except WorkerStopping:
            self.log(f"任务 {tid} 处理中途收到停止信号，认领将由重启恢复/租约回收接管")
            raise
        except Exception as exc:  # noqa: BLE001
            self.log(f"任务 {tid} 处理失败: {exc}\n{traceback.format_exc()}")
            try:
                core.fail_task(self.db_path, tid, self.stage, f"{type(exc).__name__}: {exc}")
            except Exception:  # noqa: BLE001
                traceback.print_exc()
            return tid

    def run_forever(self) -> int:
        self.start_background()
        signal.signal(signal.SIGTERM, self.request_stop)
        signal.signal(signal.SIGINT, self.request_stop)
        self.log("进入认领循环")
        while not self.stop_event.is_set():
            try:
                processed = self.run_one_cycle()
            except WorkerStopping:
                break
            except Exception:  # noqa: BLE001 - 循环不能因意外退出
                self.log("认领循环异常：\n" + traceback.format_exc())
                self.stop_event.wait(1.0)
                continue
            if processed is None:
                self.stop_event.wait(IDLE_SLEEP_SECONDS)
        self.log("已停止")
        return 0


class WorkerStopping(BaseException):
    """收到停止信号，需要中断当前等待/处理。"""


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="规则发布系统 · 工序处理副本")
    parser.add_argument("--db", required=True)
    parser.add_argument("--input-dir", required=True)
    parser.add_argument("--work-dir", required=True)
    parser.add_argument("--stage", required=True, choices=["organize", "index"],
                        help="本副本所属工序组")
    parser.add_argument("--instance", required=True, help="副本唯一标识，同名重启即恢复自己的遗留认领")
    parser.add_argument("--versions", required=True, help="启动时加载的版本，逗号分隔，如 v1,v2")
    parser.add_argument("--load-gate", default=None,
                        help="在加载该版本配置时设置阻塞门禁（用于复现配置加载阻塞）")
    args = parser.parse_args(argv)

    versions = [v.strip() for v in args.versions.split(",") if v.strip()]
    worker = Worker(args.db, args.input_dir, args.work_dir, args.stage,
                    args.instance, versions, load_gate=args.load_gate)
    return worker.run_forever()


if __name__ == "__main__":
    raise SystemExit(main())
