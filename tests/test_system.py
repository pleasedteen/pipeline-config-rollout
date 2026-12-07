"""核心状态机与规则的单元测试（不依赖第三方库）。

运行：
    python3 -m unittest discover -s tests -v
"""

from __future__ import annotations

import json
import shutil
import tempfile
import unittest
from pathlib import Path

import sys
ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from release_system import core, rules  # noqa: E402
from release_system.db import init_db  # noqa: E402
from release_system.worker import Worker  # noqa: E402

INPUT_DIR = ROOT / "data" / "input"


class RuleTests(unittest.TestCase):
    def test_versions_produce_distinct_outputs(self):
        artifacts = {}
        results = {}
        for v in ("v1", "v2", "v3"):
            art = rules.organize_rule(v, f"T-{v}", ["news_01.txt", "logs_02.txt", "config_03.ini", "orders.csv"],
                                      INPUT_DIR, wait=lambda _s: None)
            artifacts[v] = art
            res = rules.index_rule(v, art, wait=lambda _s: None)
            results[v] = res
            self.assertEqual(res["version"], v)
            self.assertIn(f"IDX-RULE-{v}", json.dumps(res, ensure_ascii=False))
        self.assertEqual(results["v1"]["scheme"], "token-list")
        self.assertEqual(results["v2"]["scheme"], "inverted-json")
        self.assertEqual(results["v3"]["scheme"], "category-shard")
        headlines = {r["headline"] for r in results.values()}
        self.assertEqual(len(headlines), 3)
        # 确定性：同样输入重放，整理指纹与索引结果一致（崩溃重放不会产生差异）
        art2 = rules.organize_rule("v2", "T-v2-again", ["news_01.txt", "logs_02.txt"],
                                  INPUT_DIR, wait=lambda _s: None)
        art1_same_input = rules.organize_rule("v2", "T-v2", ["news_01.txt", "logs_02.txt"],
                                              INPUT_DIR, wait=lambda _s: None)
        self.assertEqual(art2["fingerprint"], art1_same_input["fingerprint"])
        res2 = rules.index_rule("v2", art2, wait=lambda _s: None)
        res1 = rules.index_rule("v2", art1_same_input, wait=lambda _s: None)
        self.assertEqual(json.dumps(res2["index"], sort_keys=True),
                         json.dumps(res1["index"], sort_keys=True))

    def test_path_traversal_rejected(self):
        with self.assertRaises(rules.RuleError):
            rules.validate_files(INPUT_DIR, ["../../etc/passwd"])


class RoundLifecycleTests(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="rs-test-"))
        self.db = self.tmp / "test.db"
        self.work = self.tmp / "work"
        init_db(self.db)

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _add_ready_replica(self, instance, stage, versions):
        core.register_replica(self.db, instance, stage, versions)
        for v in versions:
            core.set_version_state(self.db, instance, v, "ready")
            core.heartbeat(self.db, instance)

    def test_gate_switch_pause_resume_rollback(self):
        rid = core.create_round(self.db, "v2", [["web", "api"], ["ftp", "batch"]])["id"]
        # 无任何 v2 副本 -> 门禁拦截
        with self.assertRaises(core.ApiError) as ctx:
            core.switch_next_batch(self.db, rid)
        self.assertEqual(ctx.exception.code, "GATE_NOT_READY")
        self.assertEqual({e["current_version"] for e in core.list_entries(self.db)}, {"v1"})

        # 只就绪 organize v2，index 缺 -> 仍拦截
        self._add_ready_replica("org-a", "organize", ["v1", "v2"])
        with self.assertRaises(core.ApiError) as ctx:
            core.switch_next_batch(self.db, rid)
        self.assertEqual(ctx.exception.code, "GATE_NOT_READY")

        self._add_ready_replica("idx-a", "index", ["v1", "v2"])
        out = core.switch_next_batch(self.db, rid)
        self.assertEqual(out["switched_batch"]["seq"], 1)
        versions = {e["name"]: e["current_version"] for e in core.list_entries(self.db)}
        self.assertEqual(versions, {"web": "v2", "api": "v2", "ftp": "v1", "batch": "v1"})

        core.pause_round(self.db, rid)
        with self.assertRaises(core.ApiError) as ctx:
            core.switch_next_batch(self.db, rid)
        self.assertEqual(ctx.exception.code, "ROUND_PAUSED")

        core.resume_round(self.db, rid)
        out = core.switch_next_batch(self.db, rid)
        self.assertEqual(out["round"]["status"], "done")
        versions = {e["name"]: e["current_version"] for e in core.list_entries(self.db)}
        self.assertEqual(set(versions.values()), {"v2"})

        # 新一轮 v3：只切第一批后回退，各入口回到各自快照
        self._add_ready_replica("org-v3", "organize", ["v1", "v2", "v3"])
        self._add_ready_replica("idx-v3", "index", ["v1", "v2", "v3"])
        rid2 = core.create_round(self.db, "v3", [["web"], ["api", "ftp", "batch"]])["id"]
        core.switch_next_batch(self.db, rid2)  # web -> v3
        core.rollback_round(self.db, rid2)
        versions = {e["name"]: e["current_version"] for e in core.list_entries(self.db)}
        self.assertEqual(versions, {"web": "v2", "api": "v2", "ftp": "v2", "batch": "v2"})

    def test_active_round_rejected(self):
        core.create_round(self.db, "v2", [["web"]])
        with self.assertRaises(core.ApiError) as ctx:
            core.create_round(self.db, "v2", [["api"]])
        self.assertEqual(ctx.exception.code, "ACTIVE_ROUND_EXISTS")


class PipelinePinAndRestartTests(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="rs-pipe-"))
        self.db = self.tmp / "test.db"
        self.work = self.tmp / "work"
        self.work.mkdir()
        init_db(self.db)
        core.register_replica(self.db, "org-test", "organize", ["v1", "v2"])
        core.register_replica(self.db, "idx-test", "index", ["v1", "v2"])
        for v in ("v1", "v2"):
            core.set_version_state(self.db, "org-test", v, "ready")
            core.set_version_state(self.db, "idx-test", v, "ready")
        core.heartbeat(self.db, "org-test")
        core.heartbeat(self.db, "idx-test")

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _worker(self, stage, instance):
        return Worker(self.db, INPUT_DIR, self.work, stage, instance, ["v1", "v2"])

    def test_pinned_version_flows_through_both_stages_and_one_result(self):
        task = core.accept_task(self.db, "web", ["news_01.txt", "orders.csv"],
                                input_dir=INPUT_DIR)
        tid = task["id"]
        self.assertEqual(task["accept_version"], "v1")
        self.assertEqual(self._worker("organize", "org-test").run_one_cycle(), tid)
        self.assertEqual(core.get_task(self.db, tid)["status"], "organized")
        self.assertEqual(self._worker("index", "idx-test").run_one_cycle(), tid)
        final = core.get_task(self.db, tid)
        self.assertEqual(final["status"], "done")
        self.assertEqual(final["org_version_used"], "v1")
        self.assertEqual(final["idx_version_used"], "v1")
        self.assertEqual(final["result_row_count"], 1)
        stats = core.count_results(self.db)
        self.assertEqual(stats["duplicate_result_groups"], 0)
        self.assertEqual(stats["results"], 1)

    def test_version_pin_survives_entry_switch_and_rollback(self):
        # web 先在 v1 接单；随后发布切到 v2 并回退到 v1
        task = core.accept_task(self.db, "web", ["news_01.txt"], input_dir=INPUT_DIR)
        tid = task["id"]
        conn = core.connect(self.db)
        try:
            conn.execute("UPDATE entries SET current_version='v2' WHERE name='web'")
        finally:
            conn.close()
        # 任务还没开始整理；即使入口已切版本，worker 仍按钉版 v1 处理
        self._worker("organize", "org-test").run_one_cycle()
        conn = core.connect(self.db)
        try:
            conn.execute("UPDATE entries SET current_version='v1' WHERE name='web'")
        finally:
            conn.close()
        self._worker("index", "idx-test").run_one_cycle()
        final = core.get_task(self.db, tid)
        self.assertEqual(final["accept_version"], "v1")
        self.assertEqual(final["org_version_used"], "v1")
        self.assertEqual(final["idx_version_used"], "v1")

    def test_crash_recovery_reclaims_claim(self):
        task = core.accept_task(self.db, "api", ["news_01.txt"], input_dir=INPUT_DIR)
        tid = task["id"]
        # 第一次整理被“崩溃”：认领已写入、状态 organizing，但不提交完成
        claimed = core.claim_next(self.db, "organize", "org-test")
        self.assertEqual(claimed["id"], tid)
        self.assertEqual(core.get_task(self.db, tid)["status"], "organizing")
        # 同名实例重启恢复
        recovered = core.recover_instance(self.db, "org-test")
        self.assertEqual(recovered, 1)
        self.assertEqual(core.get_task(self.db, tid)["status"], "accepted")
        # 重新处理并走完
        self._worker("organize", "org-test").run_one_cycle()
        self._worker("index", "idx-test").run_one_cycle()
        final = core.get_task(self.db, tid)
        self.assertEqual(final["status"], "done")
        self.assertEqual(final["result_row_count"], 1)


if __name__ == "__main__":
    unittest.main(verbosity=2)
