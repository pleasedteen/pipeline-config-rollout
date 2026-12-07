"""运维命令行：通过控制服务 HTTP API 操作规则发布系统。

常用：
    export RELEASE_BASE_URL=http://127.0.0.1:8080
    python -m release_system.cli status
    python -m release_system.cli readiness --version v2
    python -m release_system.cli plan --to v2 --batch web,api --batch ftp,batch
    python -m release_system.cli switch
    python -m release_system.cli pause | resume | rollback
    python -m release_system.cli entries
    python -m release_system.cli submit web --files news_01.txt,orders.csv
    python -m release_system.cli tasks
    python -m release_system.cli task T-0001-AB12CD
    python -m release_system.cli block-config org-b v2   # / unblock-config
    python -m release_system.cli pause-stage index        # / resume-stage
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Dict, Optional


class CliError(Exception):
    def __init__(self, message: str, code: int = 1):
        super().__init__(message)
        self.code = code


class Client:
    def __init__(self, base_url: str):
        self.base_url = base_url.rstrip("/")

    def request(self, method: str, path: str, body: Optional[Dict[str, Any]] = None,
                query: Optional[Dict[str, Any]] = None) -> Any:
        url = self.base_url + path
        if query:
            url += "?" + urllib.parse.urlencode({k: v for k, v in query.items() if v is not None})
        data = None
        headers = {"Accept": "application/json"}
        if body is not None:
            data = json.dumps(body, ensure_ascii=False).encode("utf-8")
            headers["Content-Type"] = "application/json; charset=utf-8"
        req = urllib.request.Request(url, data=data, method=method, headers=headers)
        try:
            with urllib.request.urlopen(req, timeout=15) as resp:
                raw = resp.read().decode("utf-8")
                return json.loads(raw) if raw else {}
        except urllib.error.HTTPError as exc:
            try:
                payload = json.loads(exc.read().decode("utf-8"))
                err = payload.get("error", {})
                raise CliError(
                    f"HTTP {exc.code} {err.get('code', '')}: {err.get('message', '')}"
                    + (f"\n详情: {json.dumps(err.get('details'), ensure_ascii=False, indent=2)}"
                       if err.get("details") else ""),
                    code=2,
                ) from exc
            except CliError:
                raise
            except Exception as exc2:  # noqa: BLE001
                raise CliError(f"HTTP {exc.code}: {exc2}") from exc2
        except urllib.error.URLError as exc:
            raise CliError(f"无法连接控制服务 {self.base_url}: {exc.reason}。"
                           f"请先启动 python -m release_system.control_server") from exc


# ---------------------------------------------------------------------------
# 人类可读输出
# ---------------------------------------------------------------------------

def print_json(obj: Any) -> None:
    print(json.dumps(obj, ensure_ascii=False, indent=2))


def cmd_health(c: Client, args) -> int:
    print_json(c.request("GET", "/api/health"))
    return 0


def cmd_versions(c: Client, args) -> int:
    data = c.request("GET", "/api/versions")
    for v in data["versions"]:
        print(f"{v['version']:<4} {v['label']}")
        print(f"     整理规则 {v['organize_marker']}（{v['organize_mode']}）"
              f" / 索引规则 {v['index_marker']}（{v['index_mode']}）")
    return 0


def cmd_entries(c: Client, args) -> int:
    data = c.request("GET", "/api/entries")
    print("入口        当前接单版本   规则包")
    for e in data["entries"]:
        print(f"{e['name']:<11} {e['current_version']:<14} {e.get('version_label') or ''}")
    return 0


def cmd_readiness(c: Client, args) -> int:
    r = c.request("GET", "/api/readiness", query={"version": args.version})
    print(f"目标版本 {r['version']}：{'✔ 两道工序均有可用新版副本，允许切换批次' if r['can_switch_batch'] else '✘ 门禁未通过，不能切换批次'}")
    for stage in ("organize", "index"):
        s = r["stages"][stage]
        title = "工序一 · 整理文件" if stage == "organize" else "工序二 · 生成索引"
        print(f"\n[{title}] 可接新版任务: {'是' if s['can_serve_new_version'] else '否'}")
        print(f"  就绪副本: {', '.join(s['ready_replicas']) or '（无）'}")
        for p in s["pending_replicas"]:
            print(f"  未就绪副本: {p['instance_id']} state={p['state']} — {p['reason']}")
    return 0 if r["can_switch_batch"] else 3


def cmd_queue(c: Client, args) -> int:
    q = c.request("GET", "/api/queue")
    print("任务状态计数:", json.dumps(q["status_counts"], ensure_ascii=False))
    print("工序认领中  :", json.dumps(q["claims_by_stage"], ensure_ascii=False))
    print(f"工序间积压(organized): {q['organized_backlog']}")
    print("工序暂停状态:", json.dumps(q["stage_paused"], ensure_ascii=False))
    print("心跳新鲜副本:", json.dumps(q["active_replicas_by_stage"], ensure_ascii=False))
    return 0


def cmd_replicas(c: Client, args) -> int:
    data = c.request("GET", "/api/replicas")
    for r in data["replicas"]:
        hb = "新鲜" if r["heartbeat_fresh"] else "心跳过期"
        print(f"{r['instance_id']:<14} {r['stage']:<9} pid={r['pid']} {hb}")
        for v in r["versions"]:
            print(f"    - {v['version']:<4} {v['state']:<9} {v.get('detail') or ''}")
    return 0


def _task_line(t: Dict[str, Any]) -> str:
    headline = ""
    if t.get("result"):
        headline = t["result"].get("headline", "")
    elif t.get("error"):
        headline = "ERROR: " + t["error"]
    return (f"{t['id']:<16} {t['entry_name']:<7} 钉版={t['accept_version']:<4} "
            f"整理={t.get('org_version_used') or '-':<4} 索引={t.get('idx_version_used') or '-':<4} "
            f"状态={t['status']:<10} {headline[:96]}")


def cmd_tasks(c: Client, args) -> int:
    data = c.request("GET", "/api/tasks",
                     query={"entry": args.entry, "status": args.status, "limit": args.limit})
    if args.json:
        print_json(data)
        return 0
    for t in data["tasks"]:
        print(_task_line(t))
    print(f"\n共 {len(data['tasks'])} 条（可用 --entry/--status 过滤，--json 看完整结果）")
    return 0


def cmd_task(c: Client, args) -> int:
    data = c.request("GET", f"/api/tasks/{urllib.parse.quote(args.task_id)}")
    t = data["task"]
    print(_task_line(t))
    print(f"\n入口: {t['entry_name']}  接单时间: {t['accepted_at']}  接单钉版: {t['accept_version']}")
    print(f"整理实例: {t.get('org_instance')}  实际版本: {t.get('org_version_used')}  完成: {t.get('org_finished_at')}")
    print(f"索引实例: {t.get('idx_instance')}  实际版本: {t.get('idx_version_used')}  完成: {t.get('idx_finished_at')}")
    print(f"最终结果行数: {t.get('result_row_count')}")
    if t.get("result"):
        print("\n最终结果:")
        print(json.dumps(t["result"], ensure_ascii=False, indent=2))
    if t.get("error"):
        print(f"\n错误: {t['error']}")
    return 0


def cmd_rounds(c: Client, args) -> int:
    data = c.request("GET", "/api/rounds")
    for r in data["rounds"]:
        print(f"轮次 #{r['id']} 目标={r['target_version']} 状态={r['status']}（{r['status_label']}）"
              f" 批次进度={r['switched_batches']}/{r['total_batches']}")
        for b in r["batches"]:
            print(f"   第{b['seq']}批 [{b['status']}] {', '.join(b['entries'])}"
                  + (f"  @{b['switched_at']}" if b["switched_at"] else ""))
        for s in r["snapshots"]:
            print(f"   发布前快照 {s['entry_name']} -> {s['base_version']}")
    if not data["rounds"]:
        print("暂无发布轮次")
    return 0


def cmd_round(c: Client, args) -> int:
    print_json(c.request("GET", f"/api/rounds/{args.round_id}"))
    return 0


def _round_action(c: Client, action: str, round_id: Optional[int]) -> int:
    path = "/api/rounds" if round_id is None else f"/api/rounds/{round_id}"
    if round_id is None:
        data = c.request("GET", "/api/rounds")
        active = data.get("active")
        if not active:
            raise CliError("当前没有进行中的轮次；请先用 plan 创建")
        rid = active["id"]
        path = f"/api/rounds/{rid}/{action}"
    else:
        path = f"/api/rounds/{round_id}/{action}"
    result = c.request("POST", path, {})
    rnd = result.get("round", {})
    print(f"操作 {action} 完成：轮次 #{rnd.get('id')} 状态={rnd.get('status')}（{rnd.get('status_label','')}）")
    if action == "switch":
        b = result.get("switched_batch", {})
        print(f"  已切换第 {b.get('seq')} 批: {', '.join(b.get('entries', []))} -> {result.get('target_version')}")
        rd = result.get("readiness", {})
        print(f"  切换后门禁复查 can_switch={rd.get('can_switch_batch')}")
    if action == "rollback":
        for item in result.get("restored_entries", []):
            print(f"  入口 {item['entry']} 恢复为本轮前版本 {item['restored_version']}")
        print(f"  {result.get('note','')}")
    if action in ("pause", "resume"):
        print(f"  {result.get('note', '')}")
    return 0


def cmd_plan(c: Client, args) -> int:
    batches = [b.split(",") for b in args.batch]
    payload = {"target_version": args.to, "batches": batches, "note": args.note}
    data = c.request("POST", "/api/rounds", payload)
    r = data["round"]
    print(f"已创建发布轮次 #{r['id']}：目标版本 {r['target_version']}，共 {r['total_batches']} 批")
    for b in r["batches"]:
        print(f"  第{b['seq']}批: {', '.join(b['entries'])}")
    print("下一步：python -m release_system.cli switch （每批切换前自动检查两道工序门禁）")
    return 0


def cmd_submit(c: Client, args) -> int:
    files = [f.strip() for f in args.files.split(",") if f.strip()]
    options = {}
    if args.org_delay_ms:
        options["org_delay_ms"] = args.org_delay_ms
    if args.idx_delay_ms:
        options["idx_delay_ms"] = args.idx_delay_ms
    data = c.request("POST", f"/api/entries/{urllib.parse.quote(args.entry)}/tasks",
                     {"files": files, "options": options, "ref": args.ref})
    t = data["task"]
    print(f"已接单 {t['id']}：入口={t['entry_name']} 接单瞬间钉版={t['accept_version']}")
    print(f"  文件={files} options={options}")
    print(f"  查询: python -m release_system.cli task {t['id']}")
    return 0


def cmd_gate(c: Client, args) -> int:
    blocked = args.action == "block-config"
    data = c.request("POST", "/api/config-gates",
                     {"instance_id": args.instance, "version": args.version, "blocked": blocked})
    g = data["gate"]
    print(f"配置门禁 {g['instance_id']}/{g['version']} blocked={g['blocked']}")
    if not blocked:
        print("副本配置加载线程将继续完成该版本加载并转为 ready")
    return 0


def cmd_stage_control(c: Client, args) -> int:
    paused = args.action == "pause-stage"
    data = c.request("POST", "/api/stage-control", {"stage": args.stage, "paused": paused})
    print(f"工序 {data['stage']} 已{'暂停认领（制造积压）' if paused else '恢复认领（开始排空）'}")
    print(f"当前队列: {json.dumps(data.get('queue', {}).get('status_counts'), ensure_ascii=False)}")
    return 0


def cmd_status(c: Client, args) -> int:
    entries = c.request("GET", "/api/entries")["entries"]
    rounds = c.request("GET", "/api/rounds")
    q = c.request("GET", "/api/queue")
    versions = c.request("GET", "/api/versions")["versions"]
    target = rounds["active"]["target_version"] if rounds.get("active") else (versions[-1]["version"] if versions else "v1")
    rd = c.request("GET", "/api/readiness", query={"version": target})

    print("=" * 72)
    print("规则发布系统 · 运维总览")
    print("=" * 72)
    print("\n[入口当前接单版本]")
    for e in entries:
        print(f"  {e['name']:<10} -> {e['current_version']}")
    print(f"\n[进行中轮次] {('#' + str(rounds['active']['id']) + ' -> ' + rounds['active']['target_version'] + ' ' + rounds['active']['status_label']) if rounds.get('active') else '无'}")
    print(f"[门禁] 目标 {target}: "
          f"organize ready={rd['stages']['organize']['ready_replicas'] or '无'} | "
          f"index ready={rd['stages']['index']['ready_replicas'] or '无'} | "
          f"可切换={rd['can_switch_batch']}")
    print(f"[队列] 状态计数={json.dumps(q['status_counts'], ensure_ascii=False)} "
          f"工序间积压={q['organized_backlog']} 认领={json.dumps(q['claims_by_stage'], ensure_ascii=False)}")
    results = c.request("GET", "/api/tasks", query={"limit": 5})["tasks"]
    print("\n[最近任务]")
    for t in results[:5]:
        print("  " + _task_line(t))
    print("\n常用操作: plan / switch / pause / resume / rollback / tasks / task <id> / replicas / readiness")
    return 0


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="releasectl", description="规则发布系统运维 CLI")
    p.add_argument("--base-url", default=os.environ.get("RELEASE_BASE_URL", "http://127.0.0.1:8080"),
                   help="控制服务地址（也可用环境变量 RELEASE_BASE_URL）")
    sub = p.add_subparsers(dest="command", required=True)

    sub.add_parser("health", help="健康检查").set_defaults(func=cmd_health)
    sub.add_parser("versions", help="列出规则版本包").set_defaults(func=cmd_versions)
    sub.add_parser("entries", help="查询各入口当前接单版本").set_defaults(func=cmd_entries)
    sp = sub.add_parser("readiness", help="查询两道工序对某版本的新版就绪情况")
    sp.add_argument("--version", default=None)
    sp.set_defaults(func=cmd_readiness)
    sub.add_parser("queue", help="队列/积压/认领统计").set_defaults(func=cmd_queue)
    sub.add_parser("replicas", help="副本与各版本配置加载状态").set_defaults(func=cmd_replicas)
    sub.add_parser("status", help="运维总览").set_defaults(func=cmd_status)

    sp = sub.add_parser("tasks", help="查询任务列表")
    sp.add_argument("--entry"); sp.add_argument("--status")
    sp.add_argument("--limit", type=int, default=50); sp.add_argument("--json", action="store_true")
    sp.set_defaults(func=cmd_tasks)

    sp = sub.add_parser("task", help="查询单个任务的最终结果与两道工序实际版本")
    sp.add_argument("task_id"); sp.set_defaults(func=cmd_task)

    sub.add_parser("rounds", help="列出全部发布轮次").set_defaults(func=cmd_rounds)
    sp = sub.add_parser("round", help="查看轮次详情")
    sp.add_argument("round_id", type=int); sp.set_defaults(func=cmd_round)

    sp = sub.add_parser("plan", help="创建发布轮次并指定每批包含哪些入口")
    sp.add_argument("--to", required=True, help="目标版本，如 v2")
    sp.add_argument("--batch", action="append", required=True,
                    help="一批入口，逗号分隔；可重复多次表示多批，如 --batch web,api --batch ftp,batch")
    sp.add_argument("--note", default=None)
    sp.set_defaults(func=cmd_plan)

    for name, action in (("switch", "switch"), ("pause", "pause"), ("resume", "resume"), ("rollback", "rollback")):
        sp = sub.add_parser(name, help=f"{name} 当前活动轮次（或用 --round 指定）")
        sp.add_argument("--round", type=int, default=None, dest="round_id")
        sp.set_defaults(func=lambda c, a, act=action: _round_action(c, act, a.round_id))

    sp = sub.add_parser("submit", help="模拟某入口提交任务")
    sp.add_argument("entry")
    sp.add_argument("--files", required=True, help="输入目录中的文件名，逗号分隔")
    sp.add_argument("--org-delay-ms", type=int, default=0, help="测试钩子：整理工序额外耗时")
    sp.add_argument("--idx-delay-ms", type=int, default=0, help="测试钩子：索引工序额外耗时")
    sp.add_argument("--ref", default=None)
    sp.set_defaults(func=cmd_submit)

    sp = sub.add_parser("block-config", help="阻塞某副本加载某版本配置（复现配置加载阻塞）")
    sp.add_argument("instance"); sp.add_argument("version")
    sp.set_defaults(func=cmd_gate, action="block-config")
    sp = sub.add_parser("unblock-config", help="放行配置加载门禁")
    sp.add_argument("instance"); sp.add_argument("version")
    sp.set_defaults(func=cmd_gate, action="unblock-config")

    sp = sub.add_parser("pause-stage", help="暂停某工序认领新任务（制造工序间积压）")
    sp.add_argument("stage", choices=["organize", "index"])
    sp.set_defaults(func=cmd_stage_control, action="pause-stage")
    sp = sub.add_parser("resume-stage", help="恢复某工序认领并排空积压")
    sp.add_argument("stage", choices=["organize", "index"])
    sp.set_defaults(func=cmd_stage_control, action="resume-stage")
    return p


def main(argv: Optional[list[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    client = Client(args.base_url)
    try:
        return int(args.func(client, args) or 0)
    except CliError as e:
        print(f"错误: {e}", file=sys.stderr)
        return e.code
    except KeyboardInterrupt:
        return 130


if __name__ == "__main__":
    raise SystemExit(main())
