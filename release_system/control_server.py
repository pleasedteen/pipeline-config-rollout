"""发布控制服务（“发布进程”）。

职责：
- 接收各入口提交的任务，在接单瞬间写入入口当前版本（版本钉住）；
- 提供运维 API：计划轮次、按批切换（带两道工序门禁）、暂停/恢复/回退、
  入口接单版本查询、工序新版就绪查询、副本/队列/任务结果查询；
- 本身不执行文件整理或索引：处理链由独立的 worker 副本直接读 SQLite 推进，
  因此本进程退出期间，已接单任务仍能被 worker 做完；重启后运维状态完整保留。

启动：
    python -m release_system.control_server --db runtime/local/release.db \
        --input-dir data/input --host 127.0.0.1 --port 8080
"""

from __future__ import annotations

import argparse
import json
import re
import sys
import traceback
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

from . import core
from .db import init_db

DASHBOARD_HTML = """<!DOCTYPE html>
<html lang="zh-CN"><head><meta charset="utf-8">
<title>规则发布系统 · 运维仪表盘</title>
<style>
 body{font-family:-apple-system,"Segoe UI",Roboto,"PingFang SC","Microsoft YaHei",monospace;
      margin:0;background:#0f1420;color:#d7e0f0;font-size:13px}
 header{padding:14px 20px;background:#182236;border-bottom:1px solid #2a3a58;display:flex;justify-content:space-between}
 h1{font-size:17px;margin:0}.wrap{padding:16px 20px;display:grid;grid-template-columns:1fr 1fr;gap:14px}
 .card{background:#161e2e;border:1px solid #28364f;border-radius:8px;padding:12px 14px}
 .card h2{font-size:14px;margin:0 0 10px;color:#8fc1ff}
 table{border-collapse:collapse;width:100%}td,th{border-bottom:1px solid #243049;padding:4px 8px;text-align:left;white-space:nowrap}
 th{color:#7f93b5;font-weight:600}
 .v{color:#7ee0a3;font-weight:700}.warn{color:#ffcc66}.bad{color:#ff8a8a}
 .full{grid-column:1/3}.muted{color:#7f93b5}.ok{color:#7ee0a3}
 pre{white-space:pre-wrap;word-break:break-all;margin:0}
 button{background:#24406e;color:#eaf2ff;border:0;border-radius:5px;padding:5px 12px;margin-right:6px;cursor:pointer}
</style></head>
<body>
<header><h1>规则发布系统 · 多入口 / 两道工序</h1>
<span class="muted" id="clock"></span></header>
<div class="wrap">
 <div class="card"><h2>各入口当前接单版本</h2><table id="entries"><thead><tr>
  <th>入口</th><th>接单版本</th><th>规则包</th></tr></thead><tbody></tbody></table></div>
 <div class="card"><h2>工序新版就绪（门禁）</h2><div id="readiness"></div></div>
 <div class="card"><h2>发布轮次 / 批次</h2><div id="rounds"></div></div>
 <div class="card"><h2>队列与副本</h2><div id="queue"></div></div>
 <div class="card full"><h2>任务与两道工序实际版本
   <button onclick="load()">刷新</button><span class="muted">每 3 秒自动刷新</span></h2>
   <table id="tasks"><thead><tr><th>任务</th><th>入口</th><th>接单钉版</th>
   <th>整理实⽤</th><th>索引实⽤</th><th>状态</th><th>结果摘要</th></tr></thead>
   <tbody></tbody></table></div>
</div>
<script>
async function get(p){const r=await fetch(p);return r.json();}
function esc(s){return String(s??'').replace(/[&<>]/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;'}[c]));}
function statusClass(s){return s==='done'?'ok':(s==='failed'?'bad':'warn');}
async function load(){
 try{
  const [entries,rd,rounds,q,tasks]=await Promise.all([
    get('/api/entries'),get('/api/readiness'),get('/api/rounds'),get('/api/queue'),
    get('/api/tasks?limit=30')]);
  document.querySelector('#entries tbody').innerHTML=entries.map(e=>
    `<tr><td>${esc(e.name)}</td><td class="v">${esc(e.current_version)}</td><td class="muted">${esc(e.version_label||'')}</td></tr>`).join('');
  document.getElementById('readiness').innerHTML=['organize','index'].map(st=>{
    const s=rd.stages[st];
    return `<div style="margin-bottom:8px"><b>${st==='organize'?'工序一 · 整理文件':'工序二 · 生成索引'}</b>
      目标 ${esc(rd.version)}：${s.can_serve_new_version?'<span class="ok">✔ 已有可用新版副本</span>':'<span class="bad">✘ 尚无可用新版副本</span>'}
      <div class="muted">ready: ${s.ready_replicas.map(esc).join(', ')||'—'}</div>
      ${s.pending_replicas.map(p=>`<div class="muted">… ${esc(p.instance_id)}: ${esc(p.state)}（${esc(p.reason)}）</div>`).join('')}</div>`;
  }).join('') + `<div>整体可切换批次：${rd.can_switch_batch?'<span class="ok">是</span>':'<span class="bad">否</span>'}</div>`;
  document.getElementById('rounds').innerHTML=rounds.slice(0,3).map(r=>
    `<div style="margin-bottom:8px"><b>#${r.id} → ${esc(r.target_version)}</b>
     <span class="${r.status==='rolled_back'?'bad':r.status==='done'?'ok':'warn'}">${esc(r.status_label)}</span>
     <span class="muted">批次 ${r.switched_batches}/${r.total_batches}</span>
     <pre>${r.batches.map(b=>`  第${b.seq}批 [${b.status}] ${b.entries.join(', ')}`).join('\\n')}
     ${r.snapshots.map(s=>`  快照 ${s.entry_name} -> ${s.base_version}`).join('\\n')}</pre></div>`).join('') || '<span class="muted">暂无轮次</span>';
  document.getElementById('queue').innerHTML=
    `<pre>${JSON.stringify(q.status_counts,null,0)}</pre>
     <div>认领中：${JSON.stringify(q.claims_by_stage)}</div>
     <div>工序暂停：${JSON.stringify(q.stage_paused)}</div>
     <div>活跃副本：${JSON.stringify(q.active_replicas_by_stage)}</div>
     <div class="warn">工序间积压 organized = ${q.organized_backlog}</div>`;
  document.querySelector('#tasks tbody').innerHTML=tasks.map(t=>
    `<tr><td>${esc(t.id)}</td><td>${esc(t.entry_name)}</td><td class="v">${esc(t.accept_version)}</td>
     <td>${esc(t.org_version_used||'—')}</td><td>${esc(t.idx_version_used||'—')}</td>
     <td class="${statusClass(t.status)}">${esc(t.status)}</td>
     <td style="white-space:normal;max-width:520px">${esc(t.result? t.result.headline : (t.error||''))}</td></tr>`).join('');
  document.getElementById('clock').textContent=new Date().toLocaleString('zh-CN');
 }catch(e){document.getElementById('clock').textContent='API 连接失败: '+e;}
}
load();setInterval(load,3000);
</script></body></html>"""


class ControlHandler(BaseHTTPRequestHandler):
    server_version = "ReleaseSystemControl/1.0"

    # 由 main() 挂到 server 上
    db_path: str = ""
    input_dir: str = ""

    def log_message(self, fmt: str, *args) -> None:  # 简洁访问日志
        sys.stdout.write(f"[control] {self.address_string()} {fmt % args}\n")
        sys.stdout.flush()

    # -- 基础工具 -----------------------------------------------------------
    def _send_json(self, obj: Any, status: int = 200) -> None:
        body = json.dumps(obj, ensure_ascii=False, indent=2).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def _send_html(self, html: str, status: int = 200) -> None:
        body = html.encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _read_json(self) -> Dict[str, Any]:
        length = int(self.headers.get("Content-Length") or 0)
        if length <= 0:
            return {}
        raw = self.rfile.read(length)
        try:
            data = json.loads(raw.decode("utf-8"))
        except json.JSONDecodeError as exc:
            raise core.ApiError(400, "BAD_JSON", f"请求体不是合法 JSON: {exc}")
        if not isinstance(data, dict):
            raise core.ApiError(400, "BAD_BODY", "请求体必须是 JSON 对象")
        return data

    def _handle(self, fn):
        try:
            fn()
        except core.ApiError as e:
            self._send_json({"error": {"code": e.code, "message": e.message, "details": e.details}},
                            status=e.status)
        except Exception as e:  # noqa: BLE001 - 服务进程不能因单个请求挂掉
            traceback.print_exc()
            self._send_json({"error": {"code": "INTERNAL", "message": str(e)}}, status=500)

    # -- GET ----------------------------------------------------------------
    def do_GET(self) -> None:  # noqa: N802
        parsed = urlparse(self.path)
        path = parsed.path.rstrip("/") or "/"
        query = parse_qs(parsed.query)

        def route():
            if path == "/" or path == "/ui":
                self._send_html(DASHBOARD_HTML)
                return
            if path == "/api/health":
                self._send_json({"ok": True, "service": "release-control", "time": core.now_iso()})
                return
            if path == "/api/versions":
                self._send_json({"versions": core.list_versions(self.db_path)})
                return
            if path == "/api/entries":
                self._send_json({"entries": core.list_entries(self.db_path)})
                return
            if path == "/api/rounds":
                self._send_json({"rounds": core.list_rounds(self.db_path),
                                 "active": core.active_round(self.db_path)})
                return
            m = re.fullmatch(r"/api/rounds/(\d+)", path)
            if m:
                self._send_json({"round": core.get_round(self.db_path, int(m.group(1)))})
                return
            if path == "/api/tasks":
                entry = (query.get("entry") or [None])[0]
                status = (query.get("status") or [None])[0]
                limit = int((query.get("limit") or ["200"])[0])
                self._send_json({"tasks": core.list_tasks(self.db_path, entry, status, limit)})
                return
            m = re.fullmatch(r"/api/tasks/([^/]+)", path)
            if m:
                self._send_json({"task": core.get_task(self.db_path, m.group(1))})
                return
            if path == "/api/queue":
                self._send_json(core.queue_stats(self.db_path))
                return
            if path == "/api/replicas":
                self._send_json({"replicas": core.list_replicas(self.db_path)})
                return
            if path == "/api/readiness":
                version = (query.get("version") or [None])[0]
                if not version:
                    versions = core.list_versions(self.db_path)
                    version = versions[-1]["version"] if versions else "v1"
                self._send_json(core.readiness(self.db_path, version))
                return
            if path == "/api/stage-control":
                self._send_json({
                    "organize_paused": core.is_stage_paused(self.db_path, "organize"),
                    "index_paused": core.is_stage_paused(self.db_path, "index"),
                })
                return
            self._send_json({"error": {"code": "NOT_FOUND", "message": f"未知路径: {path}"}}, status=404)

        self._handle(route)

    # -- POST ---------------------------------------------------------------
    def do_POST(self) -> None:  # noqa: N802
        parsed = urlparse(self.path)
        path = parsed.path.rstrip("/")

        def route():
            body = self._read_json()

            m = re.fullmatch(r"/api/entries/([^/]+)/tasks", path)
            if m:
                entry = m.group(1)
                files = body.get("files") or []
                if not isinstance(files, list) or not all(isinstance(f, str) for f in files):
                    raise core.ApiError(400, "BAD_FILES", "files 必须是文件名字符串数组")
                task = core.accept_task(
                    self.db_path, entry, files,
                    options=body.get("options") or {}, ref=body.get("ref"),
                    input_dir=self.input_dir,
                )
                self._send_json({"ok": True, "task": task}, status=201)
                return

            if path == "/api/rounds":
                target = body.get("target_version")
                batches = body.get("batches")
                if not target or not isinstance(batches, list):
                    raise core.ApiError(400, "BAD_PLAN", "需要 target_version 与 batches（二维数组）")
                rnd = core.create_round(self.db_path, str(target), batches, note=body.get("note"))
                self._send_json({"ok": True, "round": rnd}, status=201)
                return

            m = re.fullmatch(r"/api/rounds/(\d+)/(switch|pause|resume|rollback)", path)
            if m:
                rid = int(m.group(1))
                action = m.group(2)
                if action == "switch":
                    result = core.switch_next_batch(self.db_path, rid)
                elif action == "pause":
                    result = core.pause_round(self.db_path, rid)
                elif action == "resume":
                    result = core.resume_round(self.db_path, rid)
                else:
                    result = core.rollback_round(self.db_path, rid)
                self._send_json(result)
                return

            if path == "/api/config-gates":
                instance_id = body.get("instance_id")
                version = body.get("version")
                blocked = bool(body.get("blocked", True))
                if not instance_id or not version:
                    raise core.ApiError(400, "BAD_GATE", "需要 instance_id 与 version")
                core.set_config_gate(self.db_path, str(instance_id), str(version), blocked)
                self._send_json({"ok": True, "gate": {
                    "instance_id": instance_id, "version": version, "blocked": blocked}})
                return

            if path == "/api/stage-control":
                stage = body.get("stage")
                paused = bool(body.get("paused", True))
                core.set_stage_paused(self.db_path, str(stage), paused)
                self._send_json({"ok": True, "stage": stage, "paused": paused,
                                 "queue": core.queue_stats(self.db_path)})
                return

            self._send_json({"error": {"code": "NOT_FOUND", "message": f"未知路径: {path}"}}, status=404)

        self._handle(route)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="规则发布系统 · 发布控制服务")
    parser.add_argument("--db", required=True, help="SQLite 数据库路径")
    parser.add_argument("--input-dir", required=True, help="测试/业务输入文件目录")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8080)
    args = parser.parse_args(argv)

    init_db(args.db)
    server = ThreadingHTTPServer((args.host, args.port), ControlHandler)
    server.daemon_threads = True
    ControlHandler.db_path = str(args.db)
    ControlHandler.input_dir = str(args.input_dir)
    print(f"[control] 发布控制服务已启动: http://{args.host}:{args.port}", flush=True)
    print(f"[control] 数据库: {args.db}", flush=True)
    print(f"[control] 输入目录: {args.input_dir}", flush=True)
    print(f"[control] 运维仪表盘: http://{args.host}:{args.port}/", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\n[control] 收到中断，正在关闭…", flush=True)
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
