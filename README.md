# 规则发布系统（Python + SQLite，本地可跑）

多个入口（`web / api / ftp / batch`）共用两组处理服务：**工序一·整理文件（organize）**
与**工序二·生成索引（index）**。每个发布版本都携带两道工序配套的规则包
（`v1 / v2 / v3`，输出结构与标记明显不同）。运维可以按批次把指定入口切换到新版本，
切换前强制检查两道工序是否各有至少一个“可用的新版副本”；任务一旦接单即钉住版本，
之后无论暂停、回退、再次发布还是进程重启，两道工序都按接单时的版本处理。

仅使用 Python 3.9+ 标准库与 SQLite，**无需 pip 安装任何依赖**。

---

## 一、一条命令完成自检（推荐先跑）

```bash
cd /workspace
python3 scripts/demo.py
```

- 实测本机（Python 3.11 + SQLite 3.40，含沙箱挂载盘）约 **11 秒**跑完，远低于 80 秒；
- 自动创建全新的 `runtime/demo/` 库、随机本地端口，自动编排 1 个发布控制进程
  （阶段 8 会被 `kill -9` 并在阶段 9 重启）与 7 个工序副本实例
  （`org-blocked/org-v1/org-fast/idx-v2/idx-v1/org-v3/idx-v3`，其中 org-fast
  在阶段 7 被 `kill -9` 后以同名重启），演练结束自动清理所有子进程；
- 输出分 13 个阶段的中文可读报告与 **15 个任务的最终结果表**（接单钉版 / 整理实际版本 /
  索引实际版本 / 结果摘要），并带 68 项 `[PASS]` 断言；全部通过时退出码为 `0`，
  失败时退出码为 `1`；
- 完整报告：`runtime/demo_report.txt`；完整任务结果 JSON：`runtime/demo/tasks.json`；
  各进程日志：`runtime/demo/logs/`；工序产物文件：`runtime/demo/work/<任务ID>/`。

也可以用包装脚本：`bash run_demo.sh`。

这条命令会真实复现题目要求的全部关键场景（详见[第六节](#六一键演练复现了什么)）：
配置加载阻塞、切换门禁拦截与放行、多批次切换、暂停/恢复、工序间积压、
处理实例 `kill -9` 后同名重启续跑、发布进程 `kill -9` 期间 worker 独立排空、
控制进程重启后 CLI 继续操作、回退后入口恢复本轮前版本、v1/v2/v3 可区分结果、
每任务唯一结果与双版本可查。

单元测试（可选，约 1 秒）：

```bash
python3 -m unittest discover -s tests -v
```

---

## 二、架构与关键语义

```
 入口 web/api/ftp/batch（模拟渠道 / CLI submit / HTTP POST）
        │  提交任务
        ▼
 ┌───────────────────────────────┐
 │ 发布控制进程 control_server    │  运维 API + 仪表盘 + 入口接单
 │ python -m release_system...   │  接单瞬间把入口 current_version
 │  （“发布进程”，无状态）        │  写入 tasks.accept_version（版本钉住）
 └───────────────┬───────────────┘
                 │  所有权威状态都在 SQLite（短事务 + busy_timeout）
                 ▼
        ┌────────────────────────────────────────────┐
        │              SQLite 单库                     │
        │ entries / rounds / batches / snapshots      │
        │ tasks / task_results(每任务唯一行)          │
        │ stage_outputs / stage_claims(租约)          │
        │ replicas / replica_versions / config_gates │
        │ stage_control / rule_versions              │
        └───────┬───────────────────────┬──────────────┘
                │ 抢任务、续租、恢复       │
   ┌────────────┴────────────┐   ┌──────┴─────────────────┐
   │ 工序组一 organize 副本  │   │ 工序组二 index 副本      │
   │ worker --stage organize │   │ worker --stage index    │
   │ 每个 --instance 一个进程│   │ 每个 --instance 一个进程 │
   │ 按钉版执行规则包          │   │ 读取整理产物，生成索引   │
   └─────────────────────────┘   └─────────────────────────┘
```

**进程角色**

| 角色 | 入口 | 生命周期说明 |
|---|---|---|
| 发布/控制进程 | `python -m release_system.control_server` | 运维操作、入口接单、查询 API、仪表盘。被杀不影响已接单任务被 worker 做完；重启后状态完整、可继续操作 |
| 工序处理副本 | `python -m release_system.worker --stage organize\|index --instance <id> --versions ...` | 每个实例一个 OS 进程，属某一道工序；独立轮询 SQLite 认领任务 |
| 运维客户端 | `python -m release_system.cli` | 薄 HTTP 客户端，也可直接用 curl 调 API |

**任务状态机**

```
accepted ──organize 认领──▶ organizing ──整理完成──▶ organized（两道工序之间的积压点）
   │                                                    │
   │                                              index 认领
   │                                                    ▼
   │                                               indexing ──完成──▶ done
   └────────────────────────────────────────────── 异常 ──▶ failed
```

**版本钉住（核心不变量）**：任务在接单事务中记录 `accept_version = entries.current_version`。
之后 organize 与 index 都只使用该版本的规则包，即使期间发生批次切换、暂停、回退、
新一轮发布或进程重启。`tasks.org_version_used / idx_version_used` 记录两道工序实际版本，
最终结果在 `task_results` 中每任务恰好一行（主键 + 状态守卫事务 + `INSERT OR IGNORE`）。

**批次切换门禁**：`switch` 每个批次前实时计算 `readiness(目标版本)`——
每道工序组都必须至少有一个副本满足：心跳在 8 秒内新鲜、`replica_versions.state='ready'`
（即该版本配套配置已成功加载）。其他副本处于 `blocked/loading/not_configured`
或心跳过期都不影响切换。门禁不通过返回 `409 GATE_NOT_READY` 并附带两道工序的详情。

**轮次状态机**

```
planned ──switch 第1批──▶ running ──pause──▶ paused ──resume──▶ running
                              │                    │
                         switch 最后一批         switch 被拒绝(ROUND_PAUSED)
                              ▼
                            done
 planned/running/paused ──rollback──▶ rolled_back
```

- 建轮次时为每个参与入口保存 `round_entry_snapshots`（本轮发布前各自的版本）；
  回退时逐入口恢复到各自快照——不同入口本轮前版本可以不同。
- 暂停只冻结“批次推进”，**不改变任何入口的当前接单版本**，新任务照常按当前版本接单；
  恢复后从 `round.current_batch` 继续推进剩余批次。
- 同时只允许一个未结束轮次。

**进程重启与 exactly-once 结果**

- 认领写入 `stage_claims` 并带 12 秒租约；心跳线程每秒刷新副本心跳并续租；
- worker 启动时 `recover_instance(<自己的 instance_id>)`：把上一进程遗留的认领回退
  （organizing→accepted、indexing→organized）并删除认领——同名实例重启即可接续；
- 另有周期 `reap_expired_claims` 接管租约过期（如副本被 `kill -9` 且未同名重启）的任务；
- 工序产物/最终结果只在阶段完成事务中提交，中途崩溃重放是确定性的，不会产生第二份结果。

**关于 SQLite 日志模式**：项目显式使用默认的 **DELETE（回滚日志）** 而非 WAL。
在本运行环境中 `/workspace` 是特殊的 `fakeowner` 挂载文件系统，实测 WAL 在
6 进程并发写时会出现索引损坏/丢行（`PRAGMA integrity_check` 报错）；
DELETE 模式在同一文件系统经并发压测 720/720 行完整、完整性通过。
所有写事务都是毫秒级短事务并设置 `busy_timeout=20s`，足以支撑本系统的并发度。

---

## 三、目录结构

```
/workspace
├── README.md                     # 本文档
├── requirements.txt              # 空依赖说明（仅标准库）
├── run_demo.sh                   # 一键演练包装脚本
├── data/input/                   # 测试数据（4 个文件，三种版本规则产出不同结果）
│   ├── news_01.txt               # 含 ERROR / WARN / 重复行 / 大小写与空白
│   ├── logs_02.txt               # 时间戳日志，含 WARN/ERROR/INFO
│   ├── config_03.ini            # INI 段与 key=value
│   └── orders.csv                # CSV 表头 + 4 行订单
├── release_system/               # 系统包
│   ├── db.py                     # schema、连接、幂等建库与重试种子
│   ├── rules.py                  # v1/v2/v3 配套规则 + 确定性变换
│   ├── core.py                   # 全部领域逻辑（轮次/门禁/接单/认领/恢复/结果/查询）
│   ├── control_server.py         # 发布控制 HTTP 服务 + 运维仪表盘
│   ├── worker.py                 # 工序副本进程（配置加载线程/心跳/认领循环/恢复）
│   └── cli.py                    # releasectl 运维命令行
├── scripts/demo.py               # 端到端演练与断言（本项目的测试命令）
├── tests/test_system.py          # 单元测试（规则差异、轮次状态机、钉版、崩溃恢复）
└── runtime/                      # 运行期产物（自动生成，已 gitignore）
    ├── demo/                     # demo.py 的独立库/日志/产物/tasks.json
    ├── demo_report.txt           # 最近一次演练的完整可读报告
    └── local/                    # 手动启动方式使用的库（按 README 操作后生成）
```

---

## 四、手动启动本地服务

以下命令均在项目根目录 `/workspace` 下执行。建议开 4 个终端。

### 终端 1：启动发布控制进程（先启动，它负责建库）

```bash
cd /workspace
python3 -m release_system.control_server \
  --db runtime/local/release.db \
  --input-dir data/input \
  --host 127.0.0.1 --port 8080
```

看到 `发布控制服务已启动: http://127.0.0.1:8080` 后，浏览器打开
<http://127.0.0.1:8080/> 可看到自动刷新的运维仪表盘（入口版本、门禁、轮次、队列、任务双版本）。

### 终端 2~5：启动两组工序的副本

```bash
cd /workspace
export RELEASE_BASE_URL=http://127.0.0.1:8080

# 工序一·整理文件：两个副本，均加载 v1,v2；其中 org-b 的 v2 配置故意卡在加载门禁
python3 -m release_system.worker --db runtime/local/release.db \
  --input-dir data/input --work-dir runtime/local/work \
  --stage organize --instance org-a --versions v1,v2

python3 -m release_system.worker --db runtime/local/release.db \
  --input-dir data/input --work-dir runtime/local/work \
  --stage organize --instance org-b --versions v1,v2 --load-gate v2

# 工序二·生成索引：idx-a 加载 v1,v2；idx-b 只加载 v1（制造“某工序新版副本不足”的对照）
python3 -m release_system.worker --db runtime/local/release.db \
  --input-dir data/input --work-dir runtime/local/work \
  --stage index --instance idx-a --versions v1,v2

python3 -m release_system.worker --db runtime/local/release.db \
  --input-dir data/input --work-dir runtime/local/work \
  --stage index --instance idx-b --versions v1
```

> 副本参数：`--stage` 决定所属工序组；`--instance` 是副本唯一标识，
> **同名重启会自动恢复该实例上一轮遗留的认领**；`--versions` 是启动时要加载的规则版本；
> `--load-gate <version>` 会在加载该版本前设置阻塞门禁，用于复现“配置加载阻塞”。

想重置手动环境：停掉所有进程后 `rm -rf runtime/local`。

---

## 五、运维操作手册（CLI）

CLI 是控制服务的薄客户端；除 `--base-url` 外也可用环境变量 `RELEASE_BASE_URL`
（上面的终端已 export）。

### 5.1 查询：入口接单版本 / 工序新版就绪 / 副本 / 队列 / 任务

```bash
python3 -m release_system.cli status            # 运维总览（入口版本+活动轮次+门禁+队列+最近任务）
python3 -m release_system.cli entries          # 各入口当前接单版本
python3 -m release_system.cli versions         # 规则包版本与两道工序的标记/模式
python3 -m release_system.cli readiness --version v2
#   输出每道工序的 ready 副本与未就绪副本（blocked/loading/not_configured/心跳过期）
#   门禁不通过时退出码为 3，可用于脚本判断
python3 -m release_system.cli replicas         # 所有副本的心跳与各版本加载状态
python3 -m release_system.cli queue           # 各状态任务数、认领数、工序间积压、暂停开关
python3 -m release_system.cli rounds            # 轮次、批次、切换时间、发布前快照
python3 -m release_system.cli tasks --limit 20
python3 -m release_system.cli tasks --entry web --status done --json
python3 -m release_system.cli task T-0001-071A9E   # 单个任务：双工序实例/实际版本/完整最终结果
```

### 5.2 计划批次并逐批切换（带门禁）

```bash
# 指定 v2 的两批：第1批 web,api；第2批 ftp,batch（入口不能跨批重复）
python3 -m release_system.cli plan --to v2 \
  --batch web,api --batch ftp,batch --note "首次 v2 发布"

python3 -m release_system.cli readiness --version v2   # 先确认两道工序都有 ready 的 v2 副本
python3 -m release_system.cli switch                   # 切换下一个待切换批次（自动选活动轮次）
python3 -m release_system.cli entries                  # 核对批次边界后的接单版本
python3 -m release_system.cli switch                  # 门禁仍通过则切换第2批，轮次变为 done
```

- 若某道工序没有可用新版副本，`switch` 返回
  `HTTP 409 GATE_NOT_READY`，入口版本不变；
- 也可用 `python3 -m release_system.cli switch --round 1` 指定轮次。

### 5.3 暂停 / 恢复 / 回退

```bash
python3 -m release_system.cli pause       # 轮次暂停：switch 被拒(ROUND_PAUSED)，入口仍按当前版本接单
python3 -m release_system.cli resume       # 恢复：从剩余批次继续
python3 -m release_system.cli rollback    # 回退：所有参与入口恢复各自本轮发布前快照版本
```

回退后新提交的任务按恢复后的版本接单；**已经接单的任务不受影响**，仍按接单钉版走完两道工序
（演练阶段 10 用 v3 任务验证了这一点）。

> 注意区分两个“暂停”：
> - `pause / resume`（轮次）：控制“批次切换推进”；
> - `pause-stage index / resume-stage index`（工序）：控制某工序副本是否认领新任务，
>   用于主动制造/排空**工序间积压**（见 5.5）。

### 5.4 模拟入口提交任务

```bash
python3 -m release_system.cli submit web --files news_01.txt,orders.csv
# 多个文件逗号分隔，文件名必须是 --input-dir（data/input）内的纯文件名（防路径穿越）
python3 -m release_system.cli submit api --files logs_02.txt,config_03.ini \
  --org-delay-ms 3000      # 测试钩子：给整理工序注入额外耗时，便于制造在途窗口做重启实验
```

提交后立即返回任务 ID 与**接单钉版**；任务结果可用 `cli task <ID>` 查询，
其中 `整理=vX / 索引=vX` 就是两道工序实际使用的版本。

### 5.5 复现三类关键运行现象

**① 配置加载阻塞（不影响其他就绪副本）**

```bash
# 方式 A：启动副本时自带门禁（README 终端 2 的 org-b 即是）
# 方式 B：对已注册实例动态设置/放行门禁：
python3 -m release_system.cli block-config org-b v2
python3 -m release_system.cli replicas          # org-b/v2 显示 blocked
python3 -m release_system.cli readiness --version v2   # 只要 org-a+idx-a 就绪，门禁仍可通过
python3 -m release_system.cli unblock-config org-b v2  # 加载线程轮询到放行后转为 ready
```

**② 工序间积压与排空**

```bash
python3 -m release_system.cli pause-stage index         # index 副本停止认领
python3 -m release_system.cli submit api --files news_01.txt,orders.csv
python3 -m release_system.cli queue                     # organized_backlog 持续增长
python3 -m release_system.cli task <ID>                # 可见整理已完成(organize 版本)、索引未启动
python3 -m release_system.cli resume-stage index        # 排空积压，任务陆续 done
```

**③ 进程重启后续跑**

- 处理实例重启：`kill -9 <某 worker PID>` 后，用**相同的 `--instance` 名和参数**重新启动；
  新进程启动日志会打印 `启动恢复：释放并回退了 N 条上一进程遗留的认领`，在途任务被重新接续，
  最终仍只有一份结果。
- 发布进程重启：`Ctrl-C` 或 `kill` 控制服务后重新执行终端 1 的命令（同一 `--db`、同一端口），
  轮次/批次/入口版本/任务全部还在，CLI 可直接继续 `resume / switch`。
- 演练脚本阶段 7/8/9 已把这两个实验自动化并断言。

### 5.6 HTTP API（仪表盘与脚本集成）

| 方法 | 路径 | 说明 |
|---|---|---|
| GET | `/` | 运维仪表盘（HTML，3 秒自动刷新） |
| GET | `/api/health` | 健康检查 |
| GET | `/api/versions` | 规则版本包 |
| GET | `/api/entries` | 各入口当前接单版本 |
| POST | `/api/entries/<name>/tasks` | 入口接单，body：`{"files":[...], "options":{}, "ref":""}` |
| GET | `/api/tasks?entry=&status=&limit=` | 任务列表（含结果摘要与双版本） |
| GET | `/api/tasks/<id>` | 任务详情（结果、产物、认领、结果行数） |
| GET | `/api/queue` | 状态计数/认领/积压/工序开关/活跃副本 |
| GET | `/api/replicas` | 副本与各版本加载状态 |
| GET | `/api/readiness?version=v2` | 两道工序门禁评估 |
| GET/POST | `/api/rounds` | 轮次列表 / 创建轮次 `{"target_version","batches":[[...],...]}` |
| GET | `/api/rounds/<id>` | 轮次详情（批次、快照） |
| POST | `/api/rounds/<id>/switch\|pause\|resume\|rollback` | 批次切换/暂停/恢复/回退 |
| POST | `/api/config-gates` | `{"instance_id","version","blocked":true/false}` 配置加载门禁 |
| POST | `/api/stage-control` | `{"stage":"index","paused":true/false}` 工序认领开关 |

业务错误统一为 `{"error":{"code":"GATE_NOT_READY|ROUND_PAUSED|...","message":...,"details":...}}`，
HTTP 状态码 400/404/409/500。

---

## 六、一键演练复现了什么

`scripts/demo.py` 的 13 个阶段与题目要求一一对应（最近一次运行：**68/68 断言通过，11.1 秒**）：

| 阶段 | 复现/验证点 | 关键证据 |
|---|---|---|
| 0 | 全新库 + v1/v2/v3 规则 + 4 入口；拉起控制进程 | health 200 |
| 1 | `org-blocked` 的 v2 配置卡在 blocked；organize 组无 v2 就绪 | 门禁 `can_switch=False`，精确指出缺 organize v2 |
| 2 | 基线 v1 任务跑通两道工序 | 结果含 `IDX-RULE-v1` / `ORG-RULE-v1` |
| 3 | 创建 R1（v2，两批）；首次切换被门禁拦截 | `409 GATE_NOT_READY`，入口仍全 v1；快照记录 |
| 4 | 启动 `org-fast`（v2 ready），`org-blocked` 仍卡住；切换第 1 批成功 | web/api→v2，ftp/batch 仍 v1；卡住副本不影响门禁 |
| 5 | 分批后四类入口任务钉各自版本；暂停 R1；暂停中切换被拒；暂停中 web 仍按 v2 接单 | 8 项断言 |
| 6 | 暂停 index，4 个 api(v2) 任务停在 `organized` | `organized_backlog>=4`，整理版本=v2、索引未启动 |
| 7 | 慢任务被唯一 v2 整理副本 org-fast 认领后 `kill -9`，同名重启 | 重启日志恢复 1 条认领，整理按 v2 重新完成 |
| 8 | 恢复 index 后排空；**`kill -9` 控制进程**，脚本直连 SQLite 观察 | 约 0.8s 内 12 个已接任务全部 done；双版本全等于钉版；每任务恰好 1 行结果 |
| 9 | 重启控制进程；CLI `entries` 可用；`resume` 后切换第 2 批 | R1 done，四入口均 v2 |
| 10 | R2 发布 v3：v3 副本就绪→切第 1 批→v3 任务产出类别分片→**回退** | web/api 回到快照 v2；回退后新任务 v2；已接 v3 任务永远 v3；已回退轮次不可再切 |
| 11 | 放行最初阻塞的 org-blocked/v2 | 该副本转为 ready |
| 12 | 15 任务全 done、每任务唯一结果、无残留认领；v1/v2/v3 口径互异；CLI `status` 总览 | 68 项断言全过；打印任务结果表与三版本摘要 |

演练使用的进程拓扑（与手动方式一致，只是由脚本编排）：
`control`（随机端口）+ `org-blocked`(organize, v1,v2, gate v2) + `org-v1`(organize, v1)
+ `org-fast`(organize, v1,v2，阶段 7 被杀并同名重启) + `idx-v2`(index, v1,v2)
+ `idx-v1`(index, v1) + `org-v3/idx-v3`(v1,v2,v3，阶段 10 启动)。

---

## 七、三个版本如何产出“可区分”的结果

规则包定义在 `release_system/rules.py` 的 `PACKS`，变换是纯函数、确定性的：

| 版本 | 工序一·整理模式与标记 | 工序二·索引模式与标记 | 最终结果特征（测试语料） |
|---|---|---|---|
| `v1` | `sort-asc`：去空白/空行后字典序排序；`ORG-RULE-v1` | `token-list`：词频清单 + 每个词的 `文件:行` 定位；`IDX-RULE-v1` | 如 `IDX-RULE-v1 词频清单：4 文件 / 23 行 / …`，预览 `120.50×1` |
| `v2` | `dedupe-lower`：小写化、压缩空白、按首次出现去重；`ORG-RULE-v2` | `inverted-json`：词项→记录位置倒排表；`IDX-RULE-v2` | 如 `IDX-RULE-v2 JSON 倒排表：… 37 词项 / 43 倒排位置`，预览 `120.50 -> [7]` |
| `v3` | `group-category`：按 error/warn/config/csv-data/info 分类归组；`ORG-RULE-v3` | `category-shard`：按类别生成各自分片词项索引；`IDX-RULE-v3` | 如 `IDX-RULE-v3 类别分片索引：4 文件 / 23 行；error=2 warn=2 config=7 csv-data=5 info=7` |

每个任务的最终结果 JSON 同时带 `markers.organize` 与 `markers.index`，
数据库 `task_results` 与 `tasks` 行还保存 `org_version_used / idx_version_used`，
因此在 CLI、API、仪表盘和演练报告里都能核对“两道工序实际各用了哪个版本”。

---

## 八、测试与自检

```bash
# 端到端演练（题目指定的测试命令，约 11 秒，输出可读报告，退出码即结论）
python3 scripts/demo.py

# 纯单元测试（规则差异/路径穿越、轮次门禁与暂停回退、版本钉住、崩溃恢复、唯一结果）
python3 -m unittest discover -s tests -v

# 语法编译检查
python3 -m py_compile release_system/*.py scripts/demo.py tests/test_system.py
```

---

## 九、常见问题

- **端口 8080 被占用**：控制服务换 `--port 8081`，并对 CLI 设置
  `export RELEASE_BASE_URL=http://127.0.0.1:8081`（演练脚本使用随机端口，不受影响）。
- **想完全重来**：停止所有进程后删除 `runtime/`（演练每次也会重建 `runtime/demo/`）。
- **worker 日志在哪里**：手动启动时直接看各终端；演练时在 `runtime/demo/logs/<实例名>.log`，
  重启实例的日志为 `org-fast-restart.log` 等。
- **为什么不用 WAL**：本环境 `/workspace` 是 `fakeowner` 挂载文件系统，WAL 多进程并发写
  实测会损坏索引；DELETE 模式 + 短事务 + busy_timeout 已通过 6 进程并发压测与全部演练。
  在普通本地磁盘上两种模式都可用。
- **任务一直停在 `organized`**：多半是 `index` 工序被 `pause-stage index` 暂停，
  或没有任何 index 副本加载该任务钉版（`cli replicas` 查看）；`resume-stage index` 即可排空。
- **切换被 `GATE_NOT_READY` 拒绝**：按响应 `details` 看是哪道工序缺 ready 副本——
  启动/放行对应版本的副本并等待其 `replica_versions.state=ready` 且心跳新鲜后再 `switch`。
- **可以同时跑多个演练吗**：可以，演练使用随机端口与独立的 `runtime/demo` 库；
  但其启动清理会按 `runtime/demo/release.db` 命令行特征清理旧演练残留进程。
