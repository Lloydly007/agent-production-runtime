# DSH 稳定性工作区考古与通用 APR Supervisor 借鉴

> **调查范围与只读约束**：本报告只读 `D:\NETEM_DSH_Stability` 与 `D:\桌面\考研英语` 的相关脚本/报告/聚合运行记录/进程元数据；未执行 `supervisor.py`、`production_report.py`、`v3-orchestrator.mjs`、worker、启动/暂停脚本或任何生产命令，未写保护目录，未读取/复制凭据、密钥或会话消息正文。只写本文件到 `D:\APR\research`。
>
> **采样时间**：2026-12-23 17:47–17:53 +08（UTC 09:47–09:53）。**采样窗口内生产发生过外部并发变更与重启**：17:49:37–17:50:46 左右 `drive.mjs`、`supervisor.py`、`production_report.py` 被外部修改；17:51:26 起新一版滚动驱动开始试跑，17:52:29 又重启一次。因此本报告严格区分“已被 5 个正式分块验证的版本”与“17:49 后刚上线/修复中的滚动版本”，不把后者算作已验证生产能力。

## 0. 结论摘要

1. **历史崩溃不是模型或上下文故障，而是 DSH Desktop 宿主 V8 堆 OOM**：六个可取证事件均为 `host.js` 退出码 134，致命错误 `CALL_AND_RETRY_LAST Allocation failed - JavaScript heap out of memory`；高可信结构性根因是 DSH 自己的 `session_projcache` 记录只增不减、启动 `loadAll()` 全量常驻进程级 Map，且每个会话重复写入约 480KB 的 `systemSections`。这是 **DSH 后端专有**问题，不是通用 Supervisor 能“修好”的；本机修复只是**更换生命周期隔离外层**（官方 headless 一次性进程 + 独立 DSH_HOME + 每轮归档缓存），没有修改上游缓存实现。证据：[根因调查报告](D:/桌面/考研英语/NETEM_DSH持续生产崩溃根因调查报告.md) 第 11–47、194–278、395–415 行；[验收报告](D:/桌面/考研英语/NETEM_DSH长期运行稳定性修复与生产恢复验收报告.md) 第 10–19、55–72 行。
2. **原验证版 Supervisor 实际是“分块进程管理器”，不是带显式状态机的通用编排器**：它持有进程生命周期锁，启动一次 headless CLI，轮询内存/缓存/DB，失败计数，轮后调用固定 NETEM 命令并移动投影缓存目录。原版**没有**名为 `ACTIVE/DRAINING` 的持久状态；`active-chunk.json` 只有 `active/pending` 布尔标记，暂停仅靠文件门在轮边界生效。证据：[supervisor.py](D:/NETEM_DSH_Stability/scripts/supervisor.py) 365–604、619–654 行；[旧验版 drive.mjs 行为见吞吐量报告](D:/桌面/考研英语/NETEM_Headless生产吞吐量与性能退化专项审计报告.md) 第 134–177 行。
3. **已被真实生产验证的是“进程隔离 + 分块回收 + 自动接续”**：旧验证版在正式窗口完成 5 个 production 分块（144 个子会话，4 次自动接续），5/5 `exit0/status=ok/problems=[]`；宿主 WS 峰值 526.14MB、Private 487.49MB、V8 `heapUsed` 202.53MB，活动投影缓存峰值 32 条/1,162,663B，轮末归档后均回到 0；队列 running 轮末均 0；累计真实运行约 1.42h，墙钟约 1.49h。它**没有**证明多天/多周稳定，也未在真实故障中触发资源 guard、熔断或 chunk 超时。证据：[production-1…5 运行文件](D:/NETEM_DSH_Stability/metrics/runs) 与[自动生产报告](D:/桌面/考研英语/NETEM_Headless正式持续生产运行报告.md) 第 6–17、182–224 行。
4. **原版暂停行为在 production-5 上有一次真实的“块边界收敛”**：`scheduling_optimization_deploy` 暂停门在 17:39:45.605 +08 写入，当时 production-5 已在运行；它没有被强杀，而是正常结束并做完 `advance→rebuild→checkpoint→归档`（到 17:45:51），随后循环发现暂停门而退出，没有启动 production-6。但代码中没有 `DRAINING` 持久状态/排空超时/显式退出事件；这只是文件门与轮边界组合产生的**实际 DRAIN 效果**，不是已设计的完整状态机。证据：`D:\桌面\考研英语\var\v3-tasks\production-pause.json`（17:39:45.605Z 采样版本，后已被外部删除）、[production-5 运行记录](D:/NETEM_DSH_Stability/metrics/runs/20261223T173407-production-5.json) 第 84–104、680–721 行、[events.jsonl](D:/NETEM_DSH_Stability/logs/supervisor/events.jsonl) 末尾 20 行。
5. **17:49 后新滚动驱动已把 `ACTIVE/DRAINING/DONE` 真正写进代码与磁盘状态**：`drive.mjs` 新增滚动补位、轻量 advance 摄取、分块内多次 `run_code` 续接、显式 DRAINING 不再 claim，`supervisor.py` 增加 `activeMs/callBudgetMs/cutoff` 参数与“循环调用同一程序直到 done=true”的提示词。但首次试跑 `20261223T175126-production-1` 持续 39.45s、`launchesTotal=0`、`claimEmpty=14`、196 个 pending 未动，随后被 `fix_drive_node_execpath` 暂停门打断；supervisor 仍把它记为 `status=ok`。这是典型的**新实现未充分验证 + 旧校验条件只看退出码**，不能计入已验证产能。证据：[drive.mjs](D:/桌面/考研英语/scripts/lib/drive.mjs) 1–10、171–195、311–385、387–469 行；[supervisor.py](D:/NETEM_DSH_Stability/scripts/supervisor.py) 249–267、581–590 行；[新试跑运行记录](D:/NETEM_DSH_Stability/metrics/runs/20261223T175126-production-1.json) 84–105、144–225 行。
6. **报告守护器不是严格技术意义上的只读**：它自己的 SQL 查询用 `mode=ro`，但每次报告刷新（`include_session_usage=True`）会执行 `node scripts/v3-orchestrator.mjs status`；该命令构造 `ProductionScheduler`，以**读写方式**打开 SQLite、执行 `PRAGMA journal_mode = WAL` 与迁移 DDL。虽然 `status` 分支没有主动改任务行，仍不能按“零写连接/零副作用”验收观测器。另有 `supervisor_state.paused` 运行中不更新、观测器 `reporter_started_at` 重启后不更新、所谓“只读”查询 `.ps1` 也调用同一 status 路径等可观测性问题。证据：[production_report.py](D:/NETEM_DSH_Stability/scripts/production_report.py) 365–435、543–554、604–606 行；[v3-orchestrator.mjs](D:/桌面/考研英语/scripts/v3-orchestrator.mjs) 79–85、1162–1168 行；[scheduler.ts](D:/桌面/考研英语/packages/production/src/scheduler.ts) 64–77 行；[show_supervisor_status.ps1](D:/NETEM_DSH_Stability/scripts/show_supervisor_status.ps1) 1–10 行。
7. **通用 APR Supervisor 应保留“机械性保障”，把 DSH/NETEM 语义全部下沉到适配钩子**：通用层负责单实例与所有权、显式状态机与排空、受控进程树与硬预算、内存/CPU/磁盘/树级采样与保护、失败分类/退避/熔断、耐久事件与 checkpoint 指针、只读观测契约；`BackendMaintenanceHook`（名称可按 APR 现有接口调整）负责 DSH 启动参数与 isolated home、`session_projcache` 的带外归档、`active-chunk/runtime-home` 指针、SQLite 租约恢复、`advance/salvage/rebuild/checkpoint`、会话日志用量聚合等。通用核心不得硬编码 `session_projcache`、`v3-orchestrator` 或 DSH CLI。

## 1. 组件与真实职责

| 组件 | 实际职责 | 实际写/副作用边界 | 证据 |
|---|---|---|---|
| `scripts/supervisor.py` | 独占锁；检查暂停门；轮前恢复过期租约/归档旧缓存；启动官方 DSH headless CLI；生成 `active-chunk/runtime-home` 与 `chunk_session_*.json`；每 2s 采样；管理资源 guard/超时；轮后 `advance→(按需)salvage→rebuild→checkpoint`；归档缓存；状态/事件/运行记录。 | 写自身 state/logs/metrics、归档目录、runtime DSH home 缓存、项目内 markers；通过子进程修改控制面。不是只读组件。 | [supervisor.py](D:/NETEM_DSH_Stability/scripts/supervisor.py) 365–604、619–654 行 |
| `scripts/host_probe.cjs` | 通过 `NODE_OPTIONS=--require` 预加载到匹配的 DSH 宿主；每 3s 写 `memoryUsage/v8.getHeapStatistics`，每 15 个周期（45s）尝试 `global.gc()` 后额外采样一次。 | 只写指定 `NETEM_METRICS_FILE`，但强制 GC 会改变被测宿主时序；`isHost` 仅匹配特定包路径，**DSH 专有**。 | [host_probe.cjs](D:/NETEM_DSH_Stability/scripts/host_probe.cjs) 1–30 行；[supervisor.py](D:/NETEM_DSH_Stability/scripts/supervisor.py) 409–412 行 |
| `scripts/run_supervisor_worker.ps1` / `start_supervisor_detached.ps1` | 固定 python/脚本路径，调用 supervisor；后者要求 `-AcceptanceReportApproved`，移除暂停门，经 WMI `Win32_Process.Create` 启动脱离 DSH 的 PowerShell/Python worker，日志追加到 `external_console.log`。 | 启动脚本在启动成功之前就删暂停门、且不预查锁；worker 本身无重启循环/服务管理器。 | [start_supervisor_detached.ps1](D:/NETEM_DSH_Stability/scripts/start_supervisor_detached.ps1) 1–16 行；[run_supervisor_worker.ps1](D:/NETEM_DSH_Stability/scripts/run_supervisor_worker.ps1) 1–13 行 |
| `scripts/production_report.py` | 独立 pythonw 观测器：60s 采样写 `production_series.jsonl`、`production_report_snapshot.json`；达到 3 个完成块/30min/2 次自动接续门槛后每 300s 生成正式报告；72h 自动退出；可 `--once/--daemon`。 | 写自己的 metrics/state/log/report；直接 DB 查询 `mode=ro`，但刷新报告时调用 `orchestrator status` 间接构造 RW SQLite；读取并解码会话日志做用量汇总（仅应保留聚合）。 | [production_report.py](D:/NETEM_DSH_Stability/scripts/production_report.py) 1–33、461–607、1111–1182 行 |
| `scripts/start_reporter_detached.ps1` / `pause_production.ps1` / `show_supervisor_status.ps1` | 独立启动观测器；直接写暂停门 JSON；打印 supervisor state/active-chunk/pause 并调用 node status。 | `pause_production.ps1` 直接 `WriteAllText`（非原子，也不写 supervisor events）；status 脚本也会走 RW scheduler 的 `status` 路径。 | [start_reporter_detached.ps1](D:/NETEM_DSH_Stability/scripts/start_reporter_detached.ps1) 1–14 行；[pause_production.ps1](D:/NETEM_DSH_Stability/scripts/pause_production.ps1) 1–8 行；[show_supervisor_status.ps1](D:/NETEM_DSH_Stability/scripts/show_supervisor_status.ps1) 1–10 行 |
| `scripts/lib/drive.mjs`（旧验版） | 在 headless 主 Agent 的 `run_code` 内运行：`advance/status/plan/supplement/rebuild/checkpoint/running/claim/subagent/等待`；锁 `drive.lock`、检查 pause、`maxMs/maxLaunches` 预算、硬并发 20。 | 在原验版中就是导致尾部不补位的主调度器（见吞吐量报告）；17:49 后被替换成滚动版。 | [吞吐量报告](D:/桌面/考研英语/NETEM_Headless生产吞吐量与性能退化专项审计报告.md) 134–177 行；[验收报告](D:/桌面/考研英语/NETEM_DSH长期运行稳定性修复与生产恢复验收报告.md) 80 行；旧 hash `72F02BCB…CAF65B` 与验收一致 |
| `scripts/lib/drive.mjs`（17:49 新滚动版） | 在 `ACTIVE` 中持续检测完成、增量 advance、按需 plan/supplement、按实际占用补位；到 `activeMs/maxLaunches/pause` 边界进 `DRAINING`，不再 claim，只做检测/摄取直到已有槽清空；单次 `callBudgetMs` 到期返回 `continueNeeded`，状态落 `var/v3-tasks/rolling`。 | 新逻辑，不属于 5 轮验证版；并入了持久状态、文件指标、`node:sqlite` 等新依赖；第一次试跑出现 0 启动并被暂停门打断。 | [drive.mjs](D:/桌面/考研英语/scripts/lib/drive.mjs) 1–10、171–195、311–385、387–498 行；[新试跑运行记录](D:/NETEM_DSH_Stability/metrics/runs/20261223T175126-production-1.json) 144–225 行 |
| `scripts/v3-orchestrator.mjs` + `ProductionScheduler` | NETEM 控制面：SQLite 任务/attempts/租约、claim 限流、advance 摄取、salvage、rebuild、checkpoint、status、recoverStale。 | `recover` 只回收 `lease_expires_at < now` 的 running；`salvage` 会更新 task 状态并写产物；`rebuild` 阶段失败仍 `exit 0`；构造 scheduler 是 RW 打开并 migrate。 | [v3-orchestrator.mjs](D:/桌面/考研英语/scripts/v3-orchestrator.mjs) 66–76、1105–1127、1162–1205、1219、1246–1264 行；[scheduler.ts](D:/桌面/考研英语/packages/production/src/scheduler.ts) 64–77、398–424、467–518 行 |
| 一次性审计脚本 `cache_baseline_stats.py` / `audit_stale_running.py` / `validation_stats.py` | 备份与旧 Desktop 缓存基线统计；陈旧 running 与子会话完成情况只读诊断；按固定窗口汇总 attempts/token/实际会话用量并写 `validation_stats.json`。 | 非生产守护路径；`validation_stats.py` 硬编码窗口起点 `WSTART=2026-12-23T05:48:21.000Z` 且写 metrics；`audit_stale_running.py` 依赖 `current-session.json` 与日志解码，属于历史调查工具。 | [cache_baseline_stats.py](D:/NETEM_DSH_Stability/scripts/cache_baseline_stats.py) 1–8 行；[audit_stale_running.py](D:/NETEM_DSH_Stability/scripts/audit_stale_running.py) 1–14 行；[validation_stats.py](D:/NETEM_DSH_Stability/scripts/validation_stats.py) 1–47 行 |

## 2. 机制逐项核验（5 轮正式生产验证版；17:50 后当前版仍保留相同主干）

### 2.1 锁、单实例与外部启动

- **Supervisor 锁**：`acquire_lock()` 以 `os.open(O_CREAT|O_RDWR)` 打开 `state/supervisor.lock`，用 Windows `msvcrt.locking(..., LK_NBLCK, 1)` 锁 1 字节；失败抛 `SystemExit('another NETEM supervisor owns the exclusive lock')`；退出时 `finally` 释放。锁文件写入 `{pid,startedAt}` 并 fsync，但**文件不删除**，因此文件存在/PID 内容不是存活依据，OS 字节锁才是。证据：[supervisor.py](D:/NETEM_DSH_Stability/scripts/supervisor.py) 330–351、655–656 行；17:48 采样时 PID 18624 已不存在但 `state/supervisor.lock` 仍保留 `{"pid":18624,"startedAt":"2026-12-23T08:16:42.532Z"}`。
- **Drive 锁**：`drive.lock` 以 `wx` 创建；若存在则读 PID，用 `process.kill(pid,0)` 探测存活，存活即抛错，否则删除重建；`finally` 仅删除自己 PID 的锁文件。它防两个 driver，不是 supervisor 的互斥替代。证据：[drive.mjs](D:/桌面/考研英语/scripts/lib/drive.mjs) 41–69、224、494–497 行。
- **Reporter 锁**：`production_reporter.lock` 用同一 `msvcrt` 非阻塞字节锁；第二个 daemon 被拒绝并 `return 0`。17:48 采样时对该文件直接 `read` 报 `EBUSY`，与 PID 23088 存活一致；但普通静态读文件无法反映锁是否持有。证据：[production_report.py](D:/NETEM_DSH_Stability/scripts/production_report.py) 1127–1137 行。
- **验收口径**：验收报告称锁/暂停/自动 salvage 在验证中实测（第 244 行），但我读取的原始 `events.jsonl` 仅有正常单实例启动/结束，没有重复启动竞争测试的事件记录；因此保守归类为“**已实现、机制清楚，但缺少对抗性双启动原始测试证据**”。
- **启动脚本缺陷（代码审阅）**：`start_supervisor_detached.ps1` 第 9 行只检查审批开关；第 11 行**先删除暂停门**，第 14 行才 WMI Create，若 Create 失败（例如编码问题）暂停门已被清掉；且没有在删门前检查 `supervisor.lock` 是否已被持锁。若原 supervisor 正在运行且因暂停门停在新轮边界，再运行该脚本可能先清门、第二个实例再被锁拒绝，导致原 supervisor 意外恢复。证据：[start_supervisor_detached.ps1](D:/NETEM_DSH_Stability/scripts/start_supervisor_detached.ps1) 8–15 行。

### 2.2 进程树、预算与生命周期

- **每轮一进程**：Supervisor 用 `DSH NEXT.exe --expose-internals <app.asar>/@deepseek-ai/dsh/lib/bin.js --profile headless --json --permission-mode danger-full-access --approval-policy never <prompt>` 启动；`cwd` 为项目根，`stdin=DEVNULL`，`CREATE_NO_WINDOW`。每轮新 main session；`NODE_OPTIONS` 前置 `host_probe.cjs --expose-gc`。证据：[supervisor.py](D:/NETEM_DSH_Stability/scripts/supervisor.py) 400–420 行。
- **双预算**：验证版默认 `maxMs=180000→240000`（生产）、`maxLaunches=30→60`（生产），由提示词传给 `drive`；`maxMs` 只是 driver 派发窗口，不是宿主退出时限。真正硬超时是 supervisor 的 `chunk-timeout-sec=1800`（生产）与 `maxLaunches` 仅限制启动数。17:50 新版改为 `max-ms=1200000`、`max-launches=100`、`chunk-timeout-sec=2700`、`call-budget-ms=480000` 等。证据：[supervisor.py](D:/NETEM_DSH_Stability/scripts/supervisor.py) 249–267、497–502、659–676 行；旧版参数见 [events.jsonl](D:/NETEM_DSH_Stability/logs/supervisor/events.jsonl) 正式 `supervisor_start` 行；新版参数见 09:51:26 的 `supervisor_start` 行。
- **进程树与清理边界**：`proc_memory(pid)` 取根进程 RSS/WS/Private/VMS + `children(recursive=True)` 的 RSS/Private，汇总 `tree_rss_mb/tree_private_mb`；超时或 `finally` 中仍有进程时执行 `taskkill.exe /PID <root> /T /F`（各自 30s/15s 上限），只针对自己启动的 root PID 树。没有 Job Object、cgroup 或跨平台抽象。证据：[supervisor.py](D:/NETEM_DSH_Stability/scripts/supervisor.py) 85–113、497–518 行。
- **采样内容**：轮询包含 `GlobalMemoryStatusEx`（系统可用物理/提交）、`psutil` 根+子进程内存、活动缓存统计、递归 sessions 统计、V8 probe 最后一行、每第 3 次样本读一次只读 DB（任务计数/running/usage）；**没有 CPU、线程、句柄、磁盘 IO 采样**。吞吐量报告里的 120.1s CPU/3.1% 是审计侧用进程时间测得，不是 Supervisor 自身输出。证据：[supervisor.py](D:/NETEM_DSH_Stability/scripts/supervisor.py) 72–82、144–174、450–487 行；[吞吐量报告](D:/桌面/考研英语/NETEM_Headless生产吞吐量与性能退化专项审计报告.md) 239–240 行。
- **共享的父进程树风险**：轮次中 `tree_rss_mb` 峰值 2.7–3.54GB，主要是最多 20 个 PTC worker 子进程；但 guard 只检查 headless 根进程 WS 与 V8 heapUsed，不检查 tree RSS/系统可用内存。32GB 机器够用，换到更小内存机型可能先触发系统压力而非 Supervisor guard。证据：[production-5 运行记录](D:/NETEM_DSH_Stability/metrics/runs/20261223T173407-production-5.json) 87–98 行；[验收报告](D:/桌面/考研英语/NETEM_DSH长期运行稳定性修复与生产恢复验收报告.md) 258 行。

### 2.3 pause gate 与 ACTIVE / DRAINING

- **旧验证版实际状态**：Supervisor 没有显式枚举/持久状态机；`run['status']` 只有 `starting/running/ok/failed`，循环靠 `is_paused()` 文件门中断。`active-chunk.json` 的 `active/pending` 是“当前分块是否有主会话/是否待发布 mainId”的布尔标记，不是运行状态机。`supervisor_state.paused` 只在进程结束第 651 行才刷新，**运行中该字段可能是上一轮遗留值**；运行中的真实判据是 pause 文件本身。证据：[supervisor.py](D:/NETEM_DSH_Stability/scripts/supervisor.py) 353–363、403、425–437、592–596、619–654 行；吞吐量报告 33 行也明确提示此口径。
- **暂停门语义**：文件 `var/v3-tasks/production-pause.json`，仅当 JSON 可解析且 `paused === true` 才算暂停；缺失/解析失败为“未暂停”（fail-open）。`run()` 启动时与每轮开始前检查，轮中不检查；`drive` 原验版每控制周期与等待循环结束后检查（`drive.mjs` 旧版；见验收报告 238–245 行）。暂停不杀正在运行的 headless；`drive` 可能继续等待子 Agent 树到 `maxMs/45s` 边界，随后 headless 自然等整棵树结束后退出。
- **production-5 的准 DRAIN 证据**：暂停门在 17:39:45.605 +08 置位（`reason=scheduling_optimization_deploy`）；production-5 实际 17:34:07.848→17:45:05.273，post `advance` 17:45:12.049、`rebuild` 17:45:43.722、`checkpoint` 17:45:51.061、归档 17:45:51.075、`chunk_finished` 17:45:51.077，之后无 production-6，`active-chunk` 17:45:51.075 清为 inactive，Supervisor PID 18624 于 17:48 已不在。即“运行中暂停 → 当前块自然完成并后处理 → 不接续”，但**不是**代码显式 DRAINING，没有排空截止时间/SLA，也没有暂停或退出事件（pause 由外部直接写文件，不经 `set_pause`，所以 events 只有 1 条历史 validation 的 `pause_set`）。
- **17:49 新滚动版的显式状态**：`createInitialState` 写 `phase: 'ACTIVE'`；主循环在 `pauseGate()/elapsed>=activeMs/launchedTotal>=maxLaunches` 时调用 `setPhase('DRAINING', reason)`；DRAINING 中禁止 claim/plan，只检测与摄取，非终态槽数归零后 `DONE: draining_complete`；单次 `run_code` 到 `callBudgetMs-4s` 返回 `continueNeeded=true`，状态落盘，等待主 Agent 重入；`hardDeadlineMs` 则 `DONE: hard_deadline`。证据：[drive.mjs](D:/桌面/考研英语/scripts/lib/drive.mjs) 1–10、171–195、239–248、311–385、387–469、514–521 行。此实现尚在修复中，见第 6 节时间线。
- **新滚动版 supervisor 的对应变更**：`build_prompt` 改为让主 Agent 循环调用同一 `run_code` 直到 `done=true`；传 `activeMs/callBudgetMs/hardDeadlineMs/maxConcurrent=20/config:{genLaunchCutoffMs,preflightLaunchCutoffMs}`；`call_budget_ms` 默认 480000、`gen` 截止 600000、`preflight` 截止 240000、`chunk_timeout` 2700。证据：[supervisor.py](D:/NETEM_DSH_Stability/scripts/supervisor.py) 249–267、659–676 行。

### 2.4 资源 guard、熔断、退避与超时

- **资源 guard（代码已实现，真实未触发）**：每 2s 轮询中，如果未 `ignore_pause` 且本轮未触发过，比较 V8 `heapUsedMB >= heap_guard_mb`（默认 1800）**或根进程 WS >= ws_guard_mb**（默认 2500）；触发只 `set_pause('runtime_resource_guard', ...)` 并加事件/记录，不杀进程、不阻止本轮 driver 继续；本轮驱动仍可继续产生尾部分块，等轮边界或 chunk 超时才停。生产 5 轮和验证 5 轮都未触发。证据：[supervisor.py](D:/NETEM_DSH_Stability/scripts/supervisor.py) 488–496、659–676 行；[验收报告](D:/桌面/考研英语/NETEM_DSH长期运行稳定性修复与生产恢复验收报告.md) 106、259、266 行。
- **chunk 超时（代码已实现，真实未触发）**：`elapsed > chunk_timeout_sec` 时 `taskkill /PID <root> /T /F` 并结束循环，记为 `timeout` problem；`finally` 再兜底。只覆盖子进程运行段；轮后 `advance/salvage/rebuild/checkpoint` 有各自 subprocess 超时，但全部失败只汇总为 `post_step_failed`。证据：[supervisor.py](D:/NETEM_DSH_Stability/scripts/supervisor.py) 497–518、543–590 行。
- **熔断与退避（代码已实现，真实未触发）**：正常轮返回 status≠ok 时 `consecutive_failures+=1`；达到 `max_failures`（默认 2）写 `supervisor_failure_circuit_breaker` 暂停门并 `break`；未达阈值则 `sleep(min(60, 10*consecutive_failures))`，即 10s→20s…上限 60s。**异常路径**（`run_cycle` 抛异常）计入失败并在达到阈值时熔断，但**未达阈值时不 sleep 退避**，立即下一轮。成功轮清零失败计数、无间隔直接下一轮。没有模型 429/Retry-After 语义。证据：[supervisor.py](D:/NETEM_DSH_Stability/scripts/supervisor.py) 625–647 行。
- **退出码口径**：循环结束打印 `ok: all(status==ok) and len(results)==cycles`，并 `return 0 if ... else 1`。由于生产启动传 `cycles=1000000`，一次合法暂停导致只完成 5 轮时退出打印 `ok:false` 且按代码返回 1，外部看门狗若不解析原因可能误判故障；进程最终状态未单独采集退出码，仅从代码确认。
- **结构化校验不足**：`post_ok` 只检查各 post step `exit_code == 0`。而 `v3-orchestrator rebuild()` 在子阶段非零时返回 `{rebuilt:false}` 但 CLI 仍正常退出 0（第 1119–1120、1214 行）；`advance` 有任务失败也可能 exit 0。因此“post exit0 / chunk ok”不等价于“业务步骤全部成功”。新滚动首跑 `launchesTotal=0` 仍记为 `ok` 正是该缺口的现成例子。证据：[supervisor.py](D:/NETEM_DSH_Stability/scripts/supervisor.py) 581–591 行；[v3-orchestrator.mjs](D:/桌面/考研英语/scripts/v3-orchestrator.mjs) 1114–1126、1214 行。

### 2.5 缓存/投影维护与清理边界

- **仅轮前/轮后归档，不删除原始会话**：`archive_cache(label)` 统计 `runtime/userhome/.dsh/storages/session_projcache/sessions` 下文件，非空则 `shutil.move` 到 `archive/projcache/<时间戳>_<label>`，重建空活动目录，核对归档前后条数/字节并写事件。轮前先 `check_and_recover_orphan_leases()`，要求 running 清理到 0，再归档；轮后在 post 步骤后归档。归档是“同盘 rename”（吞吐量报告实测约 0.01s），不动 `runtime/.../sessions` 原始日志。证据：[supervisor.py](D:/NETEM_DSH_Stability/scripts/supervisor.py) 220–247、384–398、564–579 行；吞吐量报告 220–226 行。
- **验证版真实效果**：5 轮活动缓存峰值 28/28/30/31/32 条、1,017,391/1,017,384/1,089,842/1,126,248/1,162,663B；轮末归档后活动缓存均回到 0；归档计数与归档前相同（如 production-5：32/1,162,497B）。证据：[production-5 运行记录](D:/NETEM_DSH_Stability/metrics/runs/20261223T173407-production-5.json) 689–713 行；[自动生产报告](D:/桌面/考研英语/NETEM_Headless正式持续生产运行报告.md) 197–207 行。
- **清理边界与风险**：没有保留期/容量配额/压缩/删除策略；`archive/projcache` 与原始 sessions 均单调增长（production-5 后：10 个归档目录/10,826,387B，原始 sessions 298 文件/81,281,563B；D 盘剩 222.94GB，C 9.69GB）。归档前未以进程级句柄或独立维护租约确认没有“其他非 Supervisor 启动的 DSH 进程”正在使用同一 DSH_HOME；仅依赖 supervisor 锁和轮次顺序。
- **DSH 专有性**：路径 `.../storages/session_projcache/sessions`、`session_projcache` 无淘汰接口、旧 Desktop home 约 1.34GB 缓存未 live cutover（报告称隔离副本已验证，原 home 切换未执行），均为 DSH 后端/本机部署细节，不应进通用核心。证据：[验收报告](D:/桌面/考研英语/NETEM_DSH长期运行稳定性修复与生产恢复验收报告.md) 30–38、59–72、264 行；[RUNBOOK.md](D:/NETEM_DSH_Stability/RUNBOOK.md) 32–37 行。

### 2.6 轮后确定性处理与 checkpoint

- **固定顺序**：[supervisor.py](D:/NETEM_DSH_Stability/scripts/supervisor.py) 543–568 行：若捕获到 `session_id` → `advance`（240s 超时）→ 若 `tasks.error_code='NO_SESSION'` 且 `updated_at>=started_iso` 的 id 非空则 `salvage`（300s）→ `rebuild`（360s）→ `checkpoint`（120s）。所有步骤带 `DSH_SESSION_ID=session_id` 子进程环境；每步结果写 `post` 与事件。若没捕获 session id 则跳过 post 并标 `no_session_id`。
- **salvage 真实验证仅在有界验证**：`events.jsonl` 中唯一 `post_step:salvage` 是 `20261223T142109-stability-b-1`，退出 0、返回 20 条 `results`（全部 succeeded）；生产窗口 5 轮无 salvage（运行记录无 salvage 字段，正式报告 218 行说 0 次）。早期 NO_SESSION 根因是 PTC 清空环境变量 + orchestrator 只读旧 current-session；已通过 `runtime-home.json`、`active-chunk.json` 和 `getMainId` 修改解决。证据：[events.jsonl](D:/NETEM_DSH_Stability/logs/supervisor/events.jsonl) stability-b 后续行；[v3-orchestrator.mjs](D:/桌面/考研英语/scripts/v3-orchestrator.mjs) 66–76、1246–1264 行；[验收报告](D:/桌面/考研英语/NETEM_DSH长期运行稳定性修复与生产恢复验收报告.md) 16、81–83、215 行。
- **checkpoint 是派生控制面快照，不是崩溃一致性快照**：`writeCheckpoint()` 汇总 status/progress/tasks 近期失败/decisions/nextPriorities/usage，写单一 `v3-execution-checkpoint.v1.json` 和 `.md`；不保存运行中的子 Agent 状态、不保留历史版本序列。10 轮（5 验证+5 生产）全部 checkpoint exit0；production-5 后的 `updatedAt=2026-12-23T09:45:50.990Z`。恢复实际依赖 SQLite 队列/attempts + 原始 sessions + checkpoint 摘要 + salvage。证据：[v3-orchestrator.mjs](D:/桌面/考研英语/scripts/v3-orchestrator.mjs) 1170–1204 行；[v3-execution-checkpoint.v1.md](D:/桌面/考研英语/reports/v3-execution-checkpoint.v1.md) 1–11 行。

### 2.7 报告守护器与统计口径

- **守护行为**：`daemon(poll_sec=60, report_interval_sec=300, max_hours=72)` 取得 reporter 锁；每 60s `compute_metrics(include_session_usage=False)` 并 `write_snapshot()` 追加 series；满足 `completed_chunks>=3 && observed_sec>=1800 && auto_handoffs>=2` 后，首次/每 300s 重新 `compute_metrics(include_session_usage=True)`、生成正式报告并原子写；异常只记 `reporter.log` 后继续循环；进程到最大小时数退。证据：[production_report.py](D:/NETEM_DSH_Stability/scripts/production_report.py) 637–646、1111–1182 行。
- **独立性与重启**：由 `start_reporter_detached.ps1` 用 WMI 启 pythonw；不依赖 supervisor 存活，17:48 Supervisor 已退出时 reporter 仍存活。`reporter.log` 记录 08:27:55 pid22624、08:36:20 pid23768、09:19:16 pid8812、09:25:23 pid23088、09:51:40 pid13512 五次启动，均无报错/正常退出日志；说明当前靠人工/外部重启，不是自愈服务。`production_report.py` 的 `reporter_started_at` 用 `st.get(...) or iso(...)`，重启后仍显示最早的 08:36:20.529Z（见 17:52:43 的 state），不能作为当前进程启动时间。
- **口径价值**：同时报告 `usage_ledger` 账本（已摄取/可能重试多次计账）和原始会话日志汇总（含主会话处理子 Agent 通知、重试、工具往返等，口径不同，不能混用）；对账了 knowledge 总体口径与分维 assessable 口径；这些避免了把 Token/覆盖率误读成单一指标。证据：[正式报告](D:/桌面/考研英语/NETEM_Headless正式持续生产运行报告.md) 47–60、123–159 行；[Token 审计报告](D:/桌面/考研英语/NETEM_Token实际用途专项审计报告.md) 10–17、183–234 行。
- **可观测性瑕疵**：① 报告刷新调用 `try_orchestrator_status()`（见摘要 6），非严格只读；② `supervisor_alive` 用进程命令行子串匹配，且只认 `supervisor.py + --label + production + --cycles`，不一定能识别所有启动方式；③ 已完成运行数以 `ended_at` 为准，会把 17:52 新滚动版 0 启动的 `20261223T175126-production-1` 也计为 completed（17:52:43 series 已显示 completed=6，而正式报告 17:51:43 仍为 5），产能统计必须按版本/有效派发过滤；④ 正式报告 159 行仍写“按已完成的 3 个正式生产分块汇总”，但同报告 141 行与表里已有 5 个块，属模板文字漂移；⑤ `.ps1` 状态查看调用同一个 RW `status` 路径。

## 3. 成熟度分层（严格区分证据等级）

| 能力/机制 | 分类 | 实际证据 | 说明 |
|---|---|---|---|
| 每分块新 headless 进程、新 main session、隔离 DSH_HOME、缓存轮末归档回零 | **已生产验证**（实现为 DSH 专有） | production-1…5 全部 exit0/ok；144 子会话；缓存峰值 32 条/1.16MB→轮末 0；累计原始 sessions 298 目录仍保留 | 只在约 1.5h、5 块、32GB 机器上验证；不等于长周期 |
| 单 Supervisor 进程内自动跨分块接续 | **已生产验证** | 一个 `supervisor_start`(pid18624,08:16:42Z) 后 5 次 `chunk_finished`；报告 auto handoffs=4（间隔 40.0/39.4/50.5/43.7s） | 同块内重启间隔 0.2–0.35s 未自动记入 handoff |
| 暂停门在轮边界停止接续并完成当前块收尾 | **已生产验证（一次，行为层）**；显式 DRAINING 状态机不属于此结论 | production-5 在 pause 置位后仍完整跑完并 post/归档；无 production-6 | 旧版无 DRAINING 枚举；暂停期间无提前排空信号、无强制超时 |
| 轮后 advance/rebuild/checkpoint + 缓存归档 | **已生产验证（5/5）** | 5 轮 post exit0、advance 20/20、rebuild/checkpoint exit0、归档核对一致 | 校验只看 exit code；rebuild 子阶段失败可被漏判；checkpoint 非版本化/非实时 |
| 外部脱离 DSH 的 WMI detached 启动 | **已生产验证（运行结果）**；脚本边界未充分验证 | 17:19 接管后 PID18624 独立于 Desktop；17:48 reporter 23088 与 supervisor 生命周期独立 | 启动脚本先删暂停门后 Create、未预查锁，见 2.1 |
| supervisor/drive/reporter 三层锁 | **已实现未充分验证** | 代码路径明确；验收报告称锁已实测；生产/验证均为自然单实例，events 无争抢测试记录 | 没有对抗性双启动、崩溃遗留锁恢复的原始事件；reporter 锁用文件读会受 OS 锁影响 |
| 资源 guard（heap 1800MB / WS 2500MB） | **已实现未充分验证** | 代码存在；生产 5 轮与验证 5 轮均 0 次触发 | 只 guard 根进程 WS+V8 heap；不 guard tree RSS/系统内存/CPU；触发不杀当前块 |
| chunk 超时 1800s + 失败熔断 max_failures=2 + 退避 | **已实现未充分验证** | 代码存在；生产/验证均未触发；events 无 timeout/breaker 事件 | 异常路径未退避；熔断后需人工重启；退避无 jitter/429 语义；超时未真实演练 |
| 自动 salvage / 过期租约 recover | **已实现、验证轮实测（非正式生产）；恢复边界未充分验证** | stability-b post salvage exit0/20 results；验收报告称 15 个过期旧租约经 recover 释放；正式生产 salvage 0 | `recoverStale()` 只回收已过期租约；遇到未过期孤立 running 时 supervisor 直接抛错不等待，连续失败会熔断 |
| 自动报告/60s 采样/5min 刷新/72h 自退 | **已生产验证（基本功能）**；严格只读与长期自愈未验证 | 17:48 84 次→17:52 89 次快照；报告 17:18 首成、17:51 刷新；reporter 多次重启 | 72h 上限未真实跑到；无自动重启；status 子进程破坏严格只读；PID/start 字段有陈旧窗口 |
| 显式持久状态机 `STARTing/ACTIVE/DRAINING/STOPPED/FAULTED` | **仅提出（旧版无）；新滚动版刚实现 ACTIVE/DRAINING/DONE，未充分验证** | 旧版见 2.3；新版见 drive.mjs 171–195、311–385 与 17:51 首跑 0 启动证据 | 通用 Supervisor 仍建议把 phase 提升到 supervisor 主体并持久化 |
| CPU 采样、树 RSS/system memory guard、磁盘水位 guard | **仅提出** | supervisor/host_probe/production_report 均无 CPU 字段（grep 无 cpu/times） | 吞吐报告的 CPU 数值为审计外部测量；需在通用 Supervisor 补齐 |
| `session_projcache` LRU/按需加载、DSH 堆上调、PTC env-strip 适配 | **DSH 后端专有**；上游淘汰仅“报告核对未实现” | 根因/验收报告引用安装包源码与上游 README；旧缓存 4,961–4,964 条/1.28–1.34GB；旧 Desktop cache 未 cutover | 当前方案是绕开而非修复 DSH 缓存引擎；升级 DSH 需重验 headless/PTC/session 格式 |

## 4. 真实故障模式与可测试验收条件

> 下面 F1–F7、F9 有真实运行或代码证据；F8 限流为**未观察到、仅候选**。验收条件写成可用于通用 Supervisor 的测试规格；“建议阈值”可按目标机/业务调整，不能把未执行的测试写成已通过。

| 编号 | 故障模式 | 真实证据与判断 | 可测试验收条件（建议） |
|---|---|---|---|
| F1 | 宿主 V8 堆 OOM / `CALL_AND_RETRY_LAST` | 六次 Desktop host 退出 134（2026-12-22 14:51:30Z→18:16:17Z）；系统仍有 ≥14.6GB 可用内存；缓存 1.28GB；无 heap snapshot，最后 256MB 具体分配未逐对象证实。缓解后 headless 5 轮 heapUsed 峰值 202.53MB（4192MB 限值）。 | 24h 或 ≥100 分块 soak：0 次 exit134、0 次 OOM；根进程 heapUsed/WS 峰值低于 guard 并留 ≥30% 余量；在隔离测试中注入可控堆/驻留增长，guard 必须在硬限前触发并写入原因；进入 DRAINING 后在 grace 内只杀自有进程树，无孤儿 PID；重启后可恢复且不重复认领旧任务。证据：根因报告 11–47、226–278 行；验收报告 163–171 行；本次 5 轮 run JSON。 |
| F2 | 投影缓存无界 / 归档与原始 sessions 单调增长 | 旧 Desktop 4,964 条/约1.28GB、2,503 条约480KB；根因 `loadAll` 全量常驻 + 无淘汰。新方案仅把活动域限制为每轮 28–32 条/1.0–1.16MB，但 `archive/projcache` 与 `runtime/.../sessions` 仍线性累积（10 归档/10.8MB，298 会话/81MB；C 盘仅 9.69GB 空闲）。 | 活动缓存预算（如每块≤记录数/字节上限，具体由 adapter 配）在轮后归档必须回到 0；连续 30/100 轮 active 峰值不随累计 session 数增长；归档前后记录/字节完全相等；模拟超预算（双倍 maxLaunches/注入大缓存）必须触发 guard 或维护排空；磁盘/归档/原始 sessions 增长有配额与低水位暂停线，触发前停止接新块；恢复/保留策略演练可还原归档，且不得把未授权删除当清理。 |
| F3 | running 陈旧 / 过期租约与未过期孤立租约 | 旧 Desktop 崩溃后 15 个 `status='running'` 且租约早已过期、`task_attempts.finished_at=NULL`，无驱动回收；`recoverStale()` 只更新 `lease_expires_at < now` 的行，未过期 running 原样保留；supervisor 轮前 `recover` 后若仍非 0 立即抛错；新生产 5 轮轮末 running 均 0、无重复成功/重复 running。 | 故障注入：在每个阶段（claim 后/launch 后/子会话完成后/advance 前）杀死宿主或 Ctrl-C supervisor；重启或新 supervisor 必须在定义 grace 内识别死亡 worker 并安全重排，或保持暂停且给出结构化 reason；任一时刻每任务 ≤1 个 running attempt、≤1 个 succeeded；无租约过期任务长期滞留；`advance/salvage` 幂等重复执行不产生双写；无法确认租约的安全性时不得继续派发。 |
| F4 | 吞吐退化 / 单任务输出变慢与膨胀 | 同路由/模型/effort 新旧窗口比较：子会话可观测输出速率约 209→162 tok/s（−22.6%）；GEN 单任务输出 +15.8%、时长 +47.7%；PREFLIGHT 输出 +42.5%、时长 +90.7%；无法排除 provider 时段/排队或 profile 差异，无 TTFT/429/服务端排队明细。 | 固定 provider/model/prompt/任务组合的交替 A/B（≥2h 或 ≥30 个同类任务）：每任务 tok/s 与墙钟产出不劣于基线 >10–15%（p95）；同时采集 provider 延迟/错误状态与任务混合；**Supervisor 自身 CPU ≤1% 单核、RSS ≤约100MB、探针/GC 对吞吐影响 ≤2%**；若模型端退化，应归因到 provider/profile 而非用提高并发掩盖。证据：吞吐量报告 66–88、250–270 行。 |
| F5 | 补位慢、尾部排空、DB running 假满（旧版已证实） | 旧版 `maxMs=240s` 到约 238s 即停止 claim，之后不补位；三轮尾部 12m41s/13m49s/19m38s，实际平均并发仅 7.18/6.82/4.94，空槽率 64–75%，浪费 38,408 slot-s≈10.67 agent·h；DB running 均值约 19.56，而真实子会话约 7.71；原因含等待全部完成/≤45s 才进下一 cycle、结束→摄取延迟均值 398–446s。新滚动版目标就是修此问题，但首跑未派发，未验证。 | 影子/合成队列：槽释放（子会话 finished）到 `advance` 摄取 pending 的 p95 ≤30s；实际 active 槽释放到补位 launch 的 p95 ≤30s；`pending>0` 且 active<cap 时平均实际占用 ≥80% cap；尾部空槽 ≤10% 总 slot-second；DB running 与真实 active 的持续偏差 ≤30s；无重复 claim/launch；每块实际 `launchesTotal>0` 且产出/小时不低于基线；出现 0 启动但 exit0 时必须记为 `no_progress` 而非 ok。证据：吞吐量报告 90–132、154–177 行；新试跑记录 144–225 行。 |
| F6 | 预检积压与任务结构失衡 | 正式窗口 pending 138→171（3 轮 +33），preflight 占 148/156；每轮 GEN 约产生 24 个逐词 preflight，只消化约 12；GEN+PREFLIGHT 占子 Agent 工时 87.3%，下游 blind/audit 被卡；属 NETEM 调度/供给策略，不是通用 Supervisor 的职责。 | 在保持总 cap=20 与质量门的前提下，连续 3 轮 preflight pending 不增长、下游 audit/blind 不饿死；各角色有效完成任务/小时和 ready 增速不低于基线；若调整 plan/claim 配额，回放同一 pending 分布，检查无死锁/饥饿、无重复入队、审核/冻结哈希不变。证据：吞吐量报告 16、250–258、278 行。 |
| F7 | 监控与历史扫描 O(N) 成本、GC 干扰 | `session_stats()` 每次 2s 轮询做两遍 `rglob` 全 sessions 树；吞吐量报告在 256 会话测得 169ms/次，Supervisor sample 间隔 2.12→2.19s 随会话数增长；`dsh_usage.py children` 带窗口解码中位 1.77s/次，等待循环约每 4s 调一次；probe 每 45s 强 GC，76 次无暂停耗时记录；Supervisor 自身 CPU 审计测得 3.1% 单核。 | 用 100/500/1000 会话目录基准：supervisor 单次采样 O(1) 或增量索引、≤50ms；轮询周期漂移 <10%；probe/GC 暂停 p95 有指标且低于阈值（如 ≤50ms，需目标机校准）；观测器/历史扫描 CPU 不造成主流程吞吐下降 >2%；GC 可配置且可关闭做对照；历史日志解码不默认读取消息正文，只输出聚合。证据：吞吐量报告 230–240 行；host_probe.cjs 22–28 行；supervisor.py 144–151、437–487 行。 |
| F8 | 模型限流 / 429 / 5xx / 超时（**候选，未证实发生**） | 正式窗口 83/83（或最终 144/144 attempts）成功、0 重试、0 failed，事件/报告未出现 429/限流；模型变慢只能确认输出 tok/s 下降，不能确认 provider 限流；根因报告也指出历史日志不含逐 HTTP 状态码。 | Mock provider 注入 429（带/不带 Retry-After）、5xx、流中断、超时：适配器记录 status code、provider 延迟、重试次数；按错误类别退避（指数+抖动）并设上限；不把单任务限流误判为宿主 OOM/整块故障；不重复执行已成功任务；超过连续基础设施失败阈值则停止准入并 pause；恢复后吞吐恢复、无孤儿租约；真实生产至少记录可区分 provider 错误率与任务失败率。 |
| F9 | 状态陈旧、静默无进展与“伪只读”观测器 | 实测：`supervisor_state.paused` 在进程活动期间保持旧值；17:51:26 新 supervisor 启动后 state 仍停在 10 次/09:45；17:52 新滚动首跑 39s、0 启动、14 次 claimEmpty 仍被记为 ok；report 完成块数在 17:52:43 变成 6（含 0 启动块）；`reporter_started_at` 重启后不变；`production_report.py` 报告刷新会起 `orchestrator status` 并打开 RW scheduler/PRAGMA/migrate。 | 状态文件在每次进入 STARTING/ACTIVE/DRAINING/STOPPED/FAULTED 时原子更新并带 `phase`/`reason`/`updated_at`/`supervisor_pid`；liveness 以锁/OS 句柄为准，不以静态字段为准；`launchesTotal==0 && pending>0`、`rebuild.rebuilt==false && rebuildNeeded` 等业务不健康必须进入 structured problems，不能只靠 exit0；正常 drain/暂停退出码与真实失败区分；观测器在生产 DB 上以 SQLite `mode=ro`/`PRAGMA query_only` 或独立只读副本获取数据，审计测试证明 0 write transaction、0 DB/WAL mtime 变化；报告文本标注生成时间、数据截止时间和有效块过滤条件。 |

**关于旧版 `maxMs/maxLaunches` 与尾部浪费的补充**：吞吐量报告确认旧版实际只启动 27/27/29 个（未触达 maxLaunches=60），在约 238s 被 maxMs 截断；cycle2 后一旦剩余 ≤25s 主循环退出，此后短任务完成不再补位；这是“预算配置 + 等待逻辑”而非并发上限 20 本身造成。新滚动版把 ACTIVE 内按完成事件补位、DRAINING 延后到边界，方向上对应该证据；但在首跑 0 启动、暂停修复前，不可宣称问题已解。

## 5. 通用 APR Supervisor 与 BackendMaintenanceHook 的分层建议

### 5.1 适合进 APR 通用 Supervisor 的机制

1. **单实例与所有权边界**：OS 级进程锁（不依赖锁文件存在/内容）+ 运行 PID/实例 UUID/心跳；对子进程与锁采用明确 fencing；启动脚本不得在成功获锁前清除暂停/开始动作。
2. **显式生命周期状态机**：至少 `STARTING → ACTIVE → DRAINING → STOPPED`，异常为 `FAULTED`；`ACTIVE` 才允许新 admission；pause/资源 guard/熔断/人工 stop 都转 `DRAINING`（记录原因、进入时间、剩余在途），排空上限到后只终止自有进程树；`DRAINING` 后仍执行后处理/checkpoint/维护，再退出。正常 drain 退出码应区别于故障。
3. **受控子进程与硬预算**：按 LaunchSpec 启动单个 owned root；记录 PID/树；预算包含运行总墙钟、派发预算/启动数（由后端解释）、排空 grace；超时只杀 owned tree；退出后检查子进程残余。
4. **统一遥测与 guard**：根进程/递归子树的 RSS/WS/Private、系统可用内存/提交、CPU 时间/占用、磁盘水位、事件循环/GC 延迟（若后端支持）、后端队列/真实占用向量；阈值分级（warn→pause→force drain），guard 应覆盖树级/系统级，而非只看根 WS。采样成本 O(1)/增量，带时间戳与采样延迟。
5. **失败分类、退避、熔断**：区分“业务质量失败/模型限流/临时基础设施/致命崩溃”；可重试错误使用有上限指数退避+抖动、尊重 Retry-After；所有路径（含异常）都走退避；连续失败熔断并持久化原因；恢复需要显式人工确认，不自动清 pause。
6. **耐久记录与恢复**：原子写 state/event/run summary；checkpoint 为版本化、带 schema/时间/哈希的指针；run 记录区分“进程成功”“业务成功”“无进展”；单一事实来源标明新鲜度。
7. **只读观测契约**：观测器独立进程、独立锁、独立退出策略；对生产状态只允许严格无写连接/只读快照；输出报告带生成时间、数据截止、样本版本、过滤口径；不得用进程名子串或静态 state 字段推断关键状态。

### 5.2 应通过 `BackendMaintenanceHook`（适配器）实现的 DSH/NETEM 专有部分

建议接口（名称/组织可按 APR 现有代码调整）——Supervisor 只编排以下契约，不引用 `session_projcache`、DSH CLI 或 NETEM 表名：

```text
BackendMaintenanceHook:
  preflightQuiesce() -> {ok, running, expiredRecovered, reason}
  prepareRuntime(ctx) -> {cmd, args, env, cwd, runtimeRoot, ownershipToken}
  onEnterDraining(reason) -> void              # 通知后端/写后端自己的准入信号
  readLiveState() -> {phase, activeJobs, pending, usage, health, sideEffectClass}
  archiveEphemeral(phase) -> {moved, recordsBefore, bytesBefore, recordsAfter, bytesAfter, archivePath}
  quiesceVerify() -> {ok, remaining}          # 轮后确认无自动执行器仍持有任务
  postProcess(ctx) -> StepResult[]            # advance/salvage/rebuild/checkpoint；每项带语义成功字段
  captureCheckpoint() -> {schema, path, sha256, updatedAt, version}
  classifyError(err) -> {class, retryable, retryAfterMs}
  cleanupRetention(policy) -> Report          # 只按显式策略/备份后执行
```

对应到本次考古的 DSH/NETEM 细节：

| 专有机制 | 放入 adapter 的理由/实现位置 | 通用 Supervisor 不应知道的内容 |
|---|---|---|
| DSH headless 启动参数、`DSH_HOME/USERPROFILE`、隔离 runtime home、profile/PTC/danger-full-access 设置 | 只有 adapter 知道官方 DSH CLI 路径、Electron Node、headless profile、heap 4192MB 限制、PTC 子进程 512MB 等。 | 不得把 DSH 路径/参数写死到核心；LaunchSpec 来自 hook。 |
| `NODE_OPTIONS=--require host_probe.cjs --expose-gc`、匹配 `dsh/lib/bin.js`、3s/45s GC | 探针依赖 DSH/Electron 进程命令行与 V8 GC；`host_probe.cjs` 是 DSH 专用采样器。 | 通用层只接收 `BackendMetrics`（可选 heap/GC 字段），不要把强制 GC 当默认通用行为；GC 成本需可配置/可关闭。 |
| `active-chunk.json` / `runtime-home.json` / `chunk_session_*.json` | 是 PTC 剥离环境变量后的项目内 workaround；session mainId 发布、orchestrator `getMainId`、salvage 匹配都依赖它。 | 通用核心用 adapter 返回的 `runId/jobId`；不硬编码 marker 文件名或 JSON 字段。 |
| `session_projcache/sessions` 路径、归档/空目录重建、大记录统计、旧 Desktop cache cutover | DSH 官方无淘汰接口，只能带外维护；缓存位于 DSH 存储域、旧 Desktop home 还有独立 1.34GB 风险。 | 核心只调用 `archiveEphemeral(phase)` 并核对前后统计；不拼 `storages/session_projcache/sessions`；不要假设清理=删除原始会话日志。 |
| `v3-orchestrator advance/salvage/rebuild/checkpoint/recover`、SQLite tasks/attempts/lease、drive.lock/pause 文件、`maxMs/maxLaunches`、adoption/claim 逻辑 | 任务语义/质量门/租约模型/重建阶段全属 NETEM 控制面；salvage 匹配 label+时间+完成子会话并用哈希绑定，不能用通用“重启任务”替代。 | 核心只认识 `postProcess` 的结构化步骤结果；adapter 必须把 `rebuild` 子阶段非零等业务失败变成结构化失败，而非仅依赖 exit code。 |
| 会话日志解码/Token 对账/ledger 统计、`usage_ledger`、coverage/knowledge 口径 | DSH `session.v4.jsonl.zstd` 格式、usage 行字段、账本与实际日志双口径是后端/项目专有；读取会接触私人内容风险。 | 核心只接收聚合 `usage`/成本（若配价）与健康指标；默认不复制/持久化消息正文；隐私边界写在 adapter 接口文档中。 |
| 真实占用/补位信号（子会话 finished、DB running、队列 pending、角色配额） | 旧版 `DB running` 因延迟 advance 而“假满”；新滚动版用 child completion + 轻量 advance + active slots 计算真实占用，说明占用模型必须由 adapter 提供。 | 核心不应直接把数据库 status=`running` 当实际并发；要求 adapter 提供 `realActive/claimedNotStarted/finishedPendingIngest/pending` 等语义。 |
| WMI/Win32 启动、Windows 特定 heap/内存/进程 API | 本机部署细节；通用 Supervisor 应抽象进程/信号/内存后端，Windows 用 Win32 Job Object 或至少 `taskkill /T`，Linux 用 process group/cgroup 等。 | 不把 `msvcrt`/WMI/`GlobalMemoryStatusEx` 作为唯一平台实现。 |

### 5.3 针对 NETEM 新滚动引擎的额外验收建议（非本次已通过）

- 新滚动版首次试跑 `launchesTotal=0` 是阻断级缺陷；修好后用隔离队列/影子环境验证 ACTIVE 的首波 claim、DRAINING 触发（activeMs/maxLaunches/pause）、单 call 到 `continueNeeded` 的重入、服务重启后的 rolling state 恢复、每槽只 launch 一次、同 chunk 不丢摄取。
- 重点防止 `continueNeeded` 情况下主 Agent 不继续调用 run_code 导致“call_budget 返回但 chunk 半途停”：Supervisor 当前只等 headless 进程 exit0，不检查 `drive_last_run.done/phaseReason` 或 `continueNeeded`，新运行即使 `done=false` 也会被视为正常退出；应先校验结构化结果并决定重入/失败。证据：[supervisor.py](D:/NETEM_DSH_Stability/scripts/supervisor.py) 523–541、581–590 行；[drive.mjs](D:/桌面/考研英语/scripts/lib/drive.mjs) 514–521 行。
- 把心跳/liveness 放进 rolling state；`readChunkInfo()` 使用 `Date.parse(marker.capturedAt)` 作为 `startedAtMs`（capturedAt 是 session 事件捕获时间，不是 supervisor chunk 启动时间），与 supervisor 的 `startedAt` 可能有小差异，需在验收中核对预算边界。证据：[drive.mjs](D:/桌面/考研英语/scripts/lib/drive.mjs) 78–85、171–178 行。

## 6. 当前实际运行状态证据（只读采样；状态在采样期间变化）

### 6.1 动态时间线（均为 +08 本地时间 / UTC 标注）

| 采样时刻（+08） | 关键运行时事实 |
|---|---|
| 17:48:26–17:49:20 | **旧生产已暂停、无 supervisor**：PID 18624/6240 不在；`production-pause.json` 为 `{paused:true,reason:'scheduling_optimization_deploy',at:'2026-12-23T09:39:45.605Z'}`；`active-chunk` 为 `active:false,pending:false,chunkId=20261223T173407-production-5,endedAt=2026-12-23T09:45:51.075Z`；`supervisor_state`: runs_total=10, consecutive_failures=0, last_status=ok, updated_at=09:45:51.078Z；reporter PID 23088 存活，series 最新 09:49:19.918Z（85 行）；reporter log 显示 4 次启动（08:27:55/08:36:20/09:19:16/09:25:23）。 |
| 17:49:37–17:50:46 | **代码被并发修改**：`drive.mjs` mtime 17:49:37，大小 13,556→35,966B；`supervisor.py` 17:50:07，36,064→38,494B；`production_report.py` 17:50:46，84,506→84,678B（修改者非本成员）。旧验证 hash 与新 hash 见 6.3。 |
| 17:51:26–17:52:05 | 新 supervisor PID 316 启动，args=`cycles=1000000,max_ms=1200000,max_launches=100,chunk_timeout_sec=2700,call_budget_ms=480000,gen_launch_cutoff_ms=600000,preflight_launch_cutoff_ms=240000`；新 chunk `20261223T175126-production-1` 17:51:27 +08 左右 active，17:52:05.847 exit0，39.45s；drive `done=true,phaseReason=draining_complete,launchesTotal=0,claims=0,claimEmpty=14,errors=0,pendingTotal=196`；17:51:59.895 pause 门写 `{reason:'fix_drive_node_execpath',paused:true}`；post 步骤 17:52:06–17:52:14 完成，supervisor_state runs_total 更新 11、last_status=ok、updated_at=09:52:14.185Z。 |
| 17:52:06–17:52:43 | 17:52:14 chunk 记为 `status=ok`（尽管 0 启动）；17:52:29 新 supervisor PID 19168 再次启动；17:52:37 采样 `active-chunk` 已变为 `chunkId=20261223T175230-production-1, active=true,pending=false`（新滚动块仍活跃），pause 文件此时不存在；reporter PID 13512 存活；17:52:43 reporter state 显示 snapshots=89、completed_production_runs=6（含 0 启动块）、active_chunk_id=175230-production-1、supervisor_alive=true、cache_json_records=21。 |

**结论**：到本报告末尾，系统处于“**滚动优化版本正在部署/修复与重启**”的动态窗口，而非一个稳定的生产快照；任何“当前运行中/已暂停/已完成 N 块”的断言都必须带精确时间和版本，不能直接引用较早的 HANDOFF/RUNBOOK/报告。本成员未触发上述任何改动、暂停、启动或重启。

### 6.2 已被 5 轮正式生产验证的指标（旧版，稳定考古基线）

| 分块 | 开始→结束（UTC，08:xx/09:xx） | 耗时(s) | status/exit | 根 WS峰值 MB | 根 Private峰值 MB | V8 heap峰值 MB | 树 RSS峰值 MB | 活动缓存峰值记录/字节 | 归档后活动缓存 | 新增会话目录 | advance |
|---|---|---:|---|---:|---:|---:|---:|---|---|---:|---|
| production-1 | 08:16:42→08:33:29 | 1007.08 | ok / 0 | 482.58 | 446.34 | 162.35 | 2730.51 | 28 / 1,017,391 | 0 | 28（27子） | 20 succeed / 0 fail |
| production-2 | 08:34:09→08:52:02 | 1073.32 | ok / 0 | 526.14 | 487.49 | 202.53 | 2953.84 | 28 / 1,017,384 | 0 | 28（27子） | 20 succeed / 0 fail |
| production-3 | 08:52:42→09:16:25 | 1423.02 | ok / 0 | 485.50 | 454.21 | 173.42 | 2983.19 | 30 / 1,089,842 | 0 | 30（29子） | 20 succeed / 0 fail |
| production-4 | 09:17:15→09:33:24 | 968.34 | ok / 0 | 492.03 | 452.00 | 169.04 | 3474.20 | 31 / 1,126,248 | 0 | 31（30子） | 20 succeed / 0 fail |
| production-5 | 09:34:07→09:45:05 | 657.42 | ok / 0 | 510.35 | 471.41 | 165.01 | 3541.41 | 32 / 1,162,663 | 0 | 32（31子） | 20 succeed / 0 fail |

- 5 轮均 `problems=[]`、`db_after.running_count=0`、`post.advance/rebuild/checkpoint exit_code=0`、无 salvage、无 guard/timeout 触发；合计 Headless 有效运行 5,129.18s（1h25m29s），首个 chunk start 到末次 post/归档约 89m09s；正式报告称自动接续 4 次（40.0/39.4/50.5/43.7s 间隔）。
- 最新稳定检查点（09:45:50.990Z）：usableItems=36,713；aiAuditedProfiles=4,050；aiCuratedProfiles=4,346；allSixDimensionsReadyWords=1,480；allSixDimensionsUsableWords=1,877；knowledge 27,222/113,176=24.05%；基础批次 generated=471/1,378、audited=460、剩余基础批次 907；DB 队列在 17:46:06 的快照为 pending=196、running=0、succeeded=2,465、failed=44、cancelled=4（总任务状态为累计口径，failed 含历史）。证据：[v3-execution-checkpoint.v1.md](D:/桌面/考研英语/reports/v3-execution-checkpoint.v1.md) 1–11 行；[production_report_snapshot.json](D:/NETEM_DSH_Stability/metrics/production_report_snapshot.json) 2–16、47–81 行；[正式报告](D:/桌面/考研英语/NETEM_Headless正式持续生产运行报告.md) 3–17、21–34、251–265 行。

### 6.3 采样时文件版本（避免把旧/新代码混淆）

| 文件 | 旧验证版（本报告机制分析主要依据） | 17:49–17:50 新版本（仅增量审阅） |
|---|---|---|
| `supervisor.py` | mtime 14:27:40，36,064B，SHA-256 `DB2C1ECF…153380` | mtime 17:50:07，38,494B，SHA-256 `3F2FAA7D…02F3B` |
| `drive.mjs`（项目 scripts/lib） | mtime 14:08:14，13,556B，SHA-256 `72F02BCB…CAF65B`（与验收报告一致） | mtime 17:49:37，35,966B，SHA-256 `63217A48…C7558C` |
| `production_report.py` | mtime 17:25:20，84,506B，SHA-256 `C613E345…A12E5` | mtime 17:50:46，84,678B，SHA-256 `385A705A…41C027` |
| `v3-orchestrator.mjs` | mtime 14:24:24，101,263B，SHA-256 `5EF1899E…11FB1`（与验收一致） | 采样时未见变化 |

### 6.4 不应信任静态报告超过实际运行文件时间的实例

- [HANDOFF.md](D:/NETEM_DSH_Stability/HANDOFF.md) 3–16 行（mtime 17:25:42）写“正式持续生产已恢复并运行中、PID 18624、production-4 运行中”；但 17:39:45 已有新暂停门、17:45 production-5 完成、17:48 PID 18624 不存在。它只是较早的快照。
- [RUNBOOK.md](D:/NETEM_DSH_Stability/RUNBOOK.md) 44–50 行同样写 16:16 接管的静态 PID 18624；不应作为实时状态。
- 正式自动报告在 17:46/17:51 刷新时写“监督器未检测到/暂存 pause”；17:51:43 又写 supervisor PID 316 存活、暂停未开启（新滚动版）；17:52:43 series 已显示 completed=6 与 active 175230。同一分钟内状态因部署反复变化；**以带时间戳的 state/active-chunk/events/series 和 OS 进程为准，并把报告当派生视图**。
- 当前 `supervisor_state.json` 在 17:52:37 已是 runs_total=11、updated_at 09:52:14.185Z；但 `running` 新 PID 19168 已于 17:52:29 启动、尚未完成下一轮时，state 仍只能反映上一次完成轮，进一步说明 state 不是实时相位。

## 7. 不确定性、证据缺口与限制

1. **OOM 归因的微观证据缺口**：没有 `.heapsnapshot` / 精确 retainer，无法指出最后 256MB 分配属于哪个对象；只能确认直接机制、缓存全量加载与规模/时间的强关联（报告自述“高可信，最后分配未证”）。本报告沿用该边界，不把缓存占比说成逐字节证明。
2. **熔断/资源 guard/timeout 未真实触发**：生产 5 轮、验证 5 轮均未触发；验收报告明确标为 PARTIAL。代码审阅确认路径存在，但不能写成已通过故障演练。
3. **长期稳定性未证**：正式生产稳定窗口只有约 1.42h/5 chunks（加验证窗口总计约 3h 以内，不是连续多天）；`progress-halfhourly-trend.v1.csv` 在 23:30→16:44 有长空档；72h reporter 退出、跨天磁盘增长、memory 缓慢爬升、provider 长时波动都未验证。
4. **新旧代码/状态在采样中变化**：17:49–17:52 外部并发改动使代码、supervisor PID、active-chunk、pause 文件与报告在分钟级变化；本报告无法承诺 17:53 之后状态，且新滚动版首跑只观察到 0 启动/被 pause 修复，不能据此判定其最终质量或定位全部 bug。
5. **报告观察器的“只读”语义有争议**：`production_report.py` 自己用 ro SQL，但 `try_orchestrator_status()` 及 `show_supervisor_status.ps1` 触发 RW `ProductionScheduler` 构造/migrate/PRAGMA；未观察到 status 修改任务行，但在严格只读/审计隔离测试下应视为写连接；没有做 sqlite authorizer/事务日志级验证。
6. **模型限流/吞吐归因未定**：正式窗口无 429/重试，但输出 tok/s 下降 22.6%、输出增长；缺少 TTFT/服务端排队/请求状态码/reasoning token 明细，无法确定 provider 时段 vs Headless profile vs 任务结构；Token 审计的 reasoning/工具/文本拆分为字符占比估算，非供应商真实拆分且无定价。
7. **新旧 profile 等价性未证**：Headless 未加载 Desktop 专属提示/MCP/工具段落，未做同批题盲 A/B；`humanApproved=0`、`uncalibrated`、开放语义评分/心理测量未完成；这些不影响 Supervisor 机制结论，但限制“生产能力整体验收”的外推。
8. **平台/部署范围**：只在 Windows + 32GB 物理内存 + Electron 44.11.5/DSH 2.0.29-next 验证；`msvcrt/WMI/taskkill/GlobalMemoryStatusEx` 非跨平台；原 Desktop home 的 1.34GB 旧缓存 live cutover 未执行（仅副本验证）。
9. **隐私/证据边界**：本报告未读取或复制 `.credentials.yaml`、token/key、会话消息正文；只读脚本与汇总 JSON。报告中的任务/块指标是聚合值；任何后续 APR hook 若要解析 session 日志，应只保留用量/健康聚合并显式脱敏。

## 8. 证据清单（可按路径复核）

### 8.1 关键代码（本报告引用行号均为采样时可读文件；改后行号以当前文件为准）

- [supervisor.py](D:/NETEM_DSH_Stability/scripts/supervisor.py)：1–12（职责/不直接改质量规则）、20–43（固定路径/建目录）、50–59（原子 JSON/事件追加）、72–113（OS/进程树内存）、116–174（缓存/session/DB ro 统计）、176–209（环境/orchestrator 子进程）、220–247（缓存归档/孤立租约）、313–363（状态/锁/pause）、365–604（单轮生命周期/采样/guard/timeout/post/problems）、606–656（主循环/退避/熔断/退出）。
- [host_probe.cjs](D:/NETEM_DSH_Stability/scripts/host_probe.cjs)：1–30（宿主匹配、3s V8/内存采样、45s 强制 GC、exit 采样）。
- [drive.mjs](D:/桌面/考研英语/scripts/lib/drive.mjs)：17:49 新滚动版 1–10（ACTIVE/DRAINING 设计注释）、41–69（drive.lock）、71–85（pause/readChunkInfo）、96–108（orchestrator/pause 子命令）、171–195（phase 初始与 budget 配置）、247–295（完成检测/滚动统计）、311–385（ACTIVE→DRAINING 状态转移/增量 advance/摄取）、387–469（按占用补位与 launch）、470–498（采样/返回 continueNeeded/release lock）；旧版行为采用验收报告与吞吐量报告记载（旧 hash 与验收一致）。
- [v3-orchestrator.mjs](D:/桌面/考研英语/scripts/v3-orchestrator.mjs)：66–85（getMainId/Scheduler 构造）、1099–1127（running/rebuild）、1162–1205（status/checkpoint）、1219（recover）、1246–1264（salvage）。
- [scheduler.ts](D:/桌面/考研英语/packages/production/src/scheduler.ts)：64–77（RW 打开/WAL/migrate）、398–424（过期租约 recover）、467–518（claim 前 recover/并发/租约）。
- 启动/观测脚本：[run_supervisor_worker.ps1](D:/NETEM_DSH_Stability/scripts/run_supervisor_worker.ps1) 1–13；[start_supervisor_detached.ps1](D:/NETEM_DSH_Stability/scripts/start_supervisor_detached.ps1) 1–16；[pause_production.ps1](D:/NETEM_DSH_Stability/scripts/pause_production.ps1) 1–8；[start_reporter_detached.ps1](D:/NETEM_DSH_Stability/scripts/start_reporter_detached.ps1) 1–14；[show_supervisor_status.ps1](D:/NETEM_DSH_Stability/scripts/show_supervisor_status.ps1) 1–10；[production_report.py](D:/NETEM_DSH_Stability/scripts/production_report.py) 1–33、241–362、365–435、461–607、1111–1182。
- 一次性审计：[cache_baseline_stats.py](D:/NETEM_DSH_Stability/scripts/cache_baseline_stats.py) 1–8；[audit_stale_running.py](D:/NETEM_DSH_Stability/scripts/audit_stale_running.py) 1–14；[validation_stats.py](D:/NETEM_DSH_Stability/scripts/validation_stats.py) 1–47。

### 8.2 报告与运行记录

- 根因：[NETEM_DSH持续生产崩溃根因调查报告.md](D:/桌面/考研英语/NETEM_DSH持续生产崩溃根因调查报告.md)，关键行 11–47、194–278、311–365、417–500。
- 修复与验收：[NETEM_DSH长期运行稳定性修复与生产恢复验收报告.md](D:/桌面/考研英语/NETEM_DSH长期运行稳定性修复与生产恢复验收报告.md)，关键行 10–19、42–118、152–246、247–318。
- 吞吐量与性能退化：[NETEM_Headless生产吞吐量与性能退化专项审计报告.md](D:/桌面/考研英语/NETEM_Headless生产吞吐量与性能退化专项审计报告.md)，关键行 9–34、66–177、216–300。
- 自动持续生产报告：[NETEM_Headless正式持续生产运行报告.md](D:/桌面/考研英语/NETEM_Headless正式持续生产运行报告.md)，关键行 3–17、123–207、210–265（解析时间 17:51:43 版本；采样期间内容随报告刷新变化）。
- Token 审计：[NETEM_Token实际用途专项审计报告.md](D:/桌面/考研英语/NETEM_Token实际用途专项审计报告.md)，关键行 10–42、183–234。
- 其他数据/决策：[v3-decisions.json](D:/桌面/考研英语/reports/v3-decisions.json) 1–54（保留 v4 控制面、E4 全量预检等边界）；[v3-execution-checkpoint.v1.md](D:/桌面/考研英语/reports/v3-execution-checkpoint.v1.md) 1–11；[progress-halfhourly-trend.v1.csv](D:/桌面/考研英语/reports/progress-halfhourly-trend.v1.csv) 1–20（含 23:30→16:44 长空档）；[resource-usage-v4-session.v1.json](D:/桌面/考研英语/reports/resource-usage-v4-session.v1.json) 1–99、207–214（旧会话语义/Token/执行消耗不代表本报告新窗口）。
- 运行证据：[events.jsonl](D:/NETEM_DSH_Stability/logs/supervisor/events.jsonl) 69 行（采样时；6 次 supervisor_start、10 次 chunk_starting/chunk_finished、31 个 post_step、1 个历史 pause_set、1 个 blocked_by_pause）、[supervisor_state.json](D:/NETEM_DSH_Stability/state/supervisor_state.json) 3–4、590–595（动态）、[production_reporter_state.json](D:/NETEM_DSH_Stability/state/production_reporter_state.json) 1–28（17:52:43 版本）、[production_report_snapshot.json](D:/NETEM_DSH_Stability/metrics/production_report_snapshot.json) 2–16、47–81、373–386（17:46:06 版本）、[production_series.jsonl](D:/NETEM_DSH_Stability/metrics/production_series.jsonl) 最新 85 行（17:49:19 版本）、[reporter.log](D:/NETEM_DSH_Stability/logs/reporter/reporter.log) 1–12。
- 各正式分块运行摘要：[metrics/runs](D:/NETEM_DSH_Stability/metrics/runs) 下 `20261223T161642-production-1.json` 至 `20261223T173407-production-5.json`；新滚动试跑 `20261223T175126-production-1.json`；采样末曾在运行的新块 `20261223T175230-production-1` 的 rolling 状态文件位于 `D:/桌面/考研英语/var/v3-tasks/rolling/`（仅元数据，采样末仍在变化）。

### 8.3 复核方法与环境

- 所有 JSON/CSV 只读解析，进程/文件时间来自 PowerShell 只读查询；未运行 `show_supervisor_status.ps1`（因其会调用 `node status` 构造 RW scheduler），改用只读文件/进程元数据。
- 生产运行摘要按 `metrics/runs/*production-*.json` 的 `started_at/ended_at/elapsed_sec/status/exit_code/problems/peak/post/db_after/cache_archived_after` 字段复算；峰值/耗时日期按 UTC 原值引用，显示为 +08 时明确换算。
- 官方正式报告中的百分比/速率仅引用为报告结果；未做独立 SQLite 全库完整性检查或重算全部 Token，以避免额外读取私人会话内容和影响生产 I/O。
