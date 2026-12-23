# 测试与工程验证报告

## 1. 验证口径

本报告严格区分：
- **Mock 测试**：MockBackend 同进程执行确定性应用/Mock 生产者；可重复、无模型消耗；不能证明真实模型服务质量或长期产能。
- **真实进程测试**：真实 Python 子进程 Worker、真实 Host 子进程、真实 Supervisor 子进程、真实 OS 文件锁/进程树/超时终止、数据库锁/备份恢复。
- **真实 AI 后端测试**：DSHHeadlessBackend 的契约测试使用 fake CLI（模拟真实 CLI JSONL/manifest 协议）；另有一次真实已安装 DSH headless CLI 的隔离探测（scripts/live_dsh_probe.py），验证 CLI 启动/session 捕获/MISSING_CREDENTIAL 诚实失败。**没有成功完成真实模型推理或真实模型长期运行测试**，因为未将任何生产/个人凭据复制到隔离 home。

最终全套测试命令与结果（2026-12-23，D:/APR）：

~~~powershell
python -m unittest discover -s tests -t . -v
~~~

输出保存在 evidence/test-results-full.txt：**Ran 46 tests in 57.663s — OK**（客户端墙钟约 58.1s）。所有 46 个测试在最终代码上通过；此前中间运行中发现的 2 个产品缺陷（陈旧 attempt_no 导致重试退避使用错误指数；已提交旧版本用新提交键重放未先校验 current head）已修复并由测试覆盖。另有若干测试时序断言修正（采样峰值 vs 状态峰值，见下）。

## 2. 测试矩阵与实际覆盖

| 测试文件 | 数量 | 类型 | 覆盖 |
|---|---:|---|---|
| tests/test_core_store.py | 9 | 单元/SQLite | DAG 领取与非法状态迁移、幂等规划与冲突/环/缺失依赖、租约过期与 fencing（token/attempt/过期）、租约耗尽、幂等摄取与审核绑定（nonce 语义在运行时/后端测试）、自审/非输入审核拒绝、digest 错配拒绝、质量门、当前 head 提交与旧版本拒绝、不可变触发器、基础版本并发冲突、CAS 路径逃逸/空文件/去重/篡改检测、预算与不可观测用量 fail-closed |
| tests/test_scheduler.py | 6 | 单元/确定性策略 | 优先级+等待老化防饥饿、角色容量共享、角色 WIP 与依赖传播、max_pending、上游 guard（审核积压≥阈值停止生成，排空后恢复）、失败依赖阻塞报告 |
| tests/test_runtime.py | 9 | Mock + 真实进程 | 滚动补位早于批尾；transient/rate_limited 重试与退避；永久/validator 失败不重试且阻断下游；真实进程 Worker 崩溃重试耗尽；并发产物 base 冲突；Process 子进程最小环境/独立 cwd/Secret 不继承；超时终止 worker 及孙进程树；DB 写锁短暂不可用下延迟摄取最终成功；真实 Host 在 worker 完成但未摄取时崩溃（exit77）→租约到期采纳 outbox，attempts 仍=1、版本=1、再次运行不重复 |
| tests/test_backends.py | 6 | 后端契约（fake CLI） | 能力声明；manifest nonce/身份/usage 校验；DSH fake CLI 成功与环境隔离 + Agent 自报 token 被忽略为 unavailable；wrong nonce 与无输出拒绝；stdin prompt；DSH 维护归档缓存且拒绝嵌套 archive_dir |
| tests/test_supervisor.py | 7 | 真实 Supervisor/Host 进程 | 单控制器锁（第二 Supervisor/前台 Host 均 exit4）；stop 优雅排空且不遗留 abandoned；多真实 Host epoch、epoch_limit 触发 drain、每轮后 MAINTENANCE 钩子（无 Host 时）；Supervisor 重启续跑无重复成果；memory_guard（Process Worker 分配 180MB 触发）安全完成活动任务；disk_guard 启动前暂停且不领取；连续失败 2 次熔断并写 pause；全局 pause 门阻止领取、resume 后完成 |
| tests/test_examples.py | 3 | 端到端示例 | 三个应用（A Mock、B 真实 Process、C Mock）完整质量流/修订/复审/提交/完整性 |
| tests/test_cli_and_report.py | 4 | CLI/只读/恢复 | init/submit 幂等/run/status/report/events/verify；只读观测不改 DB/WAL sha 与 mtime；SQLite online backup 删除活库后恢复继续运行及 CAS 篡改检测；未初始化 status 不创建 DB |
| tests/test_observability.py | 1 | 观测契约 | 配置上限5、DB running 2、实际 active 2、in-flight model calls 2 四口径独立；RunControl 信号与能力声明 |
| tests/test_simulation.py | 1 | 加速仿真（Mock） | 40 项/120 任务/三角色 DAG/9 次瞬时失败重试/80 审核/40 提交；峰值/采样/Token 来源/关键路径/完整性 |
| **合计** | **46** | | 全部通过 |

## 3. 三个应用示例最终证据

均以最终配置在独立 runs/ 目录重新运行并生成 evidence/*-demo-report.json、status、verify、events：

| 指标 | A 知识库 kb-demo | B 代码维护 code-demo | C 研究报告 research-demo |
|---|---:|---:|---:|
| 执行后端 | Mock | Process（每 attempt 新进程） | Mock |
| 任务成功/总数 | 10/10 | 7/7 | 14/14 |
| 成果版本数 | 5 | 6 | 8 |
| 审核数（gate/verdict） | 5：independent_review pass4/revise1 | 2：tests_passed pass1；independent_review pass1 | 6：evidence_verified pass4；independent_review pass1/revise1 |
| 最终提交（有效成果） | 4 | 1 | 1 |
| 返工任务/返工率 | 1 / 0.10 | 0 | 1 / 0.0714 |
| 估算 Token（Mock，非真实） | 1710；每有效成果 427.5 | 905；每有效成果 905 | 2800；每有效成果 2800 |
| 配置上限/DB running 峰值/实际 active 状态峰值 | 4 / 2 / 1 | 4 / 2 / 2 | 4 / 1 / 1 |
| 最大等待摄取（采样最大值/状态峰值） | 2 / 2 | 0 / 1 | 2 / 3 |
| 执行中位 ms / 摄取中位 ms | 5 / 45 | 176 / 37 | 6 / 38 |
| 工作流墙钟 ms（首任务创建→末任务更新） | 488 | 1736 | 1157 |
| verify ok | true | true | true |

说明：
- A：osmosis 首稿故意错选，独立审核记录 revise 并绑定 v1；生成修订 v2，新审核 pass 并绑定 v2；旧 v1 从未提交；另 3 个概念首审通过提交。
- B：patch 只允许修改合成 calculator.py 的 add() 一行；verifier 在隔离 repo_copy 中真实运行 python -m unittest，returncode=0；tests_passed 与 reviewer 的 independent_review 均指向同一 patch version digest；未修改任何真实仓库。
- C：4 来源逐字摘录通过 evidence_verified（criteria research-evidence/v1）；v1 汇总漏引 maintenance，独立审核 revise；v2 补全 4 来源+limitations，复审 pass 并提交。
- Mock 示例中 active 峰值低于 configured 上限，是因为确定性 handler 在数毫秒内完成，主要耗时在持久摄取/fsync；DB running 与等待摄取给出不同视角，详见下节。

## 4. 加速仿真实际数据（evidence/simulation-*）

工作负载：tests/simulation_app.py，40 项题目，每项 generate → check → review（三角色）；共 120 任务 + 9 个首次瞬时失败（6 transient、3 rate_limited）产生 129 次 attempt；90 条独立/程序审核全 pass；40 个有效提交。Mock 确定性延时 4-24ms（非真实模型）。

| 指标 | 实测（最终仿真） |
|---|---|
| 状态 | 120 succeeded / 0 failed |
| 有效提交 / 版本 / 审核 / 事件 | 40 / 40 / 80 / 814 |
| 运行状态（runtime summary wall_ms） | 11521ms（workflow 观测墙钟 10828ms） |
| configured max_running | 8 |
| max DB running（采样） | 8 |
| 实际 active workers 峰值（状态迁移观测 / 采样最大） | 4 / 3 |
| awaiting_ingest 峰值（状态迁移观测 / 采样最大） | 8 / 8 |
| in-flight model calls | 不可观测（Mock 后端无真实模型信号；未伪造） |
| attempt 执行耗时 n/avg/p95/max ms | 129 / 15.3 / 43 / 50 |
| 结果摄取延迟 n/avg/p50/p95/max ms | 129 / 414.8 / 400 / 667 / 699 |
| 队列等待估计 p50/p95/max ms | 173 / 4259 / 7776 |
| 已释放槽位补位延迟 n/avg/p50/p95 ms | 19 / 9.2 / 9 / 24 |
| 关键路径（执行时长叠加） | sim:gen:017 → sim:check:017:v1 → sim:review:017:v1；70ms |
| 估算 Token（Mock） | input 3072 / output 1956 / total 5028；每有效提交 125.7 |
| 每有效提交 worker 秒（usage wall 合计/40） | 1.3853s |
| 回报 Token | rows=0，total=null；每有效提交 null（未混淆估算） |
| verify | ok=true |

**重要发现（真实瓶颈）：** 状态迁移峰值显示最多 4 个 Worker 真正在执行，而 DB running 达 8；结果摄取 p50 400ms，主要是每任务 outbox 原子写(fsync) + CAS 原子写(fsync) + SQLite synchronous=FULL 事务(fsync) 在 Windows 上的累计成本。Worker 执行很快，因此等待摄取成为瓶颈。当前实现优先持久性，吞吐约 10.4 任务/秒（120/11.5s）；这证明「DB running ≠ 实际 active」并把优化目标定位到批量摄取/组提交，而非盲目增加并发。对真实 AI 任务（执行以秒/分钟计）当前开销占比小，但对快速微任务不是最优。

## 5. 真实 DSH CLI 有限探测

evidence/dsh-live-probe.json（2026-12-23）：
- 命令：python scripts/live_dsh_probe.py（APR_RUN_LIVE_DSH=1），使用 DSHHeadlessBackend + 已安装 DSH 可执行文件/profile=headless/permission_mode=workspace-write/approval_policy=never；runtime_home/dsh_home 为全新临时目录；未读取/复制生产稳定性工作区或用户凭据。
- 结果：task_status=failed；error_code=MISSING_CREDENTIAL；error_class=permanent；attempts=1；CLI exit code=1；session_id_captured=真实 session；credential_missing=true；usage source=unavailable；未创建成果版本。
- 结论：真实 CLI 启动、JSONL 会话/错误解析、环境隔离与失败归类工作；**真实模型推理成功未验证**。若要完成，需部署方为隔离 home 配置合法模型凭据，再运行一个小任务并检查 result.json/usage（不得复制生产凭据）。

## 6. 明确未覆盖/不能由本报告证明的事项

- 真实模型服务质量、语义独立性、模型限流真实触发率、真实 Token 成本与长周期（数小时/数天）稳定性。
- 多机/多控制者 HA、网络分区、分布式锁、跨机共享 CAS。
- OS 级恶意代码沙箱逃逸；ProcessBackend 与 Host 同用户权限。
- 所有领域可能的 validator/质量策略正确性；框架只保证协议与绑定，业务规则由 Application 负责。
- 内存 guard 真实临界场景：测试用 180MB 小阈值触发；未在数百 MB/GB 真实 DSH 宿主上做长时间 RSS 阈值调优。
- Supervisor 强杀后的遗留 Host 并行缺陷（见 storage-recovery.md 与 known-issues）。
- 性能结论仅针对本机、本配置、Mock 加速仿真；不是生产容量承诺。

## 7. 证据索引

| 路径 | 内容 |
|---|---|
| evidence/test-results-full.txt | 46 测试通过完整输出（57.663s） |
| evidence/simulation-report.json / simulation-summary.json / simulation-verify.json / simulation-events.jsonl | 仿真指标/摘要/完整性/事件 |
| evidence/kb-demo-report.json/.md、code-demo-report.json/.md、research-demo-report.json/.md 及各自 run/status/verify/events | 三示例最终证据 |
| evidence/dsh-live-probe.json | 真实 DSH CLI 有限探测失败记录 |
| evidence/netem-readonly-baseline.json | 开始前受保护源码哈希基线（过程未写入保护目录，之后复核见最终报告） |
| research/*.md / production-db-evidence.v1.json | 只读 NETEM/DSH/成熟系统/生产数据库审计证据 |
