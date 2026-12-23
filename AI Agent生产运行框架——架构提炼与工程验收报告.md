# AI Agent 生产运行框架——架构提炼与工程验收报告

**项目：** Agent Production Runtime（APR，临时工程名）
**版本：** v0.1.0 · 2026-12-23
**独立工作区：** D:/APR
**研究来源：** D:/桌面/考研英语 与 D:/NETEM_DSH_Stability（只读）；公开成熟系统官方资料
**验收结论：** 可运行、可恢复、可测试、可接入应用适配器与进程后端的单机最小可用框架已交付；具备初步的跨业务复用证据；**尚未完成成功真实模型推理与长期生产验证，不构成生产成熟度或分布式 HA 声明**。

---

## 0. 执行摘要

本次工作从 NETEM v4 确定性生产控制面、E4 语义质量流水线以及 DSH 有界分块 Supervisor 的真实源码与运行证据出发，独立设计并用 Python 从零实现了 APR。核心交付：

- 25 个核心 Python 文件（约 6,940 行），独立包 src/apr，可安装 CLI：init / submit / run / supervise / pause / resume / stop / status / report / events / verify。
- 持久化控制面：SQLite WAL 任务、尝试、租约、DAG、动态 planner、不可变 CAS 成果版本、精确版本审核绑定、质量门提交、预算、用量、事件、可观测采样。
- 有界运行时：每 attempt 的 Worker/Monitor 线程、真实子进程后端、租约 fencing、durable outbox 崩溃恢复、滚动补位、上游背压、独立 telemetry 采样。
- 外部 Supervisor：单控制器 OS 锁、有界 Host 轮换、ACTIVE/DRAINING/MAINTENANCE、RSS/磁盘/心跳 guard、安全排空、连续失败熔断、无 Host 时维护钩子。
- 三个不改核心的跨业务示例（知识库题目、隔离代码补丁、研究报告），46 个自动化测试全部通过，120 任务加速仿真，以及一次真实 DSH headless CLI 隔离探测。
- 四份只读考古/对照/数据库证据与完整文档、许可证清单、证据包。

**必须保留的边界：**
1. 未修改、暂停、重启 NETEM 正式生产；未向受保护目录写入；未连接生产库写；未复制任何生产凭据/题目/提示词/配置。基线 26 个受保护文件中 24 个哈希完全未变，另外 2 个（D:/NETEM_DSH_Stability/scripts/supervisor.py 与 production_report.py）在 2026-12-23 17:50 (+08) 被外部并发生产部署修改，早于研究采样已记录，不是 APR 操作。
2. 所有 Mock/加速仿真不等于真实模型能力；真实 DSH CLI 探测仅证明 CLI 启动、会话事件、隔离与失败归类，因没有为隔离 home 配置凭据而以 MISSING_CREDENTIAL 失败，**没有成功真实模型调用**。
3. 本版是研究原型 / 可运行 MVP，不是成熟商业基础设施或多机持久执行平台。

---

## 1. 从 NETEM 实际提炼出的通用技术

研究不是只读报告摘要，而是核对了真实源码、测试、既有审计以及独立复制的生产数据库快照（T1 17:47:46、T2 17:49:35 +08）。详细证据见 research/netem-control-plane.md、research/dsh-stability.md、research/production-db-evidence.md；研究期间生产仍在变化，状态均带时间戳。

### 1.1 已实现并经真实生产验证（旧/现有系统）

| 能力 | 源码/运行证据 | 对 APR 的提炼 |
|---|---|---|
| SQLite 任务/尝试/依赖/租约/成果声明/预算/usage 模型 | packages/production/src/scheduler.ts；production.test.ts；v3-control.sqlite 约 2709 任务/2739 attempts/4342 artifacts（T1） | 任务与 attempt 分离、canonical input_hash、幂等 dedup_key、provider/estimated/unobservable 分栏、原子文件发布；APR 重新实现并强化事务 fencing/幂等/当前版本约束 |
| 程序验证驱动的动态质量推进 | v3-orchestrator.mjs generate→preflight/blind→audit→repair→re-audit→bind；revision-workflow.mjs | 「主 Agent 不逐项调度、程序决定状态推进」；APR 泛化为 Application.plan + TaskProposal/DAG + 质量门，不复制业务阶段 |
| 内容冻结、盲解与审核哈希绑定 | build/validateFullVerdict/bindAudit；修订仅复审改动项并保留旧历史；DB 4342 artifact 摘要全部合法 64hex，2709/2709 input_hash 与 2465/2465 result_hash 可复算 | 不可变 artifact_version + 审核绑定精确版本/digest/criteria/角色 + 新版本不继承旧 pass；APR 禁止自审并在事务内落库，修订继承策略交由 Application 显式实现 |
| 外部有界 Supervisor / 单实例锁 / 边界暂停 / 熔断代码 | D:/NETEM_DSH_Stability/scripts/supervisor.py；5 个正式 production 分块 exit0、自动接续 4 次、窗口约 1.42h、峰值根 WS 约 500MB、144 子会话；窗口内无失败/重试/重复成功 | 有界 Host 轮换、单控制器锁、安全 drain、资源 guard、连续失败熔断、维护与持久日志分离；APR 独立重写，并在测试中真实触发 guard/熔断/重启（原系统这些 guard 在正式窗口未触发） |
| 真实并发≠DB running 的审计事实 | 吞吐量审计观测 DB running 平均 19.56 而实际子 Agent 7.71；尾部等待 12-19 分钟；历史库租约陈旧/重复记录（正式启动后窗口 144 条全部正常） | APR 只把 DB running 当一种视角；增加实际 active Worker、等待摄取、observed peaks、in-flight model calls 可观测接口与上游审核积压 guard |

### 1.2 已实现但未充分验证 / 开发中 / 仅提出

- **程序化批处理 worker / 动态分批 / 分层路由 / 增量单位缓存**：源码与部分单测存在；真实主队列 worker 只接通 profile-audit，历史报告发现 AI_NOT_CONFIGURED；v3 真实循环未调用动态分批/分层路由/增量缓存。APR 不把未验证优化写成已交付能力。
- **预算硬限制**：原 v3 init 调用 setBudget('v3', {})，DB budget 上限全 NULL、估算 token 0，仅事后 usage 账本。APR 把预算收紧为领取前投影 + Token 来源诚实性 + 不可观测 fail-closed，并记录失败尝试已消耗用量，但仍是领取前近似，单次模型调用可能超余量。
- **滚动槽补位 / 动态平衡**：旧 drive.mjs 是外循环按 DB taskCounts 调 plan、批次领取最多 20、wait-all，槽级滚动只在吞吐审计中作为 P0 建议，研究快照时未实现；17:50 左右外部正在部署滚动修复，尚不能算已验证产能。**APR 将其作为新增核心实现**：每结果摄取后立即补位，事件驱动等待，不等待批尾；上游 guard 在下游 ready pending 积压≥阈值时暂停生成角色。
- **Supervisor 资源 guard / 超时 / 熔断**：旧代码存在，但正式 5 轮与稳定性窗口未真实触发，且旧版无显式 ACTIVE/DRAINING 状态机、无 CPU 采样、guard 只看根进程 WS+V8 heap；生产 5 轮只约 1.42h，不能证明多日稳定。APR 显式实现并在测试中真实触发 memory/disk guard、熔断、重启与 drain。
- **只读观测器**：production_report.py 的 SQL 使用 mode=ro，但刷新报告调用 orchestrator status，间接通过 ProductionScheduler 读写打开 DB/PRAGMA/DDL；不是严格零写。APR 的 ReadOnlyDB 复制 DB+WAL/journal 到私有目录后用只读连接，测试证明源 DB/WAL 的 sha256 与 mtime 不变。

### 1.3 仅属于 NETEM、未进入 APR 核心

5500 词表与词义档案、L1-L6 构念与掌握度规则、考研英语真题研究、题库 schema/干扰项/开放评分规则、E4 具体实验参数、阅读映射逐字审核、词汇领域提示词、var/full-* 与 v3-supp-* 布局、DSH active-chunk/runtime-home 协议、session_projcache 路径、Windows WMI 启动脚本。APR 只保留通用管道与接口；DSH 缓存路径只作为 DSHHeadlessBackend 的配置式 maintenance 输入。

---

## 2. 通用框架与业务适配的三层划分

~~~mermaid
flowchart TB
  A["A 通用生产运行时（APR核心，无业务字段）<br/>Task/TaskAttempt/DAG/Lease/Runtime/Scheduler<br/>Artifact CAS/Version/Review/QualityPolicy/Submission<br/>EventLog/Metrics/Supervisor/Backend契约"]
  B["B Agent执行后端适配层<br/>MockBackend / ProcessBackend / DSHHeadlessBackend<br/>未来Codex/Claude/API等，按能力声明适配"]
  C["C 上层应用适配层（业务自有）<br/>examples: KnowledgeBase / CodeRepoOps / ResearchReport<br/>NETEM若接入：定义其词条、E4规则、文件格式与policy"]
  C -->|PlanningContext/HandlerContext/Validator/QualityPolicy| A
  A -->|ExecutionRequest / RunControl / RawExecutionResult| B
~~~

- **A 通用运行时：** 所有对象由真实需求驱动，没有为了概念完整引入微服务/图数据库/插件市场。TaskProposal + Task + Attempt + DAG + 动态 planner 已能表达预定义 DAG 和动态修订/补充/解锁/结束分支。
- **B 后端适配：** Mock（同进程）、Process（每次 attempt 新 Python 进程）、DSHHeadless（外部 CLI）。不同后端能力差异通过 capabilities() 显式声明（fresh_process/reports_usage/cancellable/structured_output/maintenance_hook/tracks_inflight_model_calls），不宣称可等价替换。Codex/Claude/OpenAI/DeepSeek API 仅完成文献调研与未来接口预留，**未在本版实现或验证**。
- **C 应用适配：** 三个示例只实现 Application 子类与配置，不改调度器、Store、Supervisor 的一行代码。NETEM 若作为未来应用适配，应只写 Application（定义其任务类型、E4闸门、特定validator、计划器）与配置；APR 核心不内置任何词汇/题库逻辑。

---

## 3. 核心架构、模块与关键接口

完整架构图、状态图与模块依赖见 docs/architecture.md。核心模块与依赖方向：

~~~text
model/errors/util/locking/proc
        ↓
config → application (业务基类) ← model
        ↓
store ←→ quality      artifacts      (SQLite事务/租约/绑定) (CAS/路径/完整性)
        ↓                  ↓
context (PlanningContext / HandlerContext / ValidationContext) → application实现
        ↓
backends: base / manifest / mock / process / dsh_headless / worker_process
        ↓
runtime (规划→领取→Worker/Monitor→校验摄取→补位→outbox恢复→采样)
        ↓
host → supervisor (锁/有界Host/drain/资源guard/维护/熔断)
        ↓
metrics → cli         (私有快照只读报告 / 完整性 / 事件导出)
~~~

### 3.1 核心接口与契约

- **Application：** plan(ctx) 确定性提出幂等任务/提交；policy_for(artifact_version) 返回 QualityPolicy；execute(ctx) 在 Worker 上下文做语义/确定性工作；validate(ctx, task, result, staged) 做摄取前程序校验；可选 build_prompt/maintenance。
- **PlanningContext：** propose_task、request_submission、get_task/list_tasks、head/version/versions、reviews/latest_review、submission_for_version/submissions。
- **HandlerContext：** read_input_*、write_artifact(..., base_version_id=...)、add_review(input_name, gate, verdict, criteria_version, findings)、set_result、set_usage、sleep/check_cancelled、fail。
- **Store：** apply_plan（原子入队/WIP/依赖/环）、claim_next（确定性选择/租约）、heartbeat、fail_attempt、complete_attempt（fencing 事务/版本/reviews/usage）、recover/abandon/list_expired、try_submit（当前head+质量门）、budget/usage/event/sample 查询。
- **Backend：** capabilities() / execute(ExecutionRequest, app, RunControl) / maintenance(ctx)。
- **Supervisor/Host：** Host epoch（Runtime）与外部生命周期解耦；Host 心跳/信号；Supervisor 写 drain、监控树 RSS/磁盘/心跳、维护、熔断。

### 3.2 任务执行生命周期（真实实现）

~~~mermaid
sequenceDiagram
  participant P as Application.plan
  participant S as Store
  participant R as Runtime
  participant W as Worker/Backend
  participant V as Validator+CAS
  participant DB as SQLite
  P->>S: apply_plan（事务：tasks/deps/input_artifacts/事件）
  R->>S: claim_next（事务：恢复过期→过滤→排优→running+attempt+lease）
  R->>W: 独立workspace/inputs/request.json + nonce
  W-->>R: 先原子写result.json(outbox)，再结束
  R->>V: 校验nonce/结构；复制到CAS并重算sha256；Application.validate
  R->>DB: BEGIN IMMEDIATE；再次fencing/lease/current head/base → 写versions/reviews/usage/succeeded/events；COMMIT
  R->>S: 下一次claim立即补位；必要时恢复过期outbox
~~~

关键正确性属性：
- **事务内 fencing：** 完成/失败事务中校验 task.status=running、current_attempt_id、token_hash、lease_expires_at>now；旧 Worker 无法覆盖新 attempt。
- **幂等提交：** 同一 attempt 再提交返回幂等；CAS 摘要幂等；artifact_versions (attempt_id,logical_key) 唯一、head base 乐观并发、submission key/version 唯一。
- **精确审核绑定：** 审核只能指向任务输入版本；复合外键要求 review.digest=version.digest；不可变触发器防改；新版本不继承旧 pass；提交校验当前 head 与每个 gate 最新结论、criteria_version、reviewer_role/task 独立。
- **durable outbox 恢复：** Host 在 worker 完成但未提交时崩溃，租约到期后新 Host 用 nonce hash 验证 result.json、再走同样校验/CAS/事务；测试中 attempts 保持 1、版本 1、recovered_from_outbox=1，无重复执行。
- **滚动补位与背压：** 每轮先摄取已完成结果再补位；max_running/role_limits/role_wip_limits/max_pending/upstream_guards；测试验证尾部长任务仍运行时 C/D 已补位，以及审核 backlog≥阈值时生成角色被暂缓、排空后恢复。

### 3.3 Supervisor 与可观测性

- Supervisor 持 controller.lock；Host 以有界 epoch 运行；到 host_epoch_seconds、RSS 阈值、磁盘低、停止请求时写 drain；活动 Worker 在 drain_grace 内完成，超时终止进程树；连续失败达到阈值写全局暂停并进入 CIRCUIT_OPEN。
- 维护钩子只在 Host 退出后运行：Application.maintenance、Backend.maintenance、过期工作区清理。DSH 缓存归档是 DSHHeadlessBackend 的配置式钩子，不在核心硬编码。
- 并发四口径：configured_max_running、db_running、active_workers、inflight_model_calls；另有 awaiting_ingest。周期 metrics_samples 与状态迁移 observed_peaks 同时报告（快任务在采样间隔内完成时不会误报 0 或虚高）。Token 分 reported/estimated/unavailable；effective_outputs=submissions；返工、重试、队等待、执行、摄取延迟、补位延迟、关键路径、每有效成果 token/worker秒均有明确口径。

---

## 4. 成熟项目对照、技术选型与许可

研究入口（官方文档/仓库，2026-12-23 核查，完整链接与逐条证据见 research/mature-frameworks.md）：

| 系统 | 许可 | 关键事实 | 对 APR 的结论 |
|---|---|---|---|
| Temporal | MIT | 事件历史/重放、任务队列、Activity 重试、Continue-As-New；SQLite 仅 dev/test | 多机/HA/长等待/多日工作流的首选外层；不要自研替代 |
| Prefect | Apache-2.0 | Task 缓存/Transaction 是结果记录层去重，非全局原子副作用 | 可借鉴缓存键；不作本版依赖 |
| Dagster | Apache-2.0 | Asset/data version + blocking asset checks，最接近成果质量门 | 可借鉴/集成，非 AI 进程运行时替代 |
| Apache Airflow | Apache-2.0 | 3.3+ Task State Store；成熟 DAG/批处理 | 过重，不用于本地小 runtime；可借鉴 pool/fan-out |
| Celery | BSD-3-Clause | 成熟任务队列；非 durable workflow of record | v0.1 不需要 broker；未来多机队列可选 |
| Ray | Apache-2.0 | Ray Core 强分布式算力；Ray Workflows 2.44 deprecated、已移除 | 可作 GPU/AI 算力底座；不用于持久工作流 |
| LangGraph | MIT | super-step checkpoint/pending writes/HITL；工具副作用 at-least-once | 可借鉴检查点；不等于精确交付物审核/提交契约 |
| Microsoft AutoGen | 代码 MIT / 文档 CC-BY-4.0 | 官方仓库已 Archived，不建议生产 | 不采用 |
| OpenAI Agents SDK | MIT | 轻量 Agent loop/Session/暂停状态；非外层 durable orchestrator | 可作未来 Backend，不作控制面 |
| OpenAI Codex | Apache-2.0 | 开放 coding harness；app-server experimental、MCP server 非生产定位 | 仅未来适配评估；v0.1 不依赖 |
| DeepSeek Harness | MIT | 事件溯源 Session + 工具/审批/子代理；headless CLI 可用；自身有持久性限制 | 已实现 DSHHeadlessBackend 适配与有限真实探测 |

**不能宣称原创的部分：** 持久执行、事件日志/恢复、至少一次重试、幂等键、fan-out、队列/优先级/容量池、人类审批、沙箱、缓存/OOM 治理都已被成熟项目充分实现；APR 是集成/适配这些模式，不是发明这些概念。**可能的有限差异化：** 把精确 digest 级「成果版本—独立审核/程序测试—当前版本提交」契约、跨角色审核产能背压/滚动补位、以及以有效提交为中心的诚实成本/并发可观测性，放进一个无业务耦合、默认本地可运行的最小运行时。其价值需靠更多真实应用与真实模型长期证据证明。

**选型依据：** Python 3.13 + stdlib sqlite3/subprocess/threading + psutil，无 Web/服务端/外部 broker 依赖。原因：现有 NETEM/DSH 稳定性关键控制代码已是 Python（Supervisor/reporter）；Python 标准库足以实现 SQLite 持久事务、进程管理与 CLI，便于快速审计与跨平台；psutil 复用成熟进程树/资源采样而不重造；TypeScript/NPM 需编译/依赖链，Rust 对此 MVP 开发成本不划算。若并发/多机/规模上升，数据库与调度外层应换成熟组件，不在 SQLite 上硬堆分布式协议。

**许可证条件：** 只阅读官方资料/独立实现不触发复制代码的版权许可，但已如实引用来源；MIT/Apache-2.0/BSD-3-Clause/CC-BY-4.0 的要求与云服务/模型 API 独立商业条款见 research/mature-frameworks.md 第 4 节与 THIRD_PARTY_LICENSES.md。当前没有 vendoring 任何上述源码；唯一运行时第三方 psutil 7.2.2 为 BSD-3-Clause（许可全文已附）。

---

## 5. 实际交付代码与文件清单

代码规模（最终源码检查 evidence/final-source-check.json）：src/apr 25 个 Python 文件 6,940 行；tests 15 个文件 2,297 行；examples 4 个文件 1,052 行；docs 11 个 Markdown（本报告额外在根目录）。核心文件：

| 文件 | 职责 |
|---|---|
| src/apr/store.py | 最大模块：SQLite schema/触发器、任务/依赖/attempt、租约与 fencing、结果/成果/审核/提交、预算/usage/event/sample 查询 |
| src/apr/runtime.py | 规划-领取-执行-摄取-补位主循环；Worker/Monitor/Telemetry 线程；超时/取消；outbox/过期恢复 |
| src/apr/artifacts.py | CAS 原子写入/去重/路径限制/工作区物化/清理/完整性 |
| src/apr/quality.py | 精确版本质量门判定（最新审核/criteria/独立角色/任务） |
| src/apr/context.py | PlanningContext / HandlerContext / ValidationContext 与 run_plan_cycle |
| src/apr/application.py | Application 基类与默认 prompt/manifest 说明 |
| src/apr/model.py / errors.py / util.py | 协议数据类/Usage/ValidationOutcome；异常；canonical JSON/hash/时钟/退避/原子写 |
| src/apr/config.py | 默认配置合并、校验、路径解析、应用加载 |
| src/apr/backends/base.py / manifest.py / mock.py / process.py / dsh_headless.py / worker_process.py | 后端能力/控制协议，manifest 严格校验，Mock/Process/DSH 适配器与隔离 worker 入口 |
| src/apr/host.py / supervisor.py / locking.py / proc.py | 有界 Host/信号/心跳；外部 Supervisor/guard/维护/熔断；OS 文件锁；最小环境/进程树/采样 |
| src/apr/metrics.py / cli.py | 私有副本只读 DB、报告/关键路径/完整性；CLI |
| examples/knowledge_base.py / code_repo_ops.py / research_report.py | 三个独立 Application 示例（全部合成数据） |
| tests/ | 46 个 unittest 及应用/夹具/仿真（见 docs/testing.md） |
| scripts/run_simulation.py / live_dsh_probe.py / final_source_check.py | 仿真证据、真实 DSH CLI 有限探测、保护基线复核 |

配置与快速启动：examples/configs/kb_mock.json、code_process.json、research_mock.json；可复制并修改 runtime_dir/application/backends。所有运行状态仅写入 D:/APR/runs 或测试临时目录。

---

## 6. 工程验证、测试数据与真实性能

### 6.1 自动化测试

- 命令：python -m unittest discover -s tests -t . -v；最终结果 **46 tests, 57.663 秒, OK**（evidence/test-results-full.txt）。
- 覆盖矩阵：核心 Store 9、Scheduler 策略 6、Runtime 9、Backends 6、Supervisor 真实进程 7、Examples 3、CLI/只读/DB恢复 4、Observability 1、Simulation 1。
- 类型区分见 docs/testing.md 第 1 节：Mock 测试、真实进程测试、fake CLI 契约测试、真实 DSH CLI 有限探测；未成功真实模型推理。

### 6.2 三个应用示例最终实测（最终代码重新运行）

| 指标 | A 知识库（Mock） | B 代码维护（Process） | C 研究报告（Mock） |
|---|---:|---:|---:|
| 任务成功/总数 | 10/10 | 7/7 | 14/14 |
| 版本 / 审核 / 提交 | 5 / 5（pass4, revise1）/ 4 | 6 / 2（tests pass1, review pass1）/ 1 | 8 / 6（evidence pass4, report revise1+pass1）/ 1 |
| 返工率 | 0.10（osmosis v1→v2） | 0 | 0.0714（report v1→v2） |
| 配置上限 / DB running 峰值 / 实际 active 峰值 | 4 / 2 / 1 | 4 / 2 / 2 | 4 / 1 / 1 |
| 最大等待摄取（采样/状态峰值） | 2 / 2 | 0 / 1 | 2 / 3 |
| 执行中位 / 摄取中位 ms | 5 / 45 | 176 / 37 | 6 / 38 |
| 工作流墙钟 ms | 488 | 1736 | 1157 |
| 估算 Token（Mock，非真实）与每有效提交 | 1710 / 427.5 | 905 / 905 | 2800 / 2800 |
| verify | true | true | true |

三示例共用同一核心与状态模型；B 在真实子进程 Worker 中运行 Python unittest；C 程序验证引用逐字存在于合成来源；A/C 的首次审核 revise 真实阻止旧版本提交并生成修订分支。

### 6.3 120 任务加速仿真（Mock，非真实模型）

- 结果：120/120 succeeded；9 个任务首次瞬时失败（6 transient + 3 rate_limited）重试成功；80 条审核全部 pass；40 个有效提交；814 条事件；verify ok。
- 运行 summary wall 11521ms（workflow 观测 10828ms），约每秒 10.4 任务（Mock 短任务）。
- 配置上限 8；DB running 采样峰值 8；实际 active Worker 状态峰值 4（采样最大 3）；awaiting_ingest 峰值 8；in-flight model calls 未观测（无真实模型调用，未伪造）。
- attempt 执行 n=129, avg 15.3ms, p95 43ms, max 50ms；结果摄取 avg 414.8ms, p50 400ms, p95 667ms, max 699ms；队列等待 p50 173ms, p95 4259ms, max 7776ms；释放槽位后补位 avg 9.2ms, p95 24ms；关键路径 70ms（sim:gen:017→check→review）。
- 估算 Token input 3072 / output 1956 / total 5028；每有效提交 125.7；无 reported 行，每有效提交 reported token=null；每有效提交 worker 时间 1.3853s。
- **瓶颈结论：** DB running 达 8 而实际仅 4 个 Worker 执行；摄取 p50 400ms（outbox fsync + CAS fsync + SQLite synchronous=FULL 事务 fsync）主导吞吐。这验证了「不能用 DB running 代表真实并发」，也表明快速微任务需批量摄取/组提交优化；真实 AI 任务以秒/分钟计时的表现尚未测试。

### 6.4 失败案例与故障注入（均已测试）

- 租约过期旧 Worker：旧 token/attempt 完成、失败、心跳均被拒绝；重领后成功，attempt 历史为 abandoned→succeeded。
- Host 摄取前崩溃：真实进程 exit77；新 Host 租约到期采纳 outbox，attempts 仍 1、版本 1、无重复；再次运行不重复。
- Worker 进程崩溃/被杀/超时：MANIFEST_MISSING 或 TASK_TIMEOUT；重试按策略；真实超时测试验证子进程及其孙进程均被终止。
- 并发基础冲突：两 Worker 同时从同一 base 写同一 key，仅一个提交版本，另一个 ARTIFACT_BASE_CONFLICT 不产生脏版本。
- 永久失败/ValidationOutcome.rejected：不重试、无版本、下游保持 pending 并报告 dependency:failed；失败尝试已消耗的 reported usage 仍入账。
- 临时 DB 写锁：Runtime 在锁期间延迟摄取并在释放后完成，attempts 仍 1。
- Supervisor：memory_guard（Process Worker 分配 180MB 越过 90MB 阈值）安全排空并完成活动任务；disk_guard 启动前暂停且 0 次领取；连续 2 次 Host 失败进入 CIRCUIT_OPEN 并写 supervisor_circuit_breaker；max_epochs 中断后重启续跑无重复版本；stop 保留活动结果并清理未启动任务为 pending。
- 真实 DSH CLI 隔离探测：MISSING_CREDENTIAL → permanent、attempts=1、无成果、usage unavailable、session 已捕获（evidence/dsh-live-probe.json）。
- 修复的真实缺陷（测试驱动）：① claim 返回的 task 快照 attempts 未更新，导致重试退避用错指数；② try_submit 对已提交旧版本先用新 submission_key 命中旧记录、未先校验当前 head；③ 观测器在阻塞提交时无法采样 awaiting_ingest/快速任务采样漏计。均已修复并覆盖测试。

### 6.5 资源与吞吐结论的适用范围

以上数值仅适用本机 Windows 11、Python 3.13.9、SQLite 3.50.4、psutil 7.2.2、Mock/短进程场景；不含真实模型延迟与成本。真实生产最大资源风险（DSH projcache OOM、模型 429、长任务内存膨胀）只做了机制/测试级验证：DSH 缓存维护钩子与 RSS/磁盘/心跳 guard 可用，但尚未在真实 DSH 长时间运行中验证阈值。

---

## 7. 逐项回答验收问题

### 1) 从 NETEM 实际提炼了哪些通用技术？
任务/尝试/依赖/租约模型、canonical hash 与幂等键、原子文件发布、内容冻结/盲解/内容哈希审核绑定、修订复审、程序验证推进闭环、外部有界 Supervisor/暂停门/熔断代码、诚实 Token 分栏与「DB running≠真实并发」的审计认识。由 research/netem-control-plane.md 与 production-db-evidence.md 给出源码/运行证据；APR 重新实现并修复事务外 fencing、旧版本提交、重复 attempt 约束、只读观测副作用等问题。

### 2) 哪些能力已经经过真实生产验证？
NETEM 侧：v3/v4 控制面（SQLite 任务/依赖/生成/盲审/修订/绑定/重建）与 DSH 旧版外部 Supervisor 有界分块在正式窗口真实运行（5 个正式分块约 1.42h、144 子会话，窗口内 144 attempt 一致）；但是资源 guard/超时/熔断在正式窗口未触发，旧滚动补位未上线，real model 仅约 1.42h 不能证明多日稳定。APR 侧：没有真实生产用户/长时间验证；仅 real process 测试与有限 CLI 探测。

### 3) 哪些能力属于本次新增实现？
事务内 token+attempt+lease fencing、durable outbox 采纳（不重执行）、当前 head 唯一提交与 base 冲突、不可变 CAS 成果/审核复合绑定/独立任务审核约束、QualityPolicy 版本化门、通用 Application/Backend 契约、显式 ACTIVE/DRAINING/MAINTENANCE Supervisor 与资源 guard/熔断测试、独立 telemetry 采样与 observed_peaks、没有 SQLite 写入副作用的只读报告器、可配置的跨角色审核积压 guard/滚动补位、三示例与模拟/测试体系。它们多为已有模式的整合工程，不是全新理论。

### 4) 哪些模块可以直接复用？
Store（SQLite schema/事务/租约/成果审核/提交）、Artifacts（CAS/路径校验/完整性）、Runtime（规划/领取/摄取/outbox恢复）、Scheduler 策略（依赖/老化/角色/WIP/guard/预算）、Host/Supervisor（单机进程/资源生命周期）、Metrics/CLI、通用协议与测试工具可在同一单机模型下复用于其他 Python 应用；但需评估 SQLite 单机边界、Windows同步性能与安全边界。v0.1 尚未做包版本化发布或外部项目引用验证。

### 5) 哪些模块需要针对不同后端适配？
执行执行层全部：Mock/Process/DSHHeadless 各自的环境隔离、凭据/权限、结构化输出、usage 可信度、取消/进程树、缓存维护、in-flight 模型调用信号均不同；未来 Codex/Claude/API 需要各自 Backend 实现与能力声明及契约测试，不能把 DSH 的 JSONL/权限模型当通用假设。Supervisor/维护只通过 base 接口与后端的 maintenance 对接。

### 6) 哪些设计只适合 NETEM 而没有进入核心？
词表/词义档案/5500、L1-L6 构念、题库 schema/干扰项/评分/掌握度、考证真题研究、E4 具体审核规则与实验参数、v3 文件布局与具体提示词/阶段脚本、DSH projcache/会话日志 zstd/active-chunk 路径与 Windows WMI 启动细节、原生产业务数据和审计口径。均未进核心；NETEM 只读研究保留在 research。

### 7) 与现有 Agent 框架及工作流系统相比真正差异在哪里？
不宣称在持久执行/重试/日志/检查点/多代理通信上原创——它们分别由 Temporal/LangGraph/DSH/Airflow 等更成熟。APR 的有限差异是工程整合：给本地单机场景一个「精确 digest 的成果版本—独立审核/程序测试—当前版本提交」不可变契约，配合 AI Worker 最小上下文协议、有界 Host 资源监督、审核产能背压/滚动补位，以及以有效提交为北极星的诚实计量。价值在减少自研胶水/容易出错的哈希-审核-提交错配和不可信并发观测，而不是替代成熟工作流引擎。

### 8) 是否存在可以直接采用的成熟替代方案？
是。若需求是多机/高可靠/长等待/事件历史/信号定时，Temporal 是直接首选；若重点是数据资产血缘与阻塞式检查，Dagster 很接近；若重点是 Agent 图/checkpoint/HITL，LangGraph 更成熟；Agent loop 可直接用 DSH/OpenAI Agents SDK/Codex 等。APR 只适合作为本地轻量场景的参考/集成层；未来应与 Temporal/Dagster 集成而不是重写它们。Ray Workflows 已移除，AutoGen 已归档，均不应采用。详见 research/mature-frameworks.md。

### 9) 当前框架解决了哪些真实问题？
（a）主 Agent 不承担机械调度，状态不在会话上下文；（b）任务/尝试租约 fencing 与幂等摄取避免旧 Worker/崩溃重复污染；（c）成果修改后旧审核失效、无效成果不能提交、自审/错配 digest 被拒；（d）有界 Host/Supervisor 可按轮换与资源阈值安全排水，而非单宿主永久膨胀；（e）滚动补位避免整批 wait-all 尾部空转，上游审核背压防止生成压垮审核；（f）用事件/有效产出/Token来源/采样峰值复算生产，避免 DB running 假满与不可观测费用；（g）三个业务域无需改核心即可运行。上述在 Mock/进程/故障注入中验证，真实模型长期生产效果仍待证。

### 10) 当前有哪些明显缺陷？
- 成功真实模型推理与长期验证缺失；DSH usage 不可得导致 token 限额 fail-closed；真实权限/限流/成本未测。
- 单机 SQLite/单控制者，无多机 HA/分布式事务；仅 at-least-once 执行 + 幂等提交，不保证外部副作用 exactly-once。
- 快速微任务摄取/fsync 瓶颈（120任务11.5s，p50摄取400ms），缺批处理/组提交与 orphan CAS GC/事件/样本归档。
- Supervisor 强杀后遗留 Host 可能继续运行，新 Supervisor 可能取锁再启 Host（租约保护成果但资源并行风险）；需外部管理器或修复。
- ProcessBackend/DSH 并非 OS 沙箱；缺 cgroup/Job Object/容器/网络隔离；审核独立性仅角色/任务工程约定。
- 无 schema migration、单任务取消/重试/放弃 CLI、web 监控、RBAC/静态加密；预算仅领取前近似；validator 在主线程同步；DSH 真实 CLI 权限未做有限验证之外的安全审计。
详见 docs/known-issues-roadmap.md。

### 11) 是否真正具备跨业务复用能力？
在本验收范围内有**可复现的初步证据**：知识库题目、代码维护、研究报告三个不同领域用同一核心、仅替换 Application/配置均端到端成功且含审核/修订/提交，核心无业务字段。但尚未用三个真实外部项目/真实模型/长期生产复验，不能宣称广泛生产通用；可说是「架构与示例层面成立、生产层面待证」。

### 12) 是否值得继续作为独立开源项目或基础设施产品开发？
坦率判断：**当前值得作为开源参考工具包/受控试点继续，而不适合立即作为成熟商业基础设施产品或融资叙事。** 理由：通用持久执行已有强替代（Temporal 等），APR 当前是有限差异化的一体化实现；真正值得继续的是「成果精确版本审核/提交契约 + 有效产出/成本度量 + AI Worker 生命周期监督」的组合，在真实模型长跑、更多外部业务和吞吐/安全修复后，可作为 Temporal/Dagster 等之上的轻量协调层或本地生产工具开源。若目标只是多机持久工作流，应直接用 Temporal；若继续 APR，请先过 Phase 0 门禁（修 Supervisor 崩溃边界、真实隔离模型小跑+有限 soak、GC/migration、批处理摄取与安全隔离），再用外部用户和真实模型证据决定独立产品化。详见 docs/known-issues-roadmap.md。

---

## 8. 第三方依赖与来源合规

- 运行时直接依赖：psutil 7.2.2（BSD-3-Clause），用于进程树终止/资源采样；未修改/未 vendoring；许可全文在 THIRD_PARTY_LICENSES.md。
- 宿主/工具：Python 3.13.9、SQLite 3.50.4、setuptools 84.2.1（仅构建）；stdlib 随 Python 发行。
- 研究参考（未复制代码）：Temporal(MIT)、Prefect(Apache-2.0)、Dagster(Apache-2.0)、Airflow(Apache-2.0)、Celery(BSD-3-Clause)、Ray(Apache-2.0)、LangGraph(MIT)、AutoGen(代码MIT/文档CC-BY-4.0，归档)、OpenAI Agents SDK(MIT)、Codex(Apache-2.0)、DeepSeek Harness(MIT)；官方 URL/版权核查见 research/mature-frameworks.md。
- NETEM 原始代码 MIT、数据另受限制；APR 未复制其代码/数据；概念来源已在 NOTICE.md 与 docs/netem-relationship.md 明示。
- 未复制真实用户凭据、Token、API Key、私人配置、生产任务/内容/会话；示例全合成；真实 DSH 探测在全新临时 HOME/DSH_HOME 运行且已删除临时目录。
- 本任务未执行 git commit/push，未上传 GitHub，未公开发布。

---

## 9. 后续演进路线（摘要）

- **Phase 0 发布门禁：** 修 Supervisor 崩溃遗留 Host 边界并加真实强杀测试；在隔离凭据下做真实 DSH 小任务与有限 soak；schema migration/GC/事件归档/严格配置校验/CI；真实磁盘满测试与读取可信 usage。
- **Phase 1 生产运维：** 批量摄取/组提交优化（对比 p50/p95 与崩溃耐久性）；容器/Job Object/cgroup 隔離；任务 cancel/retry/inspect 与诊断；Prometheus/OTel；Codex/API 后端适配；更细预算预留。
- **Phase 2 生态与多机：** 三个真实外部应用复验；评估用 Temporal 外层+Dagster 资产血缘，APR 仅做质量/成果协调与本地工具；以有效产出/成本/返工/恢复/模型不可观测率证明差异化，再决定是否独立开源产品化。

---

## 10. 验收结论与证据索引

**验收结论：** 交付了不是概念设计、而是真实可运行的独立框架与跨业务示例；核心控制面/成果审核契约/有界 Supervisor/滚动补位与测试达到可演示、可审计、可复现的工程原型水平。关键问题不是代码量或架构复杂度，而是把 NETEM 真实经验转为可复用不变量（fencing、不可变版本/审核绑定、当前 head 提交、outbox 恢复、bounded host、诚实有效产出度量），并在报告中明确区分已验证与未验证、原创与已有模式。未完成真实模型长期生产是最大缺口，须在后续门禁中补齐，不能用本报告或 Mock 结果替代。

**证据索引（均在 D:/APR）：**
- README.md、docs/architecture.md、docs/quickstart.md、docs/application-development.md、docs/backend-adapters.md、docs/protocol.md、docs/storage-recovery.md、docs/security.md、docs/testing.md、docs/netem-relationship.md、docs/mature-frameworks-summary.md、docs/known-issues-roadmap.md
- evidence/test-results-full.txt（46 tests OK，57.663s）
- evidence/kb-demo-*、code-demo-*、research-demo-*（run/status/report/verify/events）
- evidence/simulation-*（report/summary/verify/events/console）
- evidence/dsh-live-probe.json（真实 CLI MISSING_CREDENTIAL）
- evidence/netem-readonly-baseline.json、evidence/final-source-check.json（保护基线复核）
- research/netem-control-plane.md、research/dsh-stability.md、research/production-db-evidence.md(+.v1.json 与 db-snapshot 聚合)、research/mature-frameworks.md
- LICENSE、NOTICE.md、THIRD_PARTY_LICENSES.md、pyproject.toml、src/、examples/、tests/、scripts/

**最终声明：** APR 为独立作品；本报告不将成熟技术重新命名宣称原创，不将脚本整理包装成创新框架，不将 Mock/仿真写成真实生产成熟度。正式 NETEM 生产未因本次工作被修改或中断。
