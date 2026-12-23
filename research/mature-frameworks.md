# APR 成熟系统对照研究：持久执行、任务队列与 AI Agent 运行时

- **核查日期**：2026-12-23（Asia/Singapore，UTC+08:00）。公开资料来自各项目官方文档、官方仓库 README、源码中的契约文档及根许可证文件，均已在线读取；没有下载、复制或安装任何第三方源码到 APR。少量本地只读信息用于校准 APR 语境：本目录已有并行审计报告，以及本会话安装的 DSH Desktop 包清单。**本报告不重新审计 APR 源码或生产数据**，涉及 APR 现状的表述会标明来自并行研究。
- **版本口径**：只记录页面实际标出的版本。Temporal、Prefect、Dagster、LangGraph、AutoGen、OpenAI Agents SDK、OpenAI Codex 和 DeepSeek Harness 的官方资料未给出一个可稳定比较的“当前发布版本”，本文**不补写版本号**；Airflow stable 文档页面标为 3.4.1，Celery stable 文档标为 5.7.0，Ray latest 文档标为 2.61.0。许可证 SPDX 标识分别为 MIT、Apache-2.0、BSD-3-Clause；MIT 和 BSD 本身没有通常所称的“2.0/3.0 版本号”，BSD 的 3 Clause 是条款变体。
- **一页结论**：通用“持久执行/可恢复”在 Temporal、LangGraph、DSH、Airflow 3.3+、Dagster 等系统中已有不同深度的成熟实现；“检查点 + 恢复”不是 APR 原创。SQLite + 自研确定性调度器对**单机、本地优先、有限并发**的 APR 是合理的轻量控制面，但只有在补齐原子状态转换、fencing、未知结果语义、有界队列和交付物—审核绑定后才能称为“可恢复”；它不是 Temporal 级通用持久工作流引擎。真正值得 APR 投入的，是把不可变交付物、审核决定、执行尝试和角色产能绑定成一个**领域生命周期**，并用“通过质量门的有效产出”而非“并行数/任务完成数”证明价值。

---

## 0. 先分层次：同名“持久化/恢复”说的不是一件事

以下三个层次经常被混写，导致把“记录任务状态”误称为 durable execution，或把“能继续聊天”误称为可靠任务恢复。

| 层次 | 核心问题 | 持久化对象 | 典型系统 |
|---|---|---|---|
| **智能体编排/执行壳层（agent orchestration / harness）** | 模型如何多轮思考、调工具、切换代理；如何暂停给审批；如何管理上下文与环境 | 会话/线程、消息、工具调用、检查点、审批、记忆 | LangGraph、AutoGen、OpenAI Agents SDK、Codex harness、DeepSeek Harness |
| **工作流/数据编排（workflow / data orchestration）** | 多个步骤按依赖、时间、事件、资产或人工决定推进；失败后重跑/续跑 | 运行、任务实例、状态、事件日志、资产物化、检查结果 | Airflow、Prefect、Dagster、Temporal 的上层工作流 |
| **持久执行 + 任务队列 + 分布式计算** | 在进程/机器失败、超时、长等待后，谁重新获得工作、从哪里恢复、重复如何约束 | 事件历史、命令、队列消息、租约、分布式对象/资源 | Temporal（持久执行平台）；Celery（消息任务队列）；Ray（分布式计算运行时） |

更准确的区分是：

1. **执行历史可重放**：Temporal 以确定性 Workflow 代码重放事件历史；LangGraph 以 super-step 检查点续跑未完成节点；DSH 以追加式 Session 事件日志重建上下文并给中断补记结果。三者兼容性、确定性和保证范围不同。
2. **任务状态可查询 + 可重试**：Celery、Airflow、Prefect 常见。状态落库不等于能恢复进程内任意位置；重试可能从事务/节点开头，外部副作用仍可能重复。
3. **对话可续 / 暂停可续**：AutoGen 的 save_state/load_state、Agents SDK 的 RunState、Codex 的 thread/resume。它们分别解决“恢复信息”“恢复审批现场”“继续对话”，不等于多 worker 调度、租约、公平队列或 exactly-once。
4. **任务完成不等于交付有效**：所有系统都能报告运行完成、重试或并发，但“产物过审且不返工”的产出率必须由 APR 自己定义和测量。

---

## 1. 逐系统对照

### 1.1 Temporal：成熟的持久执行平台，不是通用业务审核器

- **定位**：把业务编排逻辑写成确定性的 Workflow，把有副作用的 I/O 放进 Activity、Timers、消息等；Temporal Service 持久化推进过程，Worker 轮询任务推进执行。官方定义明确说它让代码在瞬时故障后从断点继续。[What is Durable Execution?](https://docs.temporal.io/durable-execution) · [Event History](https://docs.temporal.io/encyclopedia/event-history)
- **持久化模型**：每个 Workflow Execution 有 Event History 持久日志；Activity 调度/结果、Timer、消息均成为事件，再映射为新的 Workflow Task。Workflow 状态不是靠把进程内存序列化，而是靠重放事件重建。[Tasks](https://docs.temporal.io/tasks)
- **恢复机制**：Worker 丢失后，Workflow Task 交给其他 Worker；有缓存时只接收新事件，无缓存时从头重放，已完成的 Activity/Timer 返回历史结果而不重做。Activity 中断后依赖 Start-To-Close/Heartbeat 超时判定失败并按 Retry Policy 重试。官方文档明确：Activity Task “要么运行要么超时”，丢失靠超时而非直接检测；默认重试可无限次，因此必须显式设置上限、超时与不可重试错误。**这保障的是编排进度，不是 Activity 外部副作用恰好一次。**[What is Durable Execution?](https://docs.temporal.io/durable-execution) · [Activity Execution](https://docs.temporal.io/activity-execution)
- **调度/并发/事件驱动**：Task Queue + 轮询 Worker；Workflow Task、Activity Task、Nexus Task 分工；Timer、Signal、Update、Query、Child Workflow 用于等待、外部输入与分层编排；服务端以命令/事件持久化推进。Task Queue 和 Worker 是容量单位，不是业务层面的供需撮合或审批系统。[Tasks](https://docs.temporal.io/tasks) · [Workflow message passing](https://docs.temporal.io/encyclopedia/workflow-message-passing)
- **Worker/进程生命周期**：Worker 可水平扩容/缩容、失联后任务重分配；Workflow Worker 有 sticky cache 优化，但持久性不依赖该缓存。非确定性代码变更需 Patching 或 Worker Versioning；Pinned 固定在单一部署版本，Auto-Upgrade 要手动保持 replay-safe。**长运行不等于无限历史**：Continue-As-New 保留同一 Workflow Id、生成新 Run Id 与干净历史；官方列出自托管默认 512 KB 警告/2 MB 错误 blob、10 MB 警告/50 MB 错误历史、10,240/51,200 事件警告与错误（可配置），大载荷推荐 Claim Check/外部存储。更新频繁的部署应周期性 Continue-As-New。[Versioning](https://docs.temporal.io/develop/python/workflows/versioning) · [Worker Versioning](https://docs.temporal.io/worker-versioning) · [Continue-As-New](https://docs.temporal.io/workflow-execution/continue-as-new) · [Self-hosted defaults](https://docs.temporal.io/self-hosted-guide/defaults) · [Claim check pattern](https://docs.temporal.io/ai/cookbook/claim-check-pattern-python)
- **自托管现实约束**：官方小规模自托管指南要求 Temporal Server + 持久化数据库（推荐 PostgreSQL/MySQL）+ Web UI，并明确说 **SQLite 与 temporal server start-dev 仅用于开发和测试，即使带 db-filename 也不能承载要保留的 Workflow**。PostgreSQL/MySQL 可同时承担状态与 Visibility；Visibility 是异步搜索索引，官方提示 eventual consistency，不可用来做单个执行的权威当前状态。[Run a small self-hosted Temporal Service](https://docs.temporal.io/self-hosted-guide/small-deployment) · [Visibility](https://docs.temporal.io/visibility)
- **可观测性**：Event History 提供逐步审计/重放视图；Visibility 用 Search Attributes 做跨执行搜索/计数，但不是强一致状态源；SDK 支持 Prometheus/OpenTelemetry 指标与 logs/traces，执行历史、任务超时、重试均可见。[Visibility](https://docs.temporal.io/visibility) · [Observability](https://docs.temporal.io/develop/typescript/platform/observability)
- **许可证与官方链接**：**MIT**，根 [LICENSE](https://github.com/temporalio/temporal/blob/main/LICENSE)（版权行 2025 Temporal Technologies、2020 Uber；2026-12-23 核查）；Python SDK 同为 MIT。官方仓库：[temporalio/temporal](https://github.com/temporalio/temporal)。Temporal Cloud 是独立商业托管服务，不在此 MIT 许可范围内。
- **对 APR 的判断**：**可直接用作依赖/部署组件**——当需要多主机、长等待、外部信号、强一致编排推进、定时器和故障自动接管时，这是比自研更成熟的外层控制面。**只适合适配**：Temporal 不懂 APR 的“交付物内容哈希”“审核报告必须绑定哪版产物”“角色供需”；这些要做成 Activity、Signal/Update 或独立领域服务。**不适合**：把 Temporal 当内容数据库/大模型上下文缓存/质量审核器；把 SQLite 开发模式用于生产。不能把“Task 重试”说成外部动作 exactly-once。

### 1.2 Prefect：Python 工作流与状态编排，事务语义是结果层去重

- **定位**：面向 Python 数据管道与代理工作流的 orchestration；flow/task 装饰器、状态、重试、缓存、部署、Workers。它把“运行什么、状态如何、结果是否缓存”组织起来，不是确定性的通用重放机。
- **持久化模型**：自托管 Prefect Server 的数据库持久化 flow/task run 状态、运行历史、日志、Deployments、并发限制、结果存储块、Variables、Artifacts、Work pool 状态、Events、Automations；SQLite 是默认轻量单机后端，官方称 PostgreSQL（14.9+）适合生产、高可用和多服务器，并建议 client/server 同版本。[Self-hosted Prefect server](https://www.prefect.io/docs/v3/concepts/server)
- **恢复机制**：Task 重试从任务开始，Flow 重试在 Flow 失败时从头再跑；只有显式持久化的子 Flow 结果才会在重试时复用，否则父 Flow 重试会新建子 Flow run。Task 缓存按输入、cache policy 等计算 cache key 并加载持久化结果。官方 Transaction 文档把每个 Task run 置于事务中：BEGIN 时按动态 cache key 查已有已提交记录，STAGE 暂存结果，ROLLBACK 触发 on_rollback 钩子，COMMIT 写唯一地址；文档称事务至多运行一次并产生结果记录。**这是“结果/事务记录”层去重，不是跨数据库、模型 API、文件系统任意副作用的全局原子提交**；失败重试要由任务实现保证幂等或提供补偿。[Retries](https://www.prefect.io/docs/v3/how-to-guides/workflows/retries) · [Transactions](https://www.prefect.io/docs/v3/advanced/transactions) · [Caching](https://www.prefect.io/docs/v3/concepts/caching) · [Tasks](https://www.prefect.io/docs/v3/concepts/tasks)
- **调度/并发/事件驱动**：work pool 定义执行基础设施，worker 轮询并提交 flow run；work queue 支持优先级和并发上限。Flow 内用 task runner 并发：默认线程池，另有进程池及分布式执行器；提交后得到 Future，Futures 自动依赖解析。状态里有 AwaitingConcurrencySlot；活动任务可 .submit()/.map() 并发，也可 .delay() 交给 Worker 排队。Events 是结构化变更通知，Automations 按事件发生或“预期事件未发生”触发动作；触发器可恢复 Flow run/Deployment/Work pool 等，但这是自动化规则，不是事务性 BPMN 引擎。[Workers](https://www.prefect.io/docs/v3/concepts/workers) · [Work pools](https://www.prefect.io/docs/v3/concepts/work-pools) · [Task runners](https://www.prefect.io/docs/v3/concepts/task-runners) · [Events](https://www.prefect.io/docs/v3/concepts/events) · [Automations](https://www.prefect.io/docs/v3/concepts/automations)
- **Worker/进程生命周期**：Workers 是轻量轮询服务，按类型给 work pool 创建 flow run 基础设施；process worker 用子进程，另有 Docker/Kubernetes 等由额外包提供。状态含 Scheduled/Retrying/AwaitingRetry/AwaitingConcurrencySlot/Crashed 等；文档把 Late 常归因于没有健康 worker、轮询错池/队列或并发受限。Worker/基础设施挂掉是 flow 级故障，不应假设进程内调用栈能恢复。[Workers](https://www.prefect.io/docs/v3/concepts/workers) · [States](https://www.prefect.io/docs/v3/concepts/states)
- **可观测性**：API/UI、运行状态与历史、日志、Events、Artifacts、work pool/queue 状态和并发限制；Cloud 另有 RBAC、审计日志、SSO。可观测性偏运行/数据运维，不是交付验收体系。[Self-hosted Prefect server](https://www.prefect.io/docs/v3/concepts/server) · [Events](https://www.prefect.io/docs/v3/concepts/events)
- **许可证与官方链接**：**Apache-2.0**，[LICENSE](https://github.com/PrefectHQ/prefect/blob/main/LICENSE)（标准 Apache License 2.0，2026-12-23 核查）；官方仓库 [PrefectHQ/prefect](https://github.com/PrefectHQ/prefect)。Prefect Cloud 是独立商业服务，能力/条款不同于 OSS Server。
- **对 APR 的判断**：**可直接采用**于 Python 数据/代理 Flow 的调度、UI、重试、缓存、部署和事件自动化，尤其团队已用 Python 且无需严格确定性重放时。**只适合适配/借鉴**：cache-key 事务、状态机、work queue 限额、events/automations 对 APR 有参考价值。**不适合替代**：多主机强持久编排、跨系统 exactly-once、交付物审批绑定；部署整套 Prefect Server + workers 对单机最小运行时偏重。

### 1.3 Dagster：资产/数据质量模型最贴近 APR 的“交付物+门槛”，但仍是数据编排器

- **定位**：以软件定义资产（software-defined assets）为中心的数据编排/开发/生产/观察平台；资产有物化记录、依赖、分区、代码/数据版本和 asset checks，jobs/ops 是执行载体。[GitHub 简介](https://github.com/dagster-io/dagster) · [Defining assets](https://dagster.io/docs/guides/build/assets/defining-assets)
- **持久化模型**：Dagster instance 定义运行历史存储。本地默认是 history/runs.db（运行元数据 SQLite）、每 run 的事件日志 SQLite 和 compute_logs 目录；生产可配置 PostgreSQL 存 run/event logs、对象存储存原始 stdout/stderr。存储内容含 run 元数据、事件日志、schedule/sensor ticks、资产物化、AssetCheck 结果等；daemon、webserver、run launcher/executor 是不同角色。[Instance configuration](https://dagster.io/docs/deployment/oss/oss-instance-configuration) · [webserver and UI](https://dagster.io/docs/guides/operate/webserver)
- **恢复机制**：Op 的 RetryPolicy 可设 max_retries（默认 1）、delay、backoff、jitter；Run retries 可在 dagster.yaml 启用。默认重试策略是 FROM_FAILURE：跳过成功 op 并复用其输出；ALL_STEPS 全部重跑；FROM_ASSET_FAILURE 结合已持久化的资产物化记录，在基础设施中断（如节点驱逐）后排除已物化资产再恢复。**恢复依赖先前产物/物化记录可用，不是任意进程调用栈重放**；run monitoring 还能将长期 STARTING/未心跳的 run 判失败并处理遗留并发槽。[Run retries](https://dagster.io/docs/deployment/execution/run-retries) · [Run monitoring](https://dagster.io/docs/deployment/execution/run-monitoring) · [Ops API](https://dagster.io/docs/api/dagster/ops)
- **调度/并发/事件驱动**：schedules、sensors、资产感知 Declarative Automation；AutomationCondition 在资产/检查上声明何时该执行工作，观察到的上游仅当 data version 变化才视作更新，也可以独立自动执行 asset checks。Run coordinator 在 Run launcher 前应用优先级、队列与实例并发上限（官方说明容量紧张时不保证严格 FIFO）；并发可组合：全局/标签并发池 + run executor 内 max_concurrent + op tag 限制 + run queue，用于保护外部 API、数据库等资源。[Declarative Automation](https://dagster.io/docs/guides/automate/declarative-automation) · [Run coordinators](https://dagster.io/docs/deployment/execution/run-coordinators) · [Managing concurrency](https://dagster.io/docs/guides/operate/managing-concurrency) · [Executing jobs](https://dagster.io/docs/guides/build/jobs/job-execution)
- **Worker/进程生命周期**：daemon 负责 schedules/sensors/队列/run monitoring；Run launcher 决定在哪里执行（进程、K8s 等），executor 决定 run 内 op 如何执行（in-process、multiprocess 等）；run worker 负责启动/心跳，挂死或启动失败由 run monitoring 处理。[Instance configuration](https://dagster.io/docs/deployment/oss/oss-instance-configuration) · [Run monitoring](https://dagster.io/docs/deployment/execution/run-monitoring)
- **质量门证据（与 APR 高度相关）**：asset check 用 @asset_check/@multi_asset_check 定义，结果进 UI/事件元数据并带严重级别。**blocking=True 时，包含该 check 的 run 及依赖该 asset 的下游会等 check 完成；若 check 以 AssetCheckSeverity.ERROR 失败，下游 asset 不执行。** 代码/数据版本：code_version 表示计算代码版本；默认 data_version 由 code_version + 输入资产 data_version 哈希；显式设置后用版本判断物化是否可能产生不同结果，从而跳过冗余物化，并在 UI 标示代码版本变化后的 stale。它支持“资产版本 + 质量检查 + 下游阻断”，但不是“审核员对某个不可变交付文件 digest 的审批记录”。[Asset checks API](https://dagster.io/docs/api/dagster/asset-checks) · [Asset versioning and caching](https://dagster.io/docs/guides/dagster/asset-versioning-and-caching) · [Defining assets](https://dagster.io/docs/guides/build/assets/defining-assets)
- **可观测性**：资产目录/血缘、run 与事件日志、物化记录、asset check 结果与 metadata/severity、原始计算日志；可按资产观察新鲜度/失败/质量。Dagster+ 的告警等托管能力与 OSS 不同。[Instance configuration](https://dagster.io/docs/deployment/oss/oss-instance-configuration) · [Asset checks](https://dagster.io/docs/guides/test/asset-checks)
- **许可证与官方链接**：**Apache-2.0**，[LICENSE](https://github.com/dagster-io/dagster/blob/master/LICENSE)（2026-12-23 核查，默认分支 master）；官方仓库 [dagster-io/dagster](https://github.com/dagster-io/dagster)。Dagster+ 为独立商业产品。
- **对 APR 的判断**：**可直接采用/强适配**如果 APR 的交付物主要是表、文件或可物化数据资产，且需要血缘、分区、回填、版本与质量门；可让 Dagster 管资产图和 gate，把 AI 生成/审核写成 op。**只适合借鉴**若 APR 的交付物是自由形式文档/答案/报告：应借 code/data version、物化记录、blocking check、run retries 语义，不值得仅为这些引入完整 Dagster 依赖。**不适合**作为通用长会话 agent 运行时或按交互回合调度器。

### 1.4 Apache Airflow 3：成熟 DAG/批处理编排；3.3+ 补上了任务级可恢复状态

- **定位**：以 DAG、task、DAG run/TaskInstance 为核心的批量工作流调度/编排平台；连接器生态强，适合定时、回填、数据管道与外部系统批作业。本次 stable 文档标为 3.4.1。[Architecture Overview](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/overview.html)
- **持久化模型**：组件包含 scheduler、scheduler 内的 executor、解析 Dag bundle 并序列化进 metadata DB 的 Dag processor、API server、worker/triggerer；metadata DB（通常 PostgreSQL/MySQL）保存 task 状态等。Airflow 自带 SQLite 但官方 production 文档明确说默认 SQLite 仅测试，生产用可能导致数据丢失，应改用 PostgreSQL/MySQL。支持版本化的 DAG bundle（如 Git；文档明确 LocalDagBundle 不支持版本化）可使一个 DAG run 从开始到结束使用同一版代码，即使中途 DAG 更新。[Overview](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/overview.html) · [Production Deployment](https://airflow.apache.org/docs/apache-airflow/stable/administration-and-deployment/production-deployment.html) · [Dag Bundles](https://airflow.apache.org/docs/apache-airflow/stable/administration-and-deployment/dag-bundles.html)
- **恢复机制**：TaskInstance 有重试与状态机（up_for_retry、up_for_reschedule 等）；clearing 会作为新 try 重跑并保留旧 try 日志。**关键更新**：Resumable Tasks（3.3.0 引入）用 Task State Store 让外部长任务在 worker 崩溃后重新附着：保存 external job ID、checkpoint 等；官方明确说明 XCom 会在 retry 时清空，**不应**用于跨 retry/跨 run 保存状态，Task state store 才是同 task instance 下跨 retry、跨 worker 崩溃可读的存储。这是 operator 级 durable execution，不是任意 Python 栈的自动快照；要配合可重连外部作业/幂等提交，不能据此宣称所有任务 exactly-once。[Tasks and TaskInstance](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/tasks.html) · [Resumable Tasks](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/resumable-tasks.html) · [Task and Asset State Store](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/task-and-asset-state-store.html)
- **调度/并发/事件驱动**：scheduler 监控依赖、触发 task instance、交给 executor；支持 Pools 等配额；**Dynamic Task Mapping 在 runtime 根据上游输出决定映射任务数量**，而非 DAG 解析时写死；Triggerer 执行 deferrable operators 的 triggers，等待时不占 worker slot；event-driven/asset-aware scheduling 根据外部事件/资产变化触发 DAG，并支持自定义 BaseEventTrigger。[Scheduler](https://airflow.apache.org/docs/apache-airflow/stable/administration-and-deployment/scheduler.html) · [Mapped tasks](https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/dynamic-task-mapping.html) · [Deferrable Operators & Triggers](https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/deferring.html) · [Event-driven scheduling](https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/event-scheduling.html)
- **Worker/进程生命周期**：scheduler 常驻进程；worker 由 executor 配置（Local/Celery/K8s 等）并执行任务；Task SDK 通过 API server 回写状态，不需要直连 metadata DB。可延迟 operator 把等待交给 triggerer、释放 worker；task 被 clear 时会停止旧 try 再开新 try。更适合“可批量排队、开始/结束清晰”的工作，不适合每 token/秒级交互式 agent 回合。[Overview](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/overview.html) · [Tasks](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/tasks.html)
- **可观测性**：UI 的 Grid/Graph/Runs/Tasks、task 日志、指标与 tracing 配置、健康检查、Sentry 集成；日志可接远程存储。倾向运维可观测和任务排障，不是交付物验收指标。[Logging & Monitoring](https://airflow.apache.org/docs/apache-airflow/stable/administration-and-deployment/logging-monitoring/index.html) · [UI Overview](https://airflow.apache.org/docs/apache-airflow/stable/ui.html)
- **许可证与官方链接**：**Apache-2.0**，[LICENSE](https://github.com/apache/airflow/blob/main/LICENSE)（2026-12-23 核查）；官方仓库 [apache/airflow](https://github.com/apache/airflow)。各 provider 包可能另有许可证，采用时逐依赖核查。
- **对 APR 的判断**：**可直接采用**于定时批量评估/汇总/发布、回填、与数据源集成的批次流水线；有成熟 DAG、日志与重跑。**只适合适配**：若要用它编排 AI 批次，应隔离为批任务并用算子级 State Store/幂等外部 ID，不要把交互式长会话硬塞成细粒度 DAG。**不适合**作为 APR 核心通用任务调度器：部署/数据库/执行器重，回合延迟和动态细粒度控制不如专用代理/队列运行时；也不应声称其 DAG 版本=交付物版本或审核绑定。

### 1.5 Celery：成熟任务队列/消息重试，不是持久工作流引擎

- **定位**：基于 broker 的分布式异步任务队列，提供任务派发、重试、定时任务和 Canvas（group/chain/chord）组合；核心不保存工作流执行历史。适合扇出执行与后台作业。
- **持久化模型**：队列消息暂存在 broker（RabbitMQ/Redis 等，具体保证取决于 transport）；结果后端可选且用于保存返回值/状态，不是运行审计账本。任务定义、beat 计划不在 broker 里自动形成可重放事件日志。没有数据库级 workflow state/lease/progress 的通用模型。
- **恢复机制**：官方明确说明，默认在任务执行前就 ACK 消息，使“已经开始的任务永不再次执行”；若任务幂等，可设 acks_late 在执行后 ACK，worker 崩溃时消息才可能重投给其他 worker。即便 acks_late，子进程因 sys.exit/信号被终止时 worker 也可能 ACK；autoretry_for/retry 只是任务级重试。因此默认语义与 acks_late 是不同取舍，重投可能重复副作用，需要任务幂等、去重键与外部结果校验；不是 exactly-once。[Tasks — acknowledgements and retries](https://docs.celeryq.dev/en/stable/userguide/tasks.html)
- **调度/并发/事件驱动**：broker exchange/routing key/queue 路由，ETA/countdown/retries；Celery Beat 做周期调度；Canvas 的 group 并行、chain 串行回调、chord 为 group 完成后执行 body；这些是组合原语，不提供 Temporal 式持久事件历史与信号/审批状态机。Worker 进程池控制并发，预取缓冲和 QoS 影响公平性/内存。Worker 重连时会因 broker 不记得已取任务而减少预取数（文档说明 5.3+ 行为），体现消息队列与执行状态并不等价。[Canvas](https://docs.celeryq.dev/en/stable/userguide/canvas.html) · [Workers Guide](https://docs.celeryq.dev/en/stable/userguide/workers.html)
- **Worker/进程生命周期**：worker 主进程 + 可配置进程/线程池；TERM 温关闭先等正在跑的任务，QUIT 冷关闭尽快终止；worker_max_memory_per_child / maxtasksperchild 可回收有泄漏风险的子进程；心跳/事件用于发现失联。依赖 broker 可见性/重投和 task options 决定恢复，进程死亡时在途任务可能丢或重复。[Workers Guide](https://docs.celeryq.dev/en/stable/userguide/workers.html) · [Tasks](https://docs.celeryq.dev/en/stable/userguide/tasks.html)
- **可观测性**：任务/worker 事件（sent/received/started/succeeded/failed/retried、online/heartbeat/offline 等）、celery events、Flower、Prometheus 集成；足以看队列/worker/任务；没有工作流级业务血缘、质量门或产物审批。[Monitoring and Management](https://docs.celeryq.dev/en/stable/userguide/monitoring.html)
- **许可证与官方链接**：**BSD-3-Clause**，[LICENSE](https://github.com/celery/celery/blob/main/LICENSE)（版权行 2017–2026 Asif Saif Uddin, core team & contributors；2026-12-23 核查）；官方仓库 [celery/celery](https://github.com/celery/celery)，stable 文档标 5.7.0。Flower 等独立组件/后端有各自许可证与维护状态，引入时单列。
- **对 APR 的判断**：**只适合适配/在特定扇出层采用**：若已有 RabbitMQ/Redis，需把大量独立短任务异步执行并接受至少一次投递，可作执行传输层；必须配幂等/去重与自己的持久账本。**不适合**作为 APR 的核心恢复/审核/交付流程真相源：它不提供持久 DAG 状态、审批、产物版本或长等待恢复。已有 SQLite 控制面时再叠加 Celery 会产生双写与两套重试语义，除非确需其 broker 生态。

### 1.6 Ray：面向 AI/ML 的分布式计算与资源治理；Workflows 已移除

- **定位**：Ray Core 把函数作为 Task 异步跑在独立 worker 进程，把有状态对象作为 Actor，远程对象保存在分布式对象存储；提供资源调度、placement group 等。它是**计算运行时**，不是持久工作流引擎。最新文档页标 2.61.0。[Key concepts](https://docs.ray.io/en/latest/core/key-concepts.html)
- **持久化模型**：Core 不提供可恢复事件历史或持久工作流检查点；对象存在每节点对象存储（共享内存）与 owner/GCS 元数据中。Job 绑定集群生命周期：集群挂掉，其上运行的所有 job 终止；Jobs API 文档明确重试/不同参数重跑由 submitter 负责。[Ray Jobs Overview](https://docs.ray.io/en/latest/cluster/running-applications/job-submission/index.html)
- **恢复机制**：对象值因节点故障丢失时做 lineage reconstruction：先找其他节点副本，否则重执行创建它的任务；要求确定性/幂等，actor task 默认不可重建（需 max_task_retries 非零）；默认非 actor 任务最多重试 3 次，应用异常默认不重试（retry_exceptions=True 才重试）。**owner 死亡目前不支持恢复**：Ray 清理对象并让读取方收到 OwnerDiedError。Actor max_restarts 默认 0，重启只是重跑构造器，状态恢复需要应用自己 checkpoint（官方建议手动保存/恢复）。Actor task 默认 at-most-once（max_task_retries=0）；设为正数/-1 才是至少一次重试，且可能抛出实际已成功的 RayActorError。[Object fault tolerance](https://docs.ray.io/en/latest/core/fault-tolerance/objects.html) · [Task fault tolerance](https://docs.ray.io/en/latest/core/fault-tolerance/tasks.html) · [Actor fault tolerance](https://docs.ray.io/en/latest/core/fault-tolerance/actors.html)
- **调度/并发/事件驱动**：Cluster scheduler 按 CPU/GPU/custom resources 调度 Task/Actor；placement group 原子预留一组跨节点 bundles，支持 PACK/SPREAD，用作 gang scheduling；对象引用与 locality 让数据随计算分布。Actor 串行/异步方法、并发组等适合模型服务/状态服务。没有 Temporal 式 timer/signal 持久工作流，也无通用审核状态。[Key concepts](https://docs.ray.io/en/latest/core/key-concepts.html) · [Placement groups](https://docs.ray.io/en/latest/core/scheduling/placement-group.html)
- **Worker/进程生命周期**：Task 在 worker 进程执行，worker 通常复用；Actor 有 owner（创建者）生命周期，detached actor 随集群销毁；对象 owner 死亡会清理对象。Ray 的失败恢复以运行中的任务/对象为中心，不保证集群级持久性。Ray Serve 可额外做副本健康检查和自动扩缩，但属于服务层，不把 Core 变成持久引擎。
- **内存/OOM 治理（值得 APR 直接借鉴）**：对象存储默认约为节点可用内存 30%（Linux 上限 200GB 且受 /dev/shm 限制），满时溢出到磁盘；分布式引用计数会 pin 住仍有引用的对象。Raylet 内 memory monitor（Ray 2.56+ 可配 cgroup v2 resource isolation）在超过阈值时按策略杀 worker 防止节点级 OOM；被杀的 task/actor 有重试策略，但这是资源保护，不是任务事务回滚；Ray 明确说默认保护不保证。它比多数 agent 运行时更系统地处理了 OOM/溢出/资源隔离。[Memory management](https://docs.ray.io/en/latest/core/scheduling/memory-management.html) · [Out-of-memory prevention](https://docs.ray.io/en/latest/core/scheduling/ray-oom-prevention.html) · [Resource isolation with cgroup v2](https://docs.ray.io/en/latest/core/resource-isolation-with-cgroupv2.html)
- **可观测性**：Dashboard/State API、任务/actor 状态、日志、指标以及与分布式计算资源利用率；适合看吞吐、GPU/内存和 worker 健康，不是交付物过审/返工账本。
- **许可证与官方链接**：**Apache-2.0**，[LICENSE](https://github.com/ray-project/ray/blob/master/LICENSE)（2026-12-23 核查）；官方仓库 [ray-project/ray](https://github.com/ray-project/ray)。Anyscale 为独立商业平台。
- **重要状态核查**：官方当前 master 的 [python/ray/workflow/__init__.py](https://github.com/ray-project/ray/blob/master/python/ray/workflow/__init__.py) 直接抛出：实验性 Ray Workflows 在 Ray 2.44 已 deprecated 并 removed，最后包含 ray.workflows 的版本是 ray==2.47。**不要基于 Ray Workflows 设计 APR 持久工作流**；Ray Core 负责算力/分布式执行。
- **对 APR 的判断**：**可直接采用**于 GPU 批推理、模型常驻 Actor、分布式数据处理、资源感知的 fan-out；对象溢写/memory monitor/cgroup 隔离是 OOM 治理的成熟参考或现成底座。**只适合适配**：任务真相、审批、产物版本必须留在 APR 自己的持久控制面；Ray Task 结果不能当 durable 交付记录。**不适合**当作工作流恢复或质量门系统；不要再选已移除的 Ray Workflows。

### 1.7 LangGraph：Agent 图运行时里最完整的“检查点—恢复—人工介入”组合

- **定位**：低层、有状态的 agent 编排框架/运行时；把工作流写成共享 state 的图，节点可是确定性代码或 LLM 决策，支持并行、分支、循环、subgraph、动态 Send、人类介入和持久化。官方称其为 long-running、stateful agents 的 low-level orchestration framework and runtime。[LangGraph overview](https://docs.langchain.com/oss/python/langgraph/overview) · [Graph API](https://docs.langchain.com/oss/python/langgraph/graph-api)
- **持久化模型**：Checkpointer 以 thread 为单位在每个 super-step 边界保存图状态快照和历史；另有 Store 保存跨 thread 的长期记忆。执行状态包含节点写入、pending writes 等；官方 schema 保存于可插拔 saver。内存 saver 重启丢；SQLite saver 适合本地开发，PostgreSQL saver 适合生产；Agent Server 可自动管理持久化基础设施（它是另一部署面，应与 OSS 库分开评估）。[Persistence](https://docs.langchain.com/oss/python/langgraph/persistence) · [Checkpointers](https://docs.langchain.com/oss/python/langgraph/checkpointers)
- **恢复机制**：若一个 super-step 中有节点失败，成功的兄弟节点结果作为 pending writes 留存，恢复时不再重跑成功分支；失败/被中断的节点从函数开头重跑，**节点执行是其重试/检查点边界，retry 是至少一次，不会让外部副作用恰好一次**。官方要求节点逻辑幂等（幂等键、upsert、read-before-write），并指出 interrupt/retry 后节点从头再跑，暂停前的副作用会重跑。interrupt() 保存状态并可无限期等；用 Command(resume=...) 恢复；同一个 thread_id 并不自动等于恢复，还需 checkpoint 与调用方式；支持 time travel/fork。Task 可保存已完成子步骤结果但恢复时有更严格确定性约束；改变 task/interrupt 顺序可能 cached value 不匹配。[Fault tolerance](https://docs.langchain.com/oss/python/langgraph/fault-tolerance) · [Interrupts](https://docs.langchain.com/oss/python/langgraph/interrupts) · [Graph API — re-execution and idempotency](https://docs.langchain.com/oss/python/langgraph/graph-api) · [Checkpointers](https://docs.langchain.com/oss/python/langgraph/checkpointers)
- **调度/并发/事件驱动**：Pregel 风格 super-step；同一 super-step 的并行分支并发，带 checkpointer 时事务式地不应用失败 super-step 的更新；max_concurrency 控制上限。Send 在运行时按元素 fan-out（map-reduce），Command 同时更新状态并路由，subgraph 有独立 checkpoint 命名空间；循环必须考虑 recursion limit；节点有 RetryPolicy、TimeoutPolicy；可按输入缓存节点/task 结果。适合“图内动态工作流”，不是跨进程队列调度器。[Graph API](https://docs.langchain.com/oss/python/langgraph/graph-api) · [Control flow](https://docs.langchain.com/oss/python/langgraph/graph-api-control-flow) · [Send and Command](https://docs.langchain.com/oss/python/langgraph/graph-api-send-command) · [Fault tolerance](https://docs.langchain.com/oss/python/langgraph/fault-tolerance)
- **Worker/进程生命周期**：OSS 库在应用进程内运行图；并发是图/节点运行时内调度，不提供 Temporal 式任务队列、worker 租约、多主机自动故障接管。生产需应用自己托管进程并用持久 checkpointer，或使用独立部署面。线程/进程崩溃后未完成的节点需重新调用恢复，失败节点副作用靠应用幂等。[Persistence](https://docs.langchain.com/oss/python/langgraph/persistence) · [Fault tolerance](https://docs.langchain.com/oss/python/langgraph/fault-tolerance)
- **内存/存储边界**：检查点随每步增加；官方 persistence 页专门警示“Checkpoints growing unboundedly”，saver 能力中列出 prune 等历史维护方法，具体支持依 saver 而异。长生命周期 thread 必须设计保留、归档、裁剪与上下文压缩，不能把无限 checkpoint + 无限消息当默认安全。[Persistence](https://docs.langchain.com/oss/python/langgraph/persistence) · [Checkpointers](https://docs.langchain.com/oss/python/langgraph/checkpointers)
- **可观测性**：流式事件、checkpoint 历史、time travel、状态检查；集成 LangSmith 做 tracing/eval（托管服务，另有条款），不是 OSS 核心的一部分。[Overview](https://docs.langchain.com/oss/python/langgraph/overview) · [Checkpointers](https://docs.langchain.com/oss/python/langgraph/checkpointers)
- **许可证与官方链接**：**MIT**，[LICENSE](https://github.com/langchain-ai/langgraph/blob/main/LICENSE)（Copyright 2024 LangChain, Inc.；2026-12-23 核查）；官方仓库 [langchain-ai/langgraph](https://github.com/langchain-ai/langgraph)。LangSmith/平台托管服务按自身条款。
- **对 APR 的判断**：**可直接作为依赖**用于代理内部的多步图、工具调用、HITL 审批、上下文线程、动态 fan-out；若 APR 的“审核”主要是人对代理步骤 approve/resume，它现成度高。**只适合适配**于外层交付生命周期：artifact version、review acceptance、跨 worker 公平调度仍需 APR/外层引擎。**不适合**作为独立通用高可靠任务队列；不能把 checkpointer 的至少一次节点执行当 exactly-once。

### 1.8 Microsoft AutoGen：已归档；其运行时与状态保存可作历史参考

- **定位**：多代理框架，Core 提供消息传递、事件驱动 Agent、本地及（当时）分布式运行时，AgentChat 提供团队/对话模式；一度是 multi-agent 编排的重要参考。**当前状态是决定性事实：** 官方仓库 README（2026-12-23 读取）标明 **Archived / no longer actively maintained**，不再提供 bug fix、security fix、新功能或支持，并建议新项目使用 Microsoft Agent Framework，现有用户迁移。官方安全提示明确不建议用于生产。本文仍按下列条目审阅其技术定位，但不把它当推荐的新依赖。[AutoGen README](https://github.com/microsoft/autogen) · [Microsoft Agent Framework](https://github.com/microsoft/agent-framework)
- **持久化模型**：Core 以消息/topic/subscription 驱动 Agent；AgentChat 提供 save_state()/load_state() 保存 Agent、团队及终止条件状态，文档示例将 team_state 序列化为 JSON 写文件/数据库以便在无状态 Web 请求间恢复对话记忆。它是**应用主动调用的快照**，没有内置自动事件历史、任务租约或持久工作流调度器。[Managing State](https://microsoft.github.io/autogen/stable/user-guide/agentchat-user-guide/tutorial/state.html) · [Architecture](https://microsoft.github.io/autogen/stable/user-guide/core-user-guide/core-concepts/architecture.html) · [Topics and subscriptions](https://microsoft.github.io/autogen/stable/user-guide/core-user-guide/core-concepts/topic-and-subscription.html)
- **恢复机制**：恢复范围＝调用方保存并在新进程中加载的状态；不保证正在执行的工具/进程可恢复或外部副作用不重复；需应用自己在步骤间保存、去重并恢复。分布式运行时文档明确标为 experimental、expect breaking changes；不能依赖它提供成熟高可用保证。[Distributed Agent Runtime](https://microsoft.github.io/autogen/dev/user-guide/core-user-guide/framework/distributed-agent-runtime.html)
- **调度/并发/事件驱动**：Standalone SingleThreadedAgentRuntime 支持消息驱动的异步 Agent；分布式 runtime 由 host service 与多个 worker 组成，worker 跑 Agent、注册到 host，通过 gRPC 通信；发布/订阅 topic 支持类型/键路由。概念上适合事件驱动多代理，但没有查到与 Temporal 等价的可恢复 timer、租约/公平队列、版本化重放保证；且该分支已停止维护。[Architecture](https://microsoft.github.io/autogen/stable/user-guide/core-user-guide/core-concepts/architecture.html) · [Distributed Agent Runtime](https://microsoft.github.io/autogen/dev/user-guide/core-user-guide/framework/distributed-agent-runtime.html)
- **Worker/进程生命周期**：standalone 是进程内 runtime；distributed 的 host 管理 worker 连接/消息路由，worker 承载 Agents 与生命周期；它不会自动为 APR 提供容器/OS 沙箱、持久卷或跨集群调度。
- **可观测性**：官方支持 OpenTelemetry tracing（Agent/Tool spans，统一 OTel 后端，如 Jaeger/Zipkin；遵循 GenAI semconv，当前开发中）与 Python logging；属于 tracing/logging，不是持久审计和审核账本。[Tracing and Observability](https://microsoft.github.io/autogen/stable/user-guide/agentchat-user-guide/tracing.html)
- **许可证与官方链接**：**代码 MIT**（[LICENSE-CODE](https://github.com/microsoft/autogen/blob/main/LICENSE-CODE)，Copyright Microsoft Corporation）；**仓库文档/其他内容 CC-BY-4.0**（[LICENSE](https://github.com/microsoft/autogen/blob/main/LICENSE)）。README Legal Notices 对二者分别授权；不能只看到 GitHub 根 LICENSE 是 CC-BY 就误判代码不是 MIT，也不能把文档当 MIT。官方仓库已归档；技术文档 [AutoGen docs](https://microsoft.github.io/autogen/stable/) 仍在线但可能不再维护。
- **对 APR 的判断**：**不适合**作为新建生产依赖/核心运行时：已归档、无安全修复、官方不建议生产。**只适合借鉴**actor/topic 订阅消息模型和手工快照设计。若现有代码已经用 AutoGen，应隔离适配层、固定依赖与许可证扫描，并评估迁移到官方继任者；不要基于 experimental distributed runtime 设计关键路径。

### 1.9 OpenAI Agents SDK：成熟轻量的 agent loop 与暂停/恢复状态，不是外层 durable orchestrator

- **定位**：轻量代理 SDK：Agents（指令/工具）、工具/Agents-as-tools、Handoffs、Guardrails、Sessions、内置 Runner loop、Tracing。官方定位为 Python 优先、少抽象，同时提供沙箱/Realtime 等扩展；核心执行仍在应用内。[Overview](https://openai.github.io/openai-agents-python/) · [Running agents](https://openai.github.io/openai-agents-python/running_agents/)
- **持久化模型**：两层不同：① Sessions 保存**会话历史**（对话/工具结果，用于下一轮上下文；内置 SQLite、AsyncSQLite、Redis、SQLAlchemy、MongoDB、Dapr、OpenAI Conversations 等，存储历史不是调度状态）；② **RunState** 是暂停运行的持久边界：可序列化待审批的 tool call、参数、model responses、审批决定等，支持 to_json/from_json、to_string/from_string 存入数据库/队列后恢复。官方明确 RunState 不认证快照，必须来自可信存储或经完整性/所有权校验；并发/重放提交要用存储原子 owner-checked transition 防同一快照恢复两次。[Sessions](https://openai.github.io/openai-agents-python/sessions/) · [Human-in-the-loop](https://openai.github.io/openai-agents-python/human_in_the_loop/) · [Run State API](https://openai.github.io/openai-agents-python/beta/ref/run_state/)
- **恢复机制**：Runner 循环模型调用/Tool/Handoff 直到最终输出；max_turns 限制回合。暂停审批时 result.to_state()，approve/reject 后用 Runner.run(agent,state) 恢复；session 相同 ID 才能续对话。**RunState 解决暂停后的执行现场，不自动提供进程守护、多 worker 租约或任意工具调用的 exactly-once**：官方 HITL 文档明确说明外部副作用与保存的状态不是同一原子操作；应对有后果的工具使用稳定幂等键交给目标系统原子去重，若无法保证则对账，结果不确定应记录 unknown 而不是自动重放。真正跨长等待/重启的编排，官方 Running agents 把集成列为外部 durable orchestration：Airflow、Dapr、Temporal、Restate、DBOS。[Running agents — durable execution integrations](https://openai.github.io/openai-agents-python/running_agents/) · [Human-in-the-loop — durable state and reconciliation](https://openai.github.io/openai-agents-python/human_in_the_loop/)
- **调度/并发/事件驱动**：应用内 async Runner，可并行启动多个 run；Handoff 在同 run 内切代理；嵌套 Agent.as_tool 的审批汇总到外层 RunState。无分布式任务队列/worker 池/cron/lease；调用方负责 worker 进程、并发限额、会话生命周期；官方提醒同一 session 要等被中断 run 结束，避免第二 run 写入错序历史。适合被外层调度器当 worker 调用。
- **Worker/进程生命周期**：SDK 不自带持久 worker daemon；本地进程退出即本地执行结束，只有显式保存的 RunState/Session 可再加载。Sandbox agents 提供隔离工作区、可恢复 sandbox sessions，但主要仍是专门执行环境和会话生命周期，不等于分布式调度器。[Overview](https://openai.github.io/openai-agents-python/)
- **可观测性**：内置 tracing 默认开启，记录 LLM generation、tool call、handoff、guardrail、自定义事件，以 trace/span 形式默认送 OpenAI Traces，也可替换/追加 trace processor；默认包含敏感数据（trace_include_sensitive_data=True），文档说明导出队列/批次失败可能丢弃且 flush 返回不保证送达。对生产需把隐私、导出目的地和审计持久化单独设计。[Tracing](https://openai.github.io/openai-agents-python/tracing/)
- **许可证与官方链接**：**MIT**，[LICENSE](https://github.com/openai/openai-agents-python/blob/main/LICENSE)（Copyright 2025 OpenAI；2026-12-23 核查）；官方仓库 [openai/openai-agents-python](https://github.com/openai/openai-agents-python)（本文重点是 Python SDK；JS 仓未另核）。模型 API、OpenAI Traces 等服务另有商业条款。
- **对 APR 的判断**：**可直接采用**作 AI worker 内部的 turn/tool/guardrail/HITL 循环；RunState 与 session 可减少自研暂停审批和会话存储，尤其适合“人审工具调用”场景。**只适合适配**：外部调用方必须给它配任务调度、保存 RunState、审批认证/原子消费、副作用幂等/对账；不要用 Session 历史冒充 workflow 状态。**不适合**把它当跨机器持久任务系统；官方自身也把它与 Airflow/Dapr/Temporal 等搭配。

### 1.10 OpenAI Codex 公开运行时：开放 coding agent harness（Thread/Turn/Item 协议 + 本地沙箱）

- **定位**：开源 Codex harness 支撑 CLI、IDE、桌面等入口，也提供 Codex SDK 与 app-server 供嵌入；模型访问与托管服务另算。它负责模型循环、上下文、工具、沙箱、审批、流式事件、跨回合继续。明确把 Codex Web/Cloud 托管代理与本地开源 harness 区分开。[Codex as a platform](https://developers.openai.com/blog/codex-as-a-platform) · [openai/codex](https://github.com/openai/codex)
- **持久化模型**：三大原语 **Thread（会话）→ Turn（一次用户请求及后续工作）→ Item（消息、命令、文件改动、工具调用等）**；本地持久线程以 rollout 日志存储，可读/列/分页/归档/删除/恢复；thread/fork 可复制存储历史到新 ID，thread/resume 重开已有线程并追加 turn。持久化对象是对话/执行记录，不是任务队列的全局账本。[App Server docs](https://learn.chatgpt.com/docs/app-server) · [App-server README](https://github.com/openai/codex/blob/main/codex-rs/app-server/README.md)
- **恢复机制**：thread/resume 可接回已存线程并继续；官方 README 说明重连后会发当前 turn 未完成 item 的 item/started（含文本与最近命令输出），但 **replay 是 best effort**，若命令在 turn 结束后仍在跑，客户端可能收不到 item/started；这说明它是事件补发/用户界面重连，不是可靠的任务执行接管或任意工具 exactly-once。线程恢复与状态文件不能保证中断的外部命令恰好一次。所有外部操作仍需任务层幂等/对账。[Rejoining a running thread](https://github.com/openai/codex/blob/main/codex-rs/app-server/README.md)
- **调度/并发/事件驱动**：app-server 是双向 JSON-RPC 2.0（类似 MCP，默认 stdio 的 JSONL；另有 Unix socket 与标注 experimental/unsupported 的 WebSocket）：initialize → thread/start|resume|fork → turn/start → 流式 item/turn 通知 → turn/completed；支持 turn/steer、turn/interrupt、审批由服务端反向请求客户端（command/file/network approval）；thread/compact 触发历史压缩。没有多主机队列调度、全局公平性、cron/durable timer 抽象。[App Server docs](https://learn.chatgpt.com/docs/app-server)
- **Worker/进程生命周期与环境边界**：本地 Codex 进程运行 harness；工具/命令继承 OS 原生沙箱（macOS Seatbelt，Windows native sandbox / WSL2 等实现不同），常见模式 read-only、workspace-write、danger-full-access，默认网络关闭；sandbox 限制能自动做的事，approval policy 决定何时需人工/AI 审批。环境是一次线程/turn/任务的工作目录与权限边界，不是容器编排器；线程取消订阅后无订阅者会宽限期卸载。[Sandboxing](https://learn.chatgpt.com/docs/sandboxing) · [Agent approvals & security](https://learn.chatgpt.com/docs/agent-approvals-security) · [App Server](https://learn.chatgpt.com/docs/app-server)
- **可观测性/生产状态**：有流式 item/turn 事件、线程历史/readState、审批记录，便于 UI 与排障；官方 README 也记录 managed OpenTelemetry configuration 等企业配置。**生产成熟度的关键限定**：官方 MCP server 移除说明明确写 app-server 命令是 experimental and isn't supported for production workloads；虽然文档区分 stable API 与 experimental methods，仍不应把 app-server 当有生产 SLA 的通用编排基础设施。若要集成必须隔离适配层、固定版本并验证其支持边界。[Codex MCP server removal](https://learn.chatgpt.com/docs/mcp-server) · [App Server](https://learn.chatgpt.com/docs/app-server)
- **许可证与官方链接**：**Apache-2.0**，[LICENSE](https://github.com/openai/codex/blob/main/LICENSE)（2026-12-23 核查）；官方仓库 [openai/codex](https://github.com/openai/codex)。模型推理、ChatGPT/Codex 托管服务与开源组件不是同一许可/部署对象。
- **对 APR 的判断**：**可直接适配**为 coding/文件交付类 AI worker 的开源 harness：本地沙箱、审批、工具执行、线程续接成熟，能减少自研 agent loop。**只适合借鉴/受控集成**：Thread/Turn/Item 事件模型、反向审批请求、沙箱边界值得借；app-server 不应成为 APR 唯一真相源或核心 durable scheduler，必须套外层持久任务/交付审核与幂等/对账。**不适合**需要多租户公平调度、长等待 timer/signal、严格持久恢复的通用任务；也不要把“resume 线程”营销成任务可恢复。

### 1.11 DeepSeek Harness：事件溯源 Session + 工具/审批/子代理运行时；公开为开发者预览

- **定位**：DeepSeek 开源的 agent harness，基于 Cordis 插件架构；模型适配器、工具注册表、Session 日志、agent loop 等均可替换。官方 README 标 **developer preview**，明确会有兼容性破坏；SAFETY 文档称 experimental、未做安全审计、不应视为 secure/production-ready。它是可嵌入的 agent 执行壳层，不是分布式工作流服务。[DeepSeek Harness README](https://github.com/deepseek-ai/deepseek-harness) · [SAFETY](https://github.com/deepseek-ai/deepseek-harness/blob/master/SAFETY.md) · [Architecture](https://github.com/deepseek-ai/deepseek-harness/blob/master/docs/architecture.md)
- **持久化模型**：Session 是**追加式、类型化 SessionEvent 日志**，是 Agent 全部交互历史的事实源；LLM 消息历史由日志投影而来，不另存一份。事件覆盖 turn/step、用户/助手消息、assistant attempt、tool 调用/结果、compaction、inbox claims 等；“model-visible means logged”。官方公开两种持久化后端：JSONL（逻辑追加日志，默认带校验的拼接 Zstandard 帧，也可 raw lines；原子物化、按批 fsync、首次新追加前截掉 torn tail）；SQLite（每事件一行、seq/type/time 列，载荷默认 Zstd 压缩，索引元数据、前驱链接的 Segments、派生表）。另有 Session 格式版本/迁移与类型指纹记录；compaction 仅是隐藏旧条目、不删除历史日志。[Session](https://github.com/deepseek-ai/deepseek-harness/blob/master/docs/subsystems/session.md) · [Persistence](https://github.com/deepseek-ai/deepseek-harness/blob/master/docs/subsystems/persistence.md) · [Compaction](https://github.com/deepseek-ai/deepseek-harness/blob/master/docs/subsystems/compaction.md)
- **恢复机制**：resume 打开写句柄，对未关闭 turn 通过追加 ordinary batch 修复：补未答 tool error、关闭 opening step、追加 synthetic turn/end interrupted，再恢复 Session；不截断已持久化的有效事件。已记录开始但没有结果的工具得到 **TOOL_OUTCOME_UNKNOWN / 结果未知**；文档明确只允许对只读/幂等操作自动重试，可能有副作用的必须先检查外部状态或询问用户。**这是“承认未知、不伪造 exactly-once”的成熟语义，很值得 APR 学习。**[Persistence — Crash recovery](https://github.com/deepseek-ai/deepseek-harness/blob/master/docs/subsystems/persistence.md) · [Agent loop — recovery results](https://github.com/deepseek-ai/deepseek-harness/blob/master/packages/core/agent-loop/README.md)
- **明确限制**：根上下文关闭时若 Agent 仍活跃，最后的 turn/end 可能只在内存未落盘；已经关闭但历史上未补结果的一致性记录不会由失败恢复重写；**没有内置 turn budget**，只能靠取消/扩展生命周期策略限制失控 loop；这些是 APR 不能直接照搬为生产保证的现实缺口。[Agent loop — Known Limitations](https://github.com/deepseek-ai/deepseek-harness/blob/master/packages/core/agent-loop/README.md)
- **调度/并发/事件驱动**：单个 Agent driver 从 inbox 领取输入推进 turn/step；工具批默认 maxParallelToolCalls=10，可设 1 串行，实时修改下一批生效。Subagent 树有容量上限（running/limit）；本地 child 有持久 Session 和至多一个 live activation，spawn 给新上下文、fork 继承父已完成对话，支持冷恢复、精确调用者 inbox。Agent Teams 提供共享任务 DAG（完整快照事件、revision CAS、blockedBy 无环）和可选的模型工具。**但官方 team README 明确：单进程；无 worktree、远程成员、合并或文件系统锁；writeScopes 仅建议性且 Bash/格式化器/生成器可绕过；没有自动 ownership release；通知只到 live local members，冷成员不自动恢复；成员变更等不自动唤醒空闲成员。** 所以它不是跨角色供需/真实并发调度的完整答案。[Agent loop](https://github.com/deepseek-ai/deepseek-harness/blob/master/packages/core/agent-loop/README.md) · [Subagent subsystem](https://github.com/deepseek-ai/deepseek-harness/blob/master/docs/subsystems/subagent.md) · [Agent Teams README](https://github.com/deepseek-ai/deepseek-harness/blob/master/packages/team/agent-team/README.md)
- **Worker/进程生命周期与环境隔离**：Agent 在 Host 内由 AgentHandle/dispose 管理；外部 subagent provider（Codex/Claude Code/ACP/DSH SDK）各给一次执行句柄，不会自动变成多轮；工具执行管线有 hooks、权限、sandbox seam、approval one-shot；沙箱/工作区由 provider/配置决定，不是内置集群调度器或 OOM 隔离系统。DSH 官方 SAFETY 也说明 sandbox/approval 不能保证隔离，不应作为不可信工作负载的唯一安全控制。
- **可观测性/内存边界**：Session 日志可导出、投影、重放、fork、查看 transcript；compaction 保留 model context 可管理但不删历史事件，项目文档也记录 Session format 演进；**不等于 OOM 已被解决**。本目录并行稳定性审计（本报告未复验）记录了 DSH Desktop 的宿主 V8 OOM 与投影缓存累积问题，正说明会话级持久化不能替代进程/缓存生命周期治理。可观测性若要达生产级，需外层收集日志、内存/队列/进度与业务验收指标。[Session](https://github.com/deepseek-ai/deepseek-harness/blob/master/docs/subsystems/session.md) · [并行稳定性研究](./dsh-stability.md)
- **许可证与官方链接**：**MIT**，[LICENSE](https://github.com/deepseek-ai/deepseek-harness/blob/master/LICENSE)（Copyright 2026 DeepSeek；2026-12-23 核查）；官方仓库 [deepseek-ai/deepseek-harness](https://github.com/deepseek-ai/deepseek-harness)、[官方文档站](https://deepseek-harness.github.io/deepseek-harness/)。只读核对本会话安装的 Desktop 清单：其 package.json 为 dsh-desktop-next 2.0.29-next、private: true、license MIT，依赖 @deepseek-ai/dsh 0.3.0-rc.3；**这是本地桌面分发版本，不等于上游仓库当前发布版本**，分析以上游公开文档为主。
- **对 APR 的判断**：**可直接嵌入/适配**作 AI worker harness（它的 event-sourced session、上下文压缩、工具权限/审批、fresh/fork 子代理语义很有价值）；**可借鉴**追加日志 + fsync/torn-tail 修复、interrupted 补齐、TOOL_OUTCOME_UNKNOWN、model-visible 日志可重建。**不适合**作为 APR 唯一持久任务调度器/审批真相源：没有分布式队列、租约、公平性、自动 ownership 释放、turn budget 或 OOM 隔离；而且 developer preview、格式与 API 变更风险高。若复用其代码，建议只通过稳定适配层/固定提交或版本，不把内部 Session/DB 格式当 APR 公共契约。

---

## 2. 横向比较与 APR 最小依赖选型

### 2.1 横向对照表

| 系统 | 核心层次 | 持久事实 | 崩溃/重试语义 | 并发、动态性与产能限制 | 对 APR 的采用判断 |
|---|---|---|---|---|---|
| **Temporal** | 持久执行平台（服务 + SDK worker） | 事件历史 + 任务队列 + 定时/信号状态 | 重放重建；Activity 超时重试；需显式处理不确定性/版本 | 任务队列/Worker；长等待、定时器、signal/update；Continue-As-New 限历史 | **直接采用外层**：多主机、高可靠、长等待；不解决审核/有效产出 |
| **Prefect** | Python 工作流编排 | DB 中运行状态/日志/部署/事件；任务结果缓存 | 任务/flow 重试；事务按 cache key 去重；flow 重试可从头 | Worker/work pool/queue、task runner、事件自动化和限额 | 轻量 Python 编排可采用；不替代确定性持久引擎 |
| **Dagster** | 资产/数据编排 | run/event log、物化、code/data version、asset check | op/run 重试，FROM_FAILURE/资产记录续跑；run monitoring | run queue/pools/op limits；资产/检查条件自动触发；阻塞式 checks | 资产型 APR 可直接采用；最值得借鉴交付物版本/门槛 |
| **Airflow 3** | 批处理 DAG 编排 | metadata DB、task/run 状态、DAG version；3.3+ Task State Store | task/run 重试；Resumable/Deferrable 算子可重连外部作业 | Scheduler/Executor/Triggerer；Pools；dynamic task mapping；事件触发的 DAG | 可用于批量任务；不适合作为细粒度 agent 回合核心 |
| **Celery** | 消息任务队列 | broker 消息、可选 result backend | 默认执行前 ACK；acks_late 才可能重投；任务幂等责任在应用 | 进程池、prefetch；Canvas group/chain/chord；Beat；内存回收选项 | 仅作扇出传输层适配；不是工作流真相源 |
| **Ray** | 分布式 AI/ML 计算运行时 | 内存对象存储、对象 owner/lineage；无持久工作流历史 | lineage 重算、task 重试；owner 死亡不恢复；actor/任务语义分级 | 资源调度、Actor、placement group、对象溢写/OOM monitor；Workflows 已移除 | 采用为算力/GPU/Actor 底座；不承担任务/审核持久化 |
| **LangGraph** | Agent 图运行时 | 线程检查点（每 super-step）、pending writes、Store、interrupt state | 未完成节点重跑；成功兄弟分支复用；节点至少一次；外部副作用需幂等 | super-step 并行、Send 动态 fan-out、subgraph、max_concurrency、retry/timeout | 可直接采用作 Agent 工作流/HITL；外层持久任务/交付账仍归 APR |
| **AutoGen** | 多代理消息/Agent 框架（已归档） | 手工 save_state/load_state 快照；对话记忆 | 快照恢复，无自动 durable workflow；distributed 曾 experimental | Actor/pubsub topic、本地/分布式 runtime；已无维护 | 不推荐新采用；借鉴消息模型，迁移继任者 |
| **OpenAI Agents SDK** | Agent loop SDK | Session 历史 + 可序列化 RunState（暂停/审批） | 暂停可恢复；副作用幂等/对账由应用负责；外层 durable orchestration 外接 | 应用内 async loop、handoff、guardrails；无 worker 队列/公平调度 | 可直接用于 AI worker；不单独承担 durable scheduler |
| **OpenAI Codex 公开运行时** | 本地 coding agent harness | Thread/Turn/Item + rollout 日志 | thread resume；事件 replay best effort；非任务级恢复保证 | app-server JSON-RPC + 审批 + OS 沙箱；app-server 不支持生产工作负载的官方告警 | 可适配为 coding worker；不选为通用持久引擎 |
| **DeepSeek Harness** | 开源 Agent harness（开发者预览） | 追加式 SessionEvent；JSONL Zstd/SQLite；compaction 不删历史 | 补 interrupted closers、记录 TOOL_OUTCOME_UNKNOWN；不自动重试不确定操作 | inbox、工具批并发、subagent fresh/fork/容量；Teams 单进程、advisory scopes | 可嵌入/借鉴事件日志与未知语义；不承担集群调度/OOM 隔离 |

### 2.2 SQLite + 自研确定性调度器是否合理？

**结论：作为单机、本地优先、有限并发的 APR 最小控制面是合理的；作为“通用持久执行引擎”则名不副实。** 与本目录并行只读审计摘要（本报告未复验）相对照，APR 已有 SQLite 任务/租约/预算/产物模型，但审计列出的租约校验和完成幂等竞态，正是“有表结构”与“有可靠保证”之间的差距。它的合理性来自范围约束，而不是 SQLite 能神奇提供 Temporal 的保证。Temporal 自己明确警告 SQLite 只应用于开发测试；这说明 SQLite 可以是某个单机产品的持久库，但不能据此宣称有了 Temporal 级多节点持久性。

若保留 SQLite 路线，最低限度应把以下契约写进设计与测试，而不是停在表名/功能描述：

1. **一个短事务决定一个状态转换**：领取、完成、失败、审核决定、重试都应通过单条事务 CAS（带 expected revision/status/lease token）提交；外部 I/O、模型调用、文件写入不能放在持锁事务中。事务外先读再无条件 UPDATE 会产生多进程竞态，并行审计已指出这类风险（[production-db-evidence.md](./production-db-evidence.md)、[netem-control-plane.md](./netem-control-plane.md)）；修法是条件更新并检查 affected rows，而不是假定“单进程通常不会交错”。
2. **租约 + 心跳 + fencing**：lease 到期只是恢复信号，不是“原 worker 已经死了”的证明。所有完成提交要带 lease token/单调 fencing token；旧 worker 在租约被回收后不能再写结果或 usage。heartbeat 必须对当前 owner 条件更新。长于 lease 的子任务需要续租和可观测 last_heartbeat；没有心跳时 lease 不等于安全恢复。
3. **未知结果是一等状态**：若工具/模型调用可能已发包但未收到提交结果，不能静默回 pending 重跑有副作用操作。应记录 outcome_unknown/attempt unknown，按工具幂等键、供应商查询/对账或人工确认决定是否重试；只读/幂等操作可自动重试。DSH、Agents SDK、LangGraph、Temporal Activity 文档都指向同一结论。
4. **入队/完成接口幂等**：重试“提交完成”必须由服务器返回原结果（或以相同 idempotency key 查询），不能抛冲突后让 worker 再猜；usage/artifact 写入要去重并按 (task, revision, attempt) 唯一约束；否则重复请求会污染账本。租约 API 也必须防 ABA/旧 token。
5. **有界队列、预算与背压**：不只是全局 maxConcurrent；角色/模型/工具/租户应有独立容量与队列上界，下游慢时上游要被明确挡住或降级，而不是无界 pending/无界内存增长。预算是准入与运行中的双重约束，不是事后记账。没有阈值的 budgets 等于没有预算。
6. **交付物与审核在状态机内**：产物按内容 digest 固定版本；审核记录绑定 digest、workflow/schema 版本、必要输入哈希、审阅者和时间；通过后任何修改都生成新版本并触发必要的增量复审。审核必须由独立角色/独立上下文执行，AI 审核结果本身是证据/建议，不应由被审 worker 自签通过。
7. **上下文/进程/缓存生命周期分离**：模型上下文（Session/checkpoint）与调度控制面分开；大内容放 CAS/对象存储，DB 存引用；每个 attempt 使用独立进程/工作区或受控复用，并设内存上限、并发上限、TTL、清理与残余文件回收。DSH 并行审计的 V8 OOM 说明单靠 Session 日志/压缩不能治理宿主进程缓存和堆增长。
8. **可验证性**：在任意 kill point 注入崩溃，重复投递/旧 worker 迟到/心跳丢失/磁盘满/SQLite busy/模型超时，验证不丢不重不错绑；备份/PITR/恢复演练；监控并证明有界时间恢复。没有这些测试，只能叫“有任务表的调度脚本”。

**何时应改用 Temporal（或同类持久执行服务）**：出现下列一两个硬需求时就应认真评估，而不是继续把 SQLite 调度器补成 Temporal：

- 需要多主机/多可用区高可用、跨节点接管，SQLite/单机写入成为可用性/吞吐瓶颈；
- 需要可靠的长等待（小时/天/周）：timers、durable sleep、外部 signal/update、审批等待不占 worker slot，并且需要版本化变更仍能重放；
- 需要强一致地把“模型调用 → 结果持久化 → 下一步决策”的复杂控制流从任意进程崩溃中自动续跑，且团队不愿承担自研协调协议/一致性测试的持续成本；
- 工作流数量/并发/公平排队/优先级/多语言团队增长到需要专用 task routing、Worker Versioning、搜索可见性、命名空间隔离与运维工具；
- 需要跨服务 saga/补偿、严格超时和可审计的逐步重放。

**不要误用阈值**：只是“任务表变长”“想显示漂亮 DAG”“AI 代理想暂停等审批”并不自动要求 Temporal。LangGraph/Agents SDK/DSH 能承接 worker 内部状态；Dagster 可接资产质量；单机范围继续用 SQLite 更简单。Temporal 不会提供 APR 的产物模型、审核独立性和有效产出度量，迁移后这些仍要自建。

### 2.3 应直接采用、借用还是避免重造

- **直接采用/部署（按场景）**：Temporal 当外层持久编排成为刚需；Dagster 当交付物是数据资产且需要资产图/检查；Ray 当需要分布式 GPU/对象/Actor 算力；LangGraph 或 OpenAI Agents SDK 作为 worker 内 agent loop/HITL（按技术栈与模型生态选择）；OpenAI Codex 作为本地 coding worker 的 harness（隔离 app-server 预览风险）；DSH 作为可嵌入的开源 harness（固定版本并隔离预览变更）。Celery/Prefect/Airflow 仅在各自匹配的队列/批调度场景采用，不叠加成核心多套真相源。
- **优先借鉴协议/算法，不必复制实现**：Temporal 的“确定性控制流与副作用 Activity 分离 + 重放结果 + Continue-As-New + 版本固定”；LangGraph 的 super-step/pending writes/节点的至少一次语义与 interrupt resume；DSH 的追加事件日志、model-visible means logged、修复式 resume、TOOL_OUTCOME_UNKNOWN、compaction 仅改投影不改历史；Agents SDK 的 RunState 可信存储/原子 owner-checked 消费、稳定幂等键/对账；Dagster 的 code/data version、物化记录、blocking quality checks；Ray 的引用计数/对象溢写/内存 monitor/cgroup 隔离；Airflow 的 Task State Store/Deferrable。无需为了一个概念先引入整个平台。
- **避免重造**：通用分布式共识、高可用任务队列、长期 timer/signal 重放、跨语言 workflow 版本迁移（交给 Temporal 类）；GPU/分布式对象调度与溢写（交给 Ray/K8s）；通用 LLM 工具执行循环、handoff、基础 guardrail、会话存储（优先复用成熟 SDK/harness）；数据血缘和资产检查（若资产型，优先 Dagster）；OS 沙箱隔离/审批边界（借 Codex/DSH provider，而非自写伪沙箱）；OpenTelemetry 收集/存储/查询（用标准后端）。只有在这些依赖无法满足单机轻量/嵌入限制时才做最小子集。

---

## 3. 七个关键问题的证据、成熟度与 APR 不能宣称原创的部分

### 3.1 持久工作流

- **成熟证据**：Temporal 以 Event History 重放 Workflow、用 Continue-As-New 允许长期运行并刷新历史；LangGraph 每 super-step 检查点并保存 pending writes，失败从最后成功步骤续起；DSH 用追加式 SessionEvent + JSONL（fsync、原子物化、torn-tail 修复）/SQLite 持久化，resume 补 interrupted 结束并保留结果；Airflow 3.3 Resumable Tasks + Task State Store；Agents SDK RunState 把暂停/审批现场变可序列化状态；Dagster/Prefect 有运行/结果持久化与重试。证据见前文各节官方链接。
- **未完全解决/边界**：恢复粒度不同：确定工作流重放（Temporal）、super-step 检查点（LangGraph）、Session 事件重建（DSH）、任务/外部作业重连（Airflow）、暂停现场（Agents SDK）不能互换营销。AI 行动多为非确定性、外部副作用；不能把任意 Python 进程内存或外部 API 调用回滚。DSH 自己的 README 还列 root shutdown 最后 turn/end 可能未落盘、无 turn budget 等限制；Ray Core 没有持久工作流，旧 Workflows 已移除。
- **APR 结论**：可以自建**范围明确的**事件/状态机持久化与恢复，但必须声明它属于哪一种语义（任务重试、检查点续跑还是完整重放），并通过故障注入验证。**“持久工作流/可恢复”本身不是原创贡献**；Temporal、LangGraph、DSH、Airflow 等已充分覆盖相关模式，APR 的新意只能在领域绑定与实证。

### 3.2 幂等与故障语义

- **成熟证据**：Temporal Activity“运行或超时”保证+重试，超时导致再次执行，需幂等；LangGraph 明确重试节点是 at-least-once，外部副作用不在数据库事务内；DSH 对已开始无结果工具标 TOOL_OUTCOME_UNKNOWN，不自动重试不确定操作；Agents SDK 要求稳定幂等键交给目标系统原子去重，否则对账并把未知当未知；Celery 默认提前 ACK 避免重复但可能丢，acks_late 允许重投并可能重复，要求任务幂等；Ray lineage 重算假定确定性/幂等，actor task 默认至多一次/可配置至少一次；Prefect 事务/缓存按结果地址至多执行一次但非跨系统恰好一次。
- **未完全解决/边界**：**通用跨系统 exactly-once 不存在**。APR 必须给每种工具/动作定义幂等策略：只读可重试；可去重写入用目标端 idempotency key；不可去重则有 outbox/saga/补偿或人工对账。状态提交和外部副作用无法靠单次数据库事务原子化；必须接受“两阶段/不确定窗口”，并让调度器不静默重复有后果动作。这是每个系统都把责任交还应用的部分。
- **APR 结论**：如果 APR 实现并强制执行“按动作类型的幂等合同 + unknown 状态 + 对账/重试决策 + 审计证据”，这是有价值的**领域安全语义**；但幂等键、至少一次、补偿、结果未知这些概念本身均为成熟实践，不能宣称发明。并行审计提示 APR 现有 complete/fail 幂等与租约竞争需先修，说明工程落地比概念更重要。

### 3.3 版控 Artifact + 审核绑定

- **成熟证据**：Dagster 已有 code_version/data_version、资产物化、AssetCheck 结果 severity/blocking，ERROR 失败时下游不执行；Airflow 3 DAG bundle 版本固定 run 使用的代码；Temporal/LangGraph 有工作流代码版本/重放兼容与 checkpoint/thread 版本；Agents SDK RunState 保存 tool-call approvals（包含人工决策、待处理调用、参数）；DSH compaction/persistence 记录内容、工具结果与摘要变更并可按事件重放/fork；Git/OCI 类内容寻址为业界通用（本文未另核其官方资料）。
- **未完全解决/边界**：现有系统的“版本”多半是代码/工作流/资产物化或工具调用审批，不等同于“**交付物内容 digest ↔ 独立审核结论 ↔ 执行尝试/工作流版本/输入证据**”的统一强绑定。Dagster asset check 最接近，但针对数据资产且 check 执行属于同一编排模型；Agents SDK 审批是运行时 tool-call permission，非跨修订的交付验收；DSH 日志不含业务级“交付过审”规则。APR 真正需要自己定义的是审核对象、角色独立性、能证明的输入/模型/工具版本、部分修订后的增量复审和任何修改使旧批准失效的规则。
- **APR 结论**：**不能声称“版本控制、资产血缘、质量检查门、人工审批”原创**；Dagster/LangGraph/Agents SDK/DSH 已有可引证实现。可争取的差异化是：把上述绑成 APR 领域内不可伪造/可重放的交付生命周期（digest 级审批、审核人独立性、版本失效与复审、交付验收状态机），并用对真实返工/漏检率的效果证明。若只是存几个 JSON 哈希+status 字段，仍是集成已有模式。

### 3.4 跨角色供需背压与动态工作流

- **成熟证据**：动态工作流已有 Airflow Dynamic Task Mapping、LangGraph Send、Temporal Child Workflow/Signal、Prefect .map()、Celery Canvas；容量/背压已有 Temporal Task Queue/Worker 容量、Dagster pools/run queue/op limits、Prefect work queue concurrency、Celery prefetch/concurrency、Ray 资源调度/placement groups、LangGraph max_concurrency、DSH subagent running/limit 容量。Airflow/Prefect/Dagster 还提供事件/资产/条件触发与优先级。
- **未完全解决/边界**：这些多是**执行容量和静态/半静态配额**，不是“审核方产能—生产方待处理—复审需求”的跨角色供需系统：不能自动决定哪些候选值得生成、应为下游审核预留多少并发、何时因审核积压而停止上游、任务优先级如何在质量/交付期限/成本间变化。APR 若需要由下游审核负载反向约束上游生成、按内容/修订级别动态拆单与优先补位，需要自建需求信号/信用/准入。DSH Agent Teams 虽有共享任务 DAG、CAS 与 writeScopes，但官方明确单进程、建议性写作用域、无自动 ownership release，不能冒充通用跨角色背压。并行研究也指出运行时已有预算/队列字段不等于真实生效的背压，需看是否准入和运行中持续执行。
- **APR 结论**：动态 fan-out、池/队列限流、事件触发均非原创；若 APR 的差异化是**跨角色供需闭环**——审核/下游产能信号驱动上游准入、背压、补位与优先——这可能是真差异点，但必须定义“需求/信用”如何测量、如何防止死锁/饥饿、如何与幂等和未知结果交互，并展示比简单 maxConcurrent 更好的有效产出。不要用“有任务 DAG/并发上限”宣称该创新已经成立。

### 3.5 Agent 上下文隔离与环境生命周期

- **成熟证据**：LangGraph thread/checkpoint + 独立 Store、subgraph 各自 checkpoint 命名空间；DSH spawn 给新上下文、fork 才继承父已完成回合，每个本地 child 有持久 Session 与独立 activation，并有 subagent 容量限制；Codex 为每个线程/任务设 cwd、sandbox mode、approval 与 OS 原生沙箱；Agents SDK Session 绑定会话、RunState 绑定单次暂停运行，并已提供 Sandbox agents/可恢复 sandbox sessions；Ray 以 actor 生命周期/placement group/cgroup v2 资源隔离管理进程与环境；AutoGen 当时支持多 worker 但已归档且实验性。
- **未完全解决/边界**：模型上下文隔离 ≠ 文件系统/进程/网络真正的安全隔离。多数框架的上下文管理默认只在应用进程内，环境生命周期、磁盘/临时文件清理、凭据最小权限、依赖可复现、模型/工具配置版本、跨租户残留与 OOM 都需外层执行器/容器/runner 负责。DSH SAFETY 明确不保证沙箱隔离且未安全审计；Codex 沙箱按 OS 实现有差异；LangGraph thread 不隔离文件系统/进程；Agents SDK RunState 不认证快照。YAML/JSON prompt 里“不要读别的文件”也不是安全边界（并行审计已记录类似风险）。
- **APR 结论**：**“独立上下文/沙箱/可恢复工作区”已有成熟先例，不能宣称原创**。APR 可整合成熟 sandbox/provider 或 Codex/DSH worker，把每个 attempt 绑定独立工作目录、环境版本、权限和 TTL，并度量隔离/清理是否真发生；这部分应优先复用而不是自写一套不完整沙箱。

### 3.6 无界缓存与 OOM 治理

- **成熟证据**：Ray 给出系统级方案：对象存储有界且溢写磁盘、引用计数 pin、memory monitor 基于阈值杀 worker、较新版本 cgroup v2 资源隔离；Celery 有 prefetch 调整、max_memory_per_child/maxtasksperchild 回收；Temporal 有 payload/history 限制和 Claim Check 外置大载荷、Continue-As-New 限历史；LangGraph 官方警示 checkpoint 无界增长并提供可选 prune 接口；DSH compaction 缩小模型上下文但**保留历史日志**；Agents SDK Sessions 有裁剪/压缩/加密/TTL（文档列 Encrypted/TTL、Compaction 等实现）但默认仍取决于调用方选型和配置；Codex 有 thread compaction。
- **未完全解决/边界**：AI 运行时的独特 OOM 源是模型上下文/工具结果/轨迹/embedding 与运行中 agent 框架的进程内缓存叠加，没有一个系统自动替 APR 决定保留策略；DSH 并行审计显示 Desktop 宿主 V8 堆因 session_projcache 只增不减、启动全量常驻 Map 而 OOM，而外层 supervisor 仅把进程切成有界 chunk、归档缓存不是修上游泄漏（本报告未复验，见并行报告）。SQLite/文件日志“落盘”不等于内存有界，也不等于存储无界增长被治理。
- **APR 结论**：**内存有界、对象溢写、cgroup、历史/载荷上限都是成熟实践，不能宣称原创 OOM 治理**。APR 若做，应是按层的保留/淘汰/Fencing 规程：调度队列和事件日志有界并支持归档；大内容不塞 SQLite/消息；每个 worker/宿主设堆/进程硬上限；项目采用独立有界宿主/分块回收只是已知的进程隔离模式，要定位为工程加固，并验证长期稳定/是否仍会泄漏。可差异化的仅是“AI 工作负载的生产级、可验证 OOM 回归与资源/质量账”，不是发明有界缓存。

### 3.7 真实并发与有效产出度量

- **成熟证据**：执行并发度/资源利用率：Celery worker 并发/prefetch、Prefect task runner/limits、Airflow executor/pools、Dagster max_concurrent/pools/run queue、Ray CPU/GPU/Actor 资源调度与溢出指标、Temporal worker/task queue、LangGraph max_concurrency、DSH maxParallelToolCalls/subagent capacity。运行质量：Dagster asset checks（通过/失败/严重度）、Airflow metrics、Prefect events/artifacts、Temporal metrics、Agents SDK/LangGraph tracing/evals、DSH session telemetry、Codex event stream。
- **未完全解决/边界**：这些系统把“任务完成/运行成功、耗时、重试、资源用量、并行分支”测得很清楚，但**不定义 APR 的有效产出**：一个模型输出被写出不等于通过独立审核，更不等于最终被接受且无需返工。并行运行 20 个 agent、启动更多子会话、完成更多 task 可能只是增加返工/重复/未知结果；真正应测的是“每单位墙钟/算力/token 的过审且最终接受交付物数量”，以及首轮通过率、审核拒绝原因、修订返工率、租约过期/重复/未知率、队列等待、端到端交付周期、每有效交付成本。现有工具可作为数据源，但不能替 APR 定义和证明。
- **APR 结论**：**并发/maxConcurrency/执行吞吐本身不构成差异化**，成熟系统远超 APR 单机自研。若 APR 想证明“真实有效产出”，应是领域度量与实验：预注册交付验收规则、把审核结果绑定 digest、区分 attempted/completed/accepted、跟踪返工与 unknown、对比基线（如纯并行 vs 下游驱动的有界补位）。**“有效产出度量框架”可以是 APR 的真正贡献**，但只有实际测量到接受率/成本改善并公开口径后才成立，而非口号。

---

## 4. 许可证、归属与复用条件

### 4.1 许可证核查表（2026-12-23 从官方文件读取）

| 项目 | 核心许可证 | 官方许可证/归属文件 | 备注 |
|---|---|---|---|
| Temporal Server | **MIT** | [temporalio/temporal LICENSE](https://github.com/temporalio/temporal/blob/main/LICENSE) | 版权行 2025 Temporal Technologies、2020 Uber；Python SDK 也 MIT；Temporal Cloud 商业 |
| Prefect | **Apache-2.0** | [PrefectHQ/prefect LICENSE](https://github.com/PrefectHQ/prefect/blob/main/LICENSE) | 标准 Apache License 2.0；Prefect Cloud 另行商业 |
| Dagster | **Apache-2.0** | [dagster-io/dagster LICENSE](https://github.com/dagster-io/dagster/blob/master/LICENSE) | OSS，默认 master；Dagster+ 商业 |
| Apache Airflow | **Apache-2.0** | [apache/airflow LICENSE](https://github.com/apache/airflow/blob/main/LICENSE) | 根项目；providers/第三方包逐项核查 |
| Celery | **BSD-3-Clause** | [celery/celery LICENSE](https://github.com/celery/celery/blob/main/LICENSE) | Copyright 2017–2026 Asif Saif Uddin, core team & contributors 等；Flower/brokers 独立许可 |
| Ray | **Apache-2.0** | [ray-project/ray LICENSE](https://github.com/ray-project/ray/blob/master/LICENSE) | Anyscale 商业平台单独条款 |
| LangGraph | **MIT** | [langchain-ai/langgraph LICENSE](https://github.com/langchain-ai/langgraph/blob/main/LICENSE) | Copyright 2024 LangChain, Inc.；LangSmith/平台服务另核 |
| Microsoft AutoGen | **代码 MIT；文档 CC-BY-4.0** | [LICENSE-CODE](https://github.com/microsoft/autogen/blob/main/LICENSE-CODE) / [LICENSE](https://github.com/microsoft/autogen/blob/main/LICENSE) | README 已归档；不可把根 docs LICENSE 当代码许可 |
| OpenAI Agents SDK | **MIT** | [openai/openai-agents-python LICENSE](https://github.com/openai/openai-agents-python/blob/main/LICENSE) | Copyright 2025 OpenAI；API/Traces 等服务另有条款；JS SDK 本文未另核 |
| OpenAI Codex | **Apache-2.0** | [openai/codex LICENSE](https://github.com/openai/codex/blob/main/LICENSE) | 本地 harness 开源；模型/托管服务独立条款 |
| DeepSeek Harness | **MIT** | [deepseek-ai/deepseek-harness LICENSE](https://github.com/deepseek-ai/deepseek-harness/blob/master/LICENSE) | Copyright 2026 DeepSeek；本地 Desktop 包清单也是 MIT 但为独立分发；插件/第三方工具另核 |

### 4.2 如果只引用文档、引用代码或直接依赖

- **仅阅读官方文档、在本项目独立实现思想**：不复制原文/代码片段即不触发其版权许可；仍应在设计/研究文档中如实引用来源和 URL，避免把已有机制表述为原创。本文即按此方式编写，没有 vendoring 或下载源码。
- **复制/修改 MIT 代码**：保留原版权和许可声明；在分发的副本/实质部分附 MIT 文本。可闭源/商业分发，但不得移除归属。Temporal、LangGraph、Agents SDK、DSH、AutoGen 代码等适用（注意 AutoGen 代码为 LICENSE-CODE 的 MIT，而非文档 CC-BY）。
- **Apache-2.0**（Prefect、Dagster、Airflow、Ray、Codex）：保留版权/专利/商标归属和许可文本；若仓库含 NOTICE 文件，分发时保留其相关声明；修改过的文件应带显著变更说明；专利授权含终止条件，商标权不随版权许可授予。新增代码并入时应保留 SPDX/第三方声明及 SBOM。
- **BSD-3-Clause**（Celery）：保留版权、条款列表和免责声明；不得用作者/贡献者名称为衍生产品背书。无 copyleft 义务，但同样必须保留归属。
- **CC-BY-4.0**（AutoGen 文档）：如复制大段文档内容，需署名、提供许可链接并注明是否修改；不适用于代码（代码走 MIT）。一般研究摘要引用短句并链接可减少此负担。
- **独立商业服务/商标/模型**：Temporal Cloud、Prefect Cloud、Dagster+、Anyscale、LangSmith/LangGraph 托管面、OpenAI API/Traces/Codex 托管、DeepSeek 模型服务等不自动受上述 OSS 许可覆盖；使用前另审服务条款、数据处理/隐私与费用。品牌名称只做事实性指称，不表示这些公司为 APR 背书。
- **依赖合规执行**：Python/Node/Rust 等传递依赖可能采用不同许可证（尤其可选 provider、沙箱、broker、缓存客户端），合并前生成 SBOM/许可证清单并人工审 copyleft/专利/网络条款；代码片段即使从官方文档复制也要记录来源。第三方插件、MCP server、模型权重可能另有条款。
- **APR 自身原创归属**：若借鉴 DSH/Temporal/LangGraph/Dagster 等设计，建议在 NOTICE/架构文档列“inspired by / references”与差异，避免宣传为首创；同时保存实现/测试/实验原始记录以支撑任何差异化主张。并行研究发现的既有实现说明，APR 先修正确性再讨论创新更可信。

---

## 5. 最终建议：APR 是否值得独立、差异化在哪里

### 5.1 坦率判断

1. **作为“另一个通用 durable workflow / task queue / agent SDK”，不值得独立重造。** Temporal 在持久执行、Ray 在分布式资源、LangGraph/Agents SDK/Codex/DSH 在 AI 工具循环与上下文的成熟度，均不是 APR 短期能超过的。把 SQLite 状态表、重试、租约、DAG、事件、checkpoints、HITL、sandbox、并发池重新命名为 APR 特色，既不原创，也会重复踩成熟项目已文档化的坑。
2. **作为面向特定交付物的“AI 生产运行时/领域控制面”，值得继续独立，但前提是做薄、做准、可测量。** APR 的真实问题不是“没有更多 agent 并发”，而是“大量执行中有多少产出被独立验收为有效，而且在崩溃/重复/长时运行时仍可追溯、可恢复、不返工”。这需要交付物不可变版本、审核 digest 绑定、修订与增量复审、角色产能/背压、未知结果治理和有效产出指标；这些组合比再写一个调度器更有独立产品价值。
3. **最小合理路线**：近期保留 SQLite + 确定性调度器作为单机控制面，**先补原子 CAS/fencing/心跳/完成幂等/unknown 语义/实际生效的预算/有界队列与保留策略**；worker 内复用成熟 harness/SDK，绝不重复实现模型循环/沙箱；产物放大内容到外部 CAS，DB 存 digest 与状态。把关键路径接口设计成可替换后端（workflow engine、worker harness、blob store、metrics）。如果产品硬需求转到多主机/长等待/高可用，切换 Temporal 或其他持久执行引擎作为外层，保留 APR 的领域层；不要逐步长成 Temporal 克隆。

### 5.2 哪些只是集成已有模式，哪些可能是 APR 的真差异化

| 方向 | 现有成熟依据 | APR 能否宣称原创 |
|---|---|---|
| 追加事件日志、检查点、重放/恢复、审计轨迹 | Temporal Event History；LangGraph checkpoint/pending writes；DSH SessionEvent/persistence；Airflow Task State Store | **不能**，属集成/适配已有模式 |
| 幂等键、至少一次、补偿、未知结果处理 | Temporal/LangGraph/DSH/Agents SDK/Celery 文档均强调 | **不能**宣称发明；若形成 APR 特定动作类型合同并验证，可作工程差异化 |
| 资产版本、质量检查门、审批/HITL | Dagster code/data version + blocking asset checks；Agents SDK approvals；LangGraph interrupts；DSH 工具审批 | **不能**；交付物—审核—执行尝试统一绑定可争取领域新意，需证明超越 Dagster/审批模式的效果 |
| 动态 fan-out、并发池、队列、优先级、容量限制 | Airflow mapping、LangGraph Send、Temporal 队列+signal、Dagster pools/run queues、Ray 调度、Prefect work queues | **不能**把原语本身当创新；跨角色“审核产能驱动上游准入/补位”的闭环若做实可差异化 |
| 上下文隔离、sandbox、环境生命周期、OOM 回收 | DSH spawn/fork 与容量；Codex OS sandbox；LangGraph threads/subgraphs；Ray cgroup/object spill/memory monitor；Celery 进程回收 | 原语不能宣称原创；APR 可按 AI 交付生命周期做**有界宿主/独立环境/回归验证**，但要坦承是工程加固与组合 |
| 可观测性与 tracing | OTel、OpenAI Agents SDK/LangGraph tracing、Temporal metrics、Dagster lineage/checks、DSH 日志 | 基础可观测性不是原创；**以“通过质量门的有效产出/成本/返工/未知率”为北极星并验证调度改进**才可能是 APR 贡献 |
| 真实并发与有效产出度量 | 成熟系统大都能看并发/完成/资源；但“accepted deliverable per cost/time”不是它们的内置指标 | **可能差异化**，需要公开指标定义、对照实验与可复现结果；没有数据则只是包装 |

### 5.3 建议的下一步决策门（务实）

- **先判定产品边界**：若 APR 明确是本地/单机、可控并发、优先快速集成、交付物审核是核心 → SQLite 控制面合理，别为“看起来像大厂”立刻引入 Temporal/Ray/Airflow。若路线图明确是多租户、多主机、高可用、长等待与跨团队 → 现在就把持久编排和调度列为可替换后端，优先采用 Temporal（或同类）而不是加固自研并发。若交付物本质是数据资产 → 认真评估直接采用 Dagster，而不是重写资产 DAG/血缘/检查。
- **把竞争维度从“能不能并发/重试”换成“有效交付”**：先修并行审计暴露的正确性与资源治理问题，再对照“简单并发/单调度器 + 已有 harness”的基线测：首轮过审率、独立审核通过后的最终接受率、返工修订率、每有效交付的墙钟/token/GPU 成本、队列等待、未知/重复结果率、崩溃恢复时间。若 APR 的特定交付绑定、审核独立性与跨角色背压不能显著改善这些数字，那么 APR 更适合定位为现有运行时的薄领域插件/编排层，而不是独立通用平台。
- **结论一句话**：APR 的价值应在于“可信交付的生产语义 + 有证据的有效产出”，而不是重新实现 Temporal/LangGraph/Codex/DSH 已有机制。保留单机 SQLite 核心是合理的起步，但必须在架构声明中明确它的保证边界；一旦越界，拥抱成熟持久执行/算力/代理运行时，APR 专注于不可替代的领域层。
