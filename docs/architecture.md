# APR 架构设计

## 1. 设计目标与非目标

APR 的正式产品定位是**滚动调度 Headless Agent 运行时**：面向「有明确交付物、有依赖、需要长期运行、要求成果质量和可恢复性」的 AI 自动化生产，把生产控制从主 Agent 会话中剥离出来，成为独立的确定性程序与持久化状态层，驱动无界面的 Headless Agent Worker 持续执行并滚动补位。

**术语边界：** 本架构中的“滚动调度”指任务级的滚动摄取/补位（rolling refill）与外部 Supervisor 的多 epoch 接续，不是零停机滚动部署或多机调度；“Headless”指执行后端不依赖交互界面运行（DSHHeadless / Process / Mock），DSH 操作插件 dsh-apr 只是交互入口，不是调度器或执行后端。完整定位见 [product-positioning.md](product-positioning.md)。

**非目标：** 聊天机器人、多 Agent 对话协议、通用可视化工作流编辑器、分布式控制集群、Kubernetes 平台、模型推理服务，或 NETEM 专用题库引擎。APR v0.1 只在本地单机 SQLite 上工作；外部依赖仅 psutil。

## 2. 总体架构

~~~mermaid
flowchart TB
  subgraph AppLayer["上层应用适配层（business-owned）"]
    A1["KnowledgeBaseApp"]
    A2["CodeRepoOpsApp"]
    A3["ResearchReportApp"]
    A4["其他业务 Application"]
  end

  subgraph SupervisorPlane["外部生命周期控制面（Supervisor进程）"]
    S1["独占 controller.lock"]
    S2["ACTIVE / DRAINING / MAINTENANCE"]
    S3["宿主机RSS / 磁盘 / 心跳监控"]
    S4["安全排空 / 强制终止树 / 连续失败熔断"]
    S5["维护钩子（无Host运行时）"]
  end

  subgraph HostPlane["有界运行时（Host进程，可随时退出/替换）"]
    H1["Runtime循环"]
    H2["确定性Planner"]
    H3["Scheduler: 依赖/优先级+老化/角色容量/WIP/上游guard/预算"]
    H4["LeaseManager + Heartbeat/Monitor"]
    H5["Result Ingestion + Validator + CAS"]
    H6["独立Telemetry采样线程"]
  end

  subgraph Durability["持久状态"]
    D1[("SQLite WAL: tasks / attempts / versions / reviews / submissions / usage / events / samples")]
    D2[("CAS blobs: sha256内容寻址、只读、原子写入")]
    D3["Work dirs: 每次attempt独立工作区/outbox result.json"]
  end

  subgraph Backends["Agent执行后端适配层"]
    B1["MockBackend（确定性测试）"]
    B2["ProcessBackend（每次attempt新Python子进程）"]
    B3["DSHHeadlessBackend（可选，外部CLI）"]
    B4["未来: Codex/Claude/API适配器"]
  end

  AppLayer --> HostPlane
  SupervisorPlane -->|启动/监控/排空/维护| HostPlane
  HostPlane --> Durability
  H2 --> AppLayer
  H4 --> Backends
  H5 --> AppLayer
  H3 --> D1
  Backends --> D2
~~~

## 3. 模块职责与依赖方向

~~~text
apr.model / errors / util         纯数据类型、错误与确定性工具
        ↑
apr.config                        配置解析、应用加载
        ↑
apr.store  ←→ apr.quality         事务、租约/状态机、成果-审核-提交绑定
        ↑
apr.artifacts                     CAS、工作区、路径约束、blob完整性
        ↑
apr.context / apr.application     Planner / Handler / Validator API
        ↑
apr.backends.*                    Mock / Process / DSHHeadless 适配器
        ↑
apr.runtime                       单Host循环：规划、领取、执行、摄取、补位、outbox恢复
        ↑
apr.host / apr.supervisor         进程生命周期、心跳、信号、drain、资源guard、熔断
        ↑
apr.metrics / apr.cli             只读快照、报告、完整性检查、事件导出
~~~

核心不导入 examples，不包含任何业务字段；后端只依赖 base 协议与 context/artifacts/util，不反向依赖 Runtime 或 Supervisor。

## 4. 确定性控制面与 AI 执行面

- **控制面（程序）：** 解析 Application 提案、校验 DAG 与幂等键、入队与 WIP 背压、领取与租约、超时/重试/退避、结果结构与 schema 校验、CAS 摄取、版本与审核提交、提交门、事件与指标、Host/Supervisor 生命周期。
- **执行面（Worker/Agent）：** 在一个独立 attempt 工作区中读取 request.json 与只读 inputs/，完成语义工作，写入 artifacts/ 与结构化 result.json；无法直接改数据库、版本或审核记录。
- **边界：** AI 可在语义任务里输出修订建议或新的结构化计划结果，但只有程序能将其接纳为任务/成果/提交。

## 5. 持久数据模型

SQLite 数据库位于 runtime_dir/apr.sqlite，WAL、foreign_keys=ON、每次写事务 BEGIN IMMEDIATE、synchronous=FULL。核心表：

| 表 | 关键字段/约束 | 目的 |
|---|---|---|
| tasks | dedup_key UNIQUE(workflow_id,dedup_key)、input_hash、status、attempts/max_attempts、timeout_ms、current_attempt_id、priority、is_rework、config_version | 幂等任务实体与状态机 |
| task_deps | (task_id,depends_on) PK | 预先与动态 DAG 依赖 |
| task_artifact_inputs | (task_id,slot)、artifact_version_id、digest 复合外键 | 固定任务读取的精确成果版本/digest |
| task_attempts | 每次领取唯一 attempt、token hash、nonce hash、lease_expires_at、心跳/开始/执行结束/提交时间、refill_latency_ms、错误分类、worker_pid | 尝试历史与 fencing 证据 |
| artifact_blobs | digest PK、size、created_at | CAS 元数据 |
| artifact_versions | (logical_key,version) UNIQUE、(id,digest) UNIQUE、(attempt_id,logical_key) UNIQUE；不可变触发器 | 每次修改产生不可变新版本 |
| artifact_heads | logical_key PK、artifact_version_id | 当前版本头与乐观并发基准 |
| reviews | seq 自增、reviewer_task/attempt、artifact_version_id+digest 外键、gate、criteria_version、verdict；不可变触发器 | 精确版本审核记录 |
| submissions | submission_key UNIQUE、artifact_version_id UNIQUE、policy_name/version；不可变触发器 | 通过质量门的最终提交 |
| usage_ledger | attempt_id UNIQUE、source(reported/estimated/unavailable)、可空token、model_calls、wall_ms、peak_rss_bytes | 诚实资源账本 |
| events | 追加式事件，kind/task/attempt/role/workflow/data JSON | 统一事件协议，不可变触发器 |
| metrics_samples | configured/running/active/awaiting/inflight/ready 与时间 | 采样时点观测 |
| control_state | paused、observation_peaks 等键值 | 全局门与跨host累计观测峰值 |

不可变触发器阻止 artifact_versions、artifact_blobs、reviews、submissions、usage_ledger、events 的 UPDATE/DELETE；tasks 状态迁移触发器仅允许合法转换。

## 6. 任务生命周期与状态模型

~~~mermaid
stateDiagram-v2
  [*] --> pending: 规划入队/幂等去重
  pending --> running: 原子领取 + 创建attempt + 租约
  running --> succeeded: 结果+成果+审核+用量同事务提交
  running --> pending: 可重试失败(退避not_before) / 租约过期回收
  running --> failed: 永久失败 / 重试耗尽 / 租约耗尽
  running --> quarantined: 保留状态（预留）
  pending --> cancelled: 预留
  running --> cancelled: 预留
  succeeded --> [*]
  failed --> [*]
~~~

- 「ready」不是持久状态，而是确定性派生条件：pending && not_before<=now && 所有依赖 succeeded。
- 只有 succeeded 的依赖解锁下游；failed/cancelled 依赖使下游保持 pending 且报告 dependency:failed（不会静默执行）。
- 每次 claim 创建 attempt_no 递增；任务 attempts 与当前 attempt 同步。运行失败按错误类别、显式 retryable 和 max_attempts 决定是否回 pending 并设置确定性退避。
- 租约到期：attempt 标 abandoned，任务回 pending 或耗尽后 failed。过期 Worker 的完成/失败请求因 token 或 attempt 不匹配被拒绝。

## 7. 确定性调度器

调度分为两个原子事务：

### 7.1 规划入队（Store.apply_plan）
- Application.plan(ctx) 产生 TaskProposal 列表与提交请求；所有提案以 dedup_key 幂等；重复键但定义哈希不同 ⇒ IdempotencyConflict。
- 解析 input_artifacts 的精确 version/digest，计算定义哈希（task_type/role/backend/config_version/input/input_artifacts/depends_on/max_attempts/timeout/budget/is_rework）。
- DAG 环检测、未知依赖拒绝；新提案超出 role_wip_limits 或 max_pending 时跳过并记录 plan.throttled，依赖被跳过任务的下游一并延后到后续 planning tick。
- 入队、输入成果引用、依赖边与 task.enqueued 事件在同一事务。

### 7.2 领取选择（Store.claim_next）
1. 过期租约回收（实际 outbox 采纳在 Runtime 中先于领取执行）。
2. 暂停门为 paused ⇒ 不领取。
3. 全局并发已满 ⇒ 返回 concurrency:global；否则统计运行中角色计数。
4. 生成 ready 集合及 ready_by_role。
5. 过滤：角色上限、上游供需 guard（若下游 ready pending ≥ max_downstream_ready，则暂缓上游角色）、预算投影。
6. 排序分数：effective = priority + min(aging_cap, 等待秒数 * aging_per_second)；次序按 effective DESC、created_at_ms ASC、task_id ASC，确保确定性并防止低优先级饥饿。
7. 在 BEGIN IMMEDIATE 事务内检查任务仍 pending，UPDATE running、插入带 token_hash/nonce_hash 的 attempt、记录 task.claimed。

**设计取舍：** 优先级 + 有界老化 + 角色容量而非黑箱权重；上游 guard 直接表达「审核积压高时不继续生成」。没有实现多资源向量或抢占式调度；当前角色 WIP 只由 planner 提案约束，直接 CLI 提交同样经过限流。

## 8. 执行协议与 fencing

1. Runtime 在独立工作区 materialize 输入 CAS blobs；构造 ExecutionRequest 与随机 result_nonce。
2. Worker 从 request.json/inputs 工作，写 artifacts/ 与 result.json；manifest 必须回显 task_id、attempt_id、nonce、ok、result、usage、artifacts、reviews。
3. Runtime 校验回显 nonce 的 SHA-256 与 attempt 记录的 nonce hash 一致（防误写/错配结果）。
4. 摄取时逐项：路径在 workspace 内 → 流式复制到 CAS 并同步计算真实 sha256（不信任声明哈希）→ 写入 blob 元数据/版本/审核/提交状态；整个 DB 部分为单事务。
5. 完成事务再次在事务内检查：task.status=running、current_attempt_id 匹配、token hash 匹配、租约未过期。与 NETEM 原 scheduler 把 lease 校验放在事务外不同，APR 将 fencing 与状态写入放入同一事务。
6. Worker 完成但宿主在摄取前崩溃：worker 在原子替换 result.json（outbox）后才通知。租约到期后新 Host 先读取过期 attempt 的 outbox，验证 nonce hash 与 manifest，再以 from_recovery 模式做同样校验/CAS/事务提交；成功则直接 succeeded（无需重执行），失败/冲突则按规则失败或重排。

**语义声明：** 任务/尝试层面是 at-least-once 执行；成果层面通过不可变 CAS、唯一 attempt/logical_key、基础版本 CAS 与 submissions 唯一键实现幂等提交。外部副作用不在框架原子事务内。

## 9. 成果、审核与提交绑定

- **版本化：** logical_key 每次写入需声明 base_version_id（首次为 null）；头版本校验在提交事务内，陈旧 base ⇒ ARTIFACT_BASE_CONFLICT，不写版本。成功提交后 version = base.version+1 且 head 原子更新。
- **审核：** 审核任务必须把被审版本作为 input artifact 传入；manifest reviews 只能指向本次任务的输入版本；框架禁止自审（review target 不是输入 ⇒ REVIEW_TARGET_NOT_INPUT），并用复合外键保证 review.digest == version.digest。审核输出不包含自行计算的权威哈希：框架从输入绑定取 digest。
- **质量策略：** Application.policy_for(artifact) 返回 QualityPolicy(name,version,gates)；每个 GateRequirement 指定 gate、criteria_version、required_verdict、require_independent_role。提交时按每个 gate 取该精确版本最新 seq 审核；修订/fail 覆盖旧 pass，criteria_version 不匹配失效；独立门要求 reviewer_role != producer_role 且 reviewer_task != producer_task。
- **提交：** try_submit 在同一事务验证 version 为当前 head、所有 gate 通过，再写 submissions + artifact.submitted 事件。相同 submission_key/version 幂等；当前 head 已变时旧版本拒绝（除原键的幂等重放）。提交只记录通过精确版本门禁的结果；程序 validator 在任务摄取前阻止坏成果成为版本。

## 10. Supervisor 与有界运行时

- **单一控制者：** Supervisor 或独立 Host 启动时获取 state/controller.lock（操作系统进程生命周期锁）；第二个 Supervisor/前台 Host 返回 CONTROLLER_LOCKED。锁文件中的 JSON 仅诊断，OS 锁才决定所有权。
- **epoch 粒度：** Supervisor 启动 Host 子进程，配置 host_epoch_seconds 到时写 host_drain.json；Host 在 Runtime 中停止新规划/领取，让活动尝试完成，退出码 0；Supervisor 确认进程结束后才进入 MAINTENANCE。
- **资源保护：** Supervisor 每 poll 采样 Host 进程树 RSS、磁盘剩余和心跳；RSS 超过 max_host_rss_mb ⇒ memory_guard 请求优雅 drain；磁盘低于阈值 ⇒ 写全局 pause（supervisor_disk_guard）并 drain；心跳过旧 ⇒ 强制终止树；drain_grace 到期仍未退出 ⇒ 强制终止树。强制/异常退出计入连续失败，达到 failure_threshold 写 supervisor_circuit_breaker 并进入 CIRCUIT_OPEN，不无限重启。
- **Host 内部：** Runtime 由主线程负责规划/领取/摄取，每活跃 attempt 有一个 Worker 线程与 Monitor/Heartbeat 线程；Monitor 按心跳间隔续租，超时或租约失效时 request_stop 并最终 kill 进程树；独立 Telemetry 线程采样并发与摄取等待，避免阻塞提交期间看不到 awaiting_ingest。
- **维护：** 仅在无 Host 运行时，Supervisor 调用 Application.maintenance、各 Backend.maintenance 与过期工作区清理；DSH 缓存归档属于 DSHHeadlessBackend 的实现，不硬编码进核心。维护钩子失败被记录但不伪装成生产成功/失败。

## 11. 可观测性与指标口径

- **并发四口径：** configured_max_running（配置）；db_running（DB 状态且未过期租约）；active_workers（实际处于 starting/running 的 Worker）；inflight_model_calls（仅当后端实现 RunControl.model_call_started/ended 并声明 tracks_inflight_model_calls 时可得）。另有 awaiting_ingest（结果已就绪但未提交，含 result_ready/awaiting_ingest 状态）。
- **采样 vs 峰值：** metrics_samples 为周期样本；fast task 可能在采样间隔内完成而样本峰值偏低。Runtime 在状态迁移处记录 observed_peaks（active_workers/awaiting_ingest/inflight_model_calls）并持久化到 control_state；报告同时给出两者，不把样本缺失当不存在。
- **时延：** queue_wait_estimate = started_at - max(created_at, not_before)；execution = finished_executing - started；ingest_latency = committed - finished_executing；slot_refill_latency = 从释放可补位到下一次 claim 的延迟；critical path = 按依赖链累加任务最新 attempt 执行时间（不含等待）。
- **Token：** reported / estimated / unavailable 分栏，unavailable 字段保持 null；单位有效产出只对已有来源给非空比率。cost 仅在后端标记 pricing_configured 时汇总。
- **有效成果：** submissions 数，而非 succeeded 任务数；返工率为成功返工任务数 / 成功任务数（is_rework 标记由 Application 规划时设置）。
- **只读报告：** metrics.ReadOnlyDB 把 DB 与存在的 WAL/journal 复制到私有临时目录后用 query_only 连接查询；源文件完全不经 SQLite 打开，不产生新 WAL/SHM。Host 活跃时为近似时点副本；静止时为精确副本。

## 12. 关键架构边界

- 核心不含具体业务步骤、词条/题库/研究领域规则、提示词模板或 DSH session_projcache 路径。
- 应用只能通过 PlanningContext 的受控提案/提交接口与 HandlerContext 的工作区/成果写入接口工作；validator 只读 CAS 与持久元数据。
- Supervisor 只理解「进程、资源、drain、熔断、维护钩子」；不理解 Agent 语义或业务质量。
- 不宣称分布式 exactly-once；v0.1 的持久性与单写锁只覆盖同一 runtime_dir / 单机范围。
