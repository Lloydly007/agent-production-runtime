# APR 产品定位：滚动调度 Headless Agent 运行时

> 版本：v0.1.0 · 正式定位口径 · 2026-12-23

## 1. 正式定位声明

**中文定位：** APR（Agent Production Runtime）是本地优先的**滚动调度 Headless Agent 运行时**。应用只声明交付物、任务与角色、依赖和质量门，APR 用持久化控制面驱动物理上无界面的 Agent Worker 持续执行，任务完成即摄取、空位即补位，外部 Supervisor 以有界 Host epoch 接续运行；成果不可变、审核绑定精确版本、交付必须通过质量门，进程崩溃或短暂不可用后可恢复。

**English positioning:** APR is a local-first, rolling-scheduled Headless Agent Runtime. Applications declare deliverables, tasks and roles, dependencies and quality gates; APR schedules non-interactive agent workers from a durable control plane, refills freed capacity as soon as results are ingested, and runs bounded Host epochs under an external Supervisor with versioned artifacts, review gates and crash recovery.

**一句话：** 让 Agent 生产成为一条可恢复、可审计、可持续补位的流水线，而不是一串等人盯着的聊天会话。

## 2. 三个关键词的精确含义

### 2.1 滚动调度（Rolling Scheduling / Rolling Refill）

- Runtime 每次循环先摄取已完成结果，再立即补位领取下一个就绪任务，不等待整批结束。
- 调度受角色并发上限、角色 WIP、max_pending、依赖满足、优先级 + 等待老化，以及下游审核积压 guard 约束。
- 外部 Supervisor 持续启动/监督有界 Host epoch：到时限或资源阈值即请求 drain，Host 退出后由 Supervisor 接续下一 epoch。
- **不是**零停机滚动部署（rolling deployment）、Kubernetes 滚动升级、多机负载均衡或自动扩缩容；当前是单机 Supervisor + 有界 Host 接续，多主机 HA 不在范围内。

### 2.2 Headless（无界面执行）

- 执行面由无界面的 Agent Worker 承担：任务是结构化的 task_type + role + input，执行后端返回结构化 manifest、成果和审核证据。
- APR 内置 Mock、Process、DSHHeadless 后端；DSHHeadless 通过子进程调用真实 DSH headless CLI，目标是用无界面模型会话完成工作，不依赖桌面 UI 或长驻聊天上下文。
- Host 是短生命周期进程：可被 drain、退出、重启或替换；持久状态在 SQLite、CAS 与 outbox 中，不在聊天内存里。
- **不等于**没有人类操作入口：DSH 插件（dsh-apr）是可选的交互操作入口，用来提交/查询/控制 APR；它不是 Headless Worker，也不是调度器。

### 2.3 可验收、可恢复的生产

- 执行语义：任务可能重试/重复执行，成果提交幂等；租约 token + 事务内 fencing 防止旧 Worker 覆盖新状态。
- 成果语义：内容寻址 CAS、不可变版本、base_version_id 乐观并发；审核绑定 artifact_version_id + digest + criteria_version + 独立角色/任务；提交只接受当前 head 且所有质量门最新结论通过。
- 崩溃语义：结果先落持久 outbox，摄取与版本写入幂等；Host 在摄取前崩溃后可由租约到期恢复同一结果。
- 观测语义：配置并发、数据库 running、真实 Worker、等待摄取、后端在途调用分别计量；Token 区分 reported / estimated / unavailable，不伪造。

## 3. 目标场景

适合：

- 需要持续产出大量结构化成果的长时任务：题目/知识库生产、批量代码仓库维护、证据型研究报告、数据加工与审核流水线。
- 执行依赖多个角色、质量门和返工（生成 → 校验 → 独立审核 → 定向修订 → 复审 → 提交）。
- 希望把控制逻辑从提示词与主会话剥离为确定性程序，并保留可核验的状态、成果与审计证据。
- 愿意在单机/受控环境中运行，用外部 Supervisor 做进程守护和接续。

不适合：

- 聊天机器人、多 Agent 对话编排、可视化工作流编辑器。
- 低延迟单轮问答、仅需一次工具调用的轻量自动化。
- 需要跨多台机器强一致协调、自动故障转移或零停机滚动升级的系统（应使用 Temporal 等成熟外层，而不是把 SQLite 控制面硬扩展成分布式引擎）。
- 需要强 OS 级恶意代码隔离的任务（ProcessBackend 只是独立进程，不是安全沙箱；Headless 后端权限取决于其 CLI 配置）。

## 4. 组件与定位映射

| 组件 | 在定位中的角色 | 关键位置 |
|---|---|---|
| Store / SQLite | 持久任务、attempt、租约、成果版本、审核、提交、outbox、用量、事件 | src/apr/store.py |
| Runtime / Scheduler | 滚动调度循环：ingest → refill；角色容量/WIP/老化/上游 guard；outbox 恢复 | src/apr/runtime.py |
| Backends | Headless 执行面：Mock / Process / DSHHeadless；统一结构化结果协议 | src/apr/backends/ |
| Artifacts + Quality | 不可变成果与精确版本质量门 | src/apr/artifacts.py、src/apr/quality.py |
| Host | 有界执行进程：锁、心跳、drain、超时与取消 | src/apr/host.py、src/apr/runtime.py |
| Supervisor | 外部生命周期：epoch 接续、资源 guard、维护、熔断 | src/apr/supervisor.py |
| Metrics / CLI | 可复算观测、验证、只读报告与操作入口 | src/apr/metrics.py、src/apr/cli.py |
| dsh-apr（独立仓库） | 交互式 DSH 操作入口：六个工具调用 apr CLI；不是 Headless Worker | https://github.com/Lloydly007/dsh-apr |

## 5. 成熟度与验证状态

正式产品定位是**产品方向与统一口径**；v0.1.0 是这一方向的参考实现，不能把定位当作已完成的生产验证：

| 定位要素 | 当前状态 | 证据 / 缺口 |
|---|---|---|
| 滚动补位调度 | 已实现并验证 | 测试覆盖“滚动补位早于批尾”；120 任务 Mock 仿真；3 个跨业务示例 |
| 外部 Supervisor 多 epoch 接续 | 已实现并验证（有界范围） | Supervisor 重启续跑、资源 guard、drain、熔断测试；尚未做 24–72h 真实模型 soak |
| 结构化成果 / 版本 / 审核 / 质量门 | 已实现并验证 | 46 个测试；CAS 篡改检测；审核版本绑定；SQLite 备份恢复 |
| Process 后端（真实子进程） | 已实现并验证 | 代码补丁示例与测试使用真实子进程 Worker |
| DSHHeadless 后端 | 适配器已实现；仅完成失败路径真实探测 | 真实 DSH headless CLI 探测捕获 session，因未提供隔离凭据以 MISSING_CREDENTIAL 清晰失败；尚无成功的真实模型端到端 |
| 真实模型长时滚动生产 | 未验证 | 需要隔离模型凭据的小任务演练 + 受控 2–4h → 24–72h soak，记录成功率/重试/Token/成本/质量 |
| 多机 HA / 零停机滚动部署 | 非当前范围 | 如需多机高可靠，选择 Temporal 等成熟外层 |

## 6. 产品化里程碑

### M0：v0.1.0 参考实现（当前）

- 完成：持久控制面、滚动补位调度、有界 Host + 外部 Supervisor、不可变成果与质量门、三个跨业务示例、46 个测试、双语 DSH 操作插件。
- 发布：APR 核心与 dsh-apr 插件均公开在 GitHub；核心定位声明与文档统一为“滚动调度 Headless Agent 运行时”。

### M1：证明 Headless 真实闭环（下一门禁）

1. 在隔离 DSH home/凭据环境中，通过 DSHHeadless 后端完成至少一个小任务的真实模型调用，产出 result.json、审核证据、可用 usage 记录。
2. 验证 DSH 用量字段可信度；Token 上限预算在无可靠用量时保持 fail-closed。
3. 失败/超时/限流重试在真实 Headless 后端上可恢复，旧 Worker 无法提交过期成果。

### M2：滚动调度 × Headless 持续运行

1. 外部 Supervisor 连续接续多个 epoch，真实 Headless 任务持续补位、暂停/恢复/排空、崩溃接续。
2. 2–4 小时受控 soak 起步，指标：任务成功率、重试率、返工率、质量门通过率、有效产出、真实 Token/成本、补位延迟、RSS/磁盘、恢复次数。
3. 修复 Supervisor 强杀遗留 Host 等恢复缺陷后，再扩到 24–72h。

### M3：可控生产化

- 配置 schema 校验、schema migration、CAS/事件保留治理、Python CI、后端级资源隔离；多机 HA 需求交由 Temporal 等成熟外层，不纳入 SQLite 内核。

## 7. 对外表述规范

推荐：

- “APR 是一个滚动调度 Headless Agent 运行时，v0.1.0 是参考实现；滚动补位与 Supervisor 多 epoch 已通过 Mock/Process 验证，真实 Headless 模型端到端尚待隔离凭据验证。”
- “DSH 插件 dsh-apr 是 APR 的操作入口，不是 Headless 执行后端。”

避免：

- 把“滚动调度”说成“零停机滚动升级/多机 HA”。
- 把 Mock 仿真、真实进程测试或 CLI 启动探测写成“已实现真实模型生产”。
- 把 dsh-apr 插件写成调度器或 Headless Worker。
