# 成熟工作流与 Agent 运行时对照摘要

详细逐系统证据、官方 URL、版次与许可核查见 research/mature-frameworks.md（2026-12-23 读取官方文档/仓库）。本节只摘要对 APR 选型与定位有决定作用的事实。

## 1. 先区分的层次

| 层次 | 解决的问题 | 代表 | 与 APR 关系 |
|---|---|---|---|
| 持久执行 / 工作流编排 | 崩溃恢复、定时/信号、重放/检查点、分布式任务 | Temporal、LangGraph、Prefect、Dagster、Airflow | 通用基础设施已成熟；APR 不发明持久执行概念 |
| 任务队列 / 分布式计算 | 异步执行、重试、资源调度、GPU/对象存储 | Celery、Ray Core | 多机/GPU/高吞吐应采用成熟底座；APR v0.1 仅单机 SQLite |
| Agent loop / 工具调用 | 模型-工具循环、thread、消息、人工打断、沙箱 | DSH、OpenAI Agents SDK、Codex、LangGraph | 作为执行后端适配器目标；不是 APR 控制面核心 |
| 交付物证据与质量生产 | 版本-审核绑定、有效产出、返工/审核产能、长期无人生产监督 | APR（集成层） | 现有系统各有部分能力（Dagster checks、Temporal 持久化），APR 聚焦本地一体化默认与小团队可运行 |

## 2. 逐系统关键事实

- **Temporal（MIT）**：事件历史 + 任务队列 + 重放 + Activity 重试 + Continue-As-New 控制历史长度；是持久执行的强参照。SQLite 仅用于 dev/test，不推荐作为高可靠生产持久层；Temporal Cloud 为商业服务。**建议：** 若要求多机 HA、长等待、定时/信号或大规模持久工作流，直接用 Temporal 作外层，而不是继续扩展 APR SQLite；APR 的 Application/成果/审核概念可映射为 Temporal Workflow/Activity 或资产检查。
- **Prefect（Apache-2.0）**：Python 流/任务、缓存、状态；Transaction 是每个 Task run 在结果记录层暂存/提交与去重，不覆盖任意数据库/模型 API/文件系统副作用的全局原子提交。**不采用为依赖**（v0.1 无此需求），可借鉴 task cache key 与状态模型。
- **Dagster（Apache-2.0）**：assets、data version、blocking asset checks、run queue/pools；最接近 APR「成果 + 质量门」的成熟模型。它面向数据管道而非 AI Agent 长任务/进程生命周期。APR 应诚实地把 QualityPolicy 类比为 asset checks，而非发明质量门概念；可未来集成 Dagster 做数据资产血缘。
- **Apache Airflow（Apache-2.0，官方页面版本 3.4.1）**：成熟 DAG/批处理调度；3.3+ Task State Store 支持任务级可恢复状态；dynamic task mapping。**不采用**于本地小 workflow 控制面（部署重），但可借鉴 pool/queue 与 fan-out；Airflow 不管理 AI Worker 上下文/模型预算。
- **Celery（BSD-3-Clause，稳定文档 5.7.0）**：成熟消息任务队列与重试，不是持久工作流 of record；Celery 结果后端/租约语义不等于通用幂等提交。**不采用**（v0.1 不需要 broker）；若需多机队列可在后端层评估。
- **Ray（Apache-2.0）**：Ray Core 擅长分布式 AI/ML 算力、Actor、对象溢写与内存监控；**Ray Workflows 在 2.44 deprecated 并于后续移除（最后含 ray.workflows 版本 2.47）**，不能作为持久工作流基础。**建议：** 未来 GPU/批推理可把 Ray 放在 Backend 层作为算力，不承担成果/审核真相。
- **LangGraph（MIT）**：Agent 图运行时里较完整的 checkpoint / pending writes / human-in-the-loop / resume；工具副作用通常仍 at-least-once，需应用幂等；checkpoint 是执行图状态，不等同于「交付物 digest + 独立审核 + 提交」的数据契约。**不采用**为控制面依赖（v0.1 无 LLM 图执行）；可借鉴检查点/中断恢复接口。
- **Microsoft AutoGen（代码 MIT、文档 CC-BY-4.0）**：官方仓库已 Archived、不再修复/维护，安全提示不建议用于生产；**不采用**；仅作历史参考。新项目若需要可看 Microsoft Agent Framework，但未由本报告验证。
- **OpenAI Agents SDK（MIT）**：轻量 Agent loop、handoff、guardrail、Session/暂停状态；官方状态恢复偏对话/执行现场，非外层持久工作流引擎。**不采用**为控制面依赖；可作为未来 Backend 适配器（若权限/计费/数据政策允许）。
- **OpenAI Codex（Apache-2.0）**：开放 coding agent harness，含 Thread/Turn/Item 协议与本地沙箱；官方 app-server 标 experimental，MCP server 文档明确不用于生产工作负载（研究时读取）。**不采用**为 v0.1 依赖；未来可做隔离代码任务 Backend，但需固定版本、验证权限/输出格式和许可。
- **DeepSeek Harness（MIT）**：事件溯源 Session + 工具/审批/子代理运行时；headless CLI 真实可用，已有 --json/--profile/--permission-mode/--approval-policy；DSH 自身也有 root shutdown 最后 turn 可能未落盘、无 turn budget 等公开限制（研究记录）。**仅作为 Backend 适配目标**；本机探测证明 CLI 启动/session/错误解析，尚无成功真实模型推理。

## 3. 横向结论：哪些已被解决，哪些不能宣称原创

| 能力 | 已有成熟实现 | APR 的定位 |
|---|---|---|
| 持久执行/重放/定时/事件历史 | Temporal、LangGraph、Airflow/DSH event sourcing | 不原创；APR v0.1 用 SQLite durable state + outbox，不宣称分布式持久执行 |
| At-least-once 重试、幂等键、补偿 | Temporal/Celery/LangGraph/DSH 都有；语义边界各异 | 不宣称原创；APR 具体做到任务级 fencing 与成果级幂等提交契约并测试 |
| 检查点/恢复/审计轨迹 | Temporal Event History、LangGraph checkpoint、DSH SessionEvent、Airflow Task State Store | 不原创；APR 增加成果 digest 与审核/提交绑定的一等状态 |
| 动态 fan-out、队列、池、优先级 | Airflow mapping、LangGraph Send、Dagster pools、Ray 等 | 不把原语当创新；跨角色审核产能 guard + 滚动补位的闭环是有限差异化 |
| 数据资产检查/版本 | Dagster asset version + blocking asset checks | 最接近；APR 的差异是把检查绑定到 AI Worker 的精确 artifact version/digest/独立角色并影响提交，而非宣称发明质量门 |
| Agent 上下文/工具/沙箱 | DSH、Codex、Agents SDK、LangGraph | 不重造；通过 Backend 适配，APR Supervisor 只做进程/资源/生命周期 |
| 无界缓存/OOM 治理 | DSH 真实故障（projcache）；Ray memory monitor/对象溢写 | APR 提炼有界 Host + 维护钩子；DSH 缓存归档属于适配器 |
| 真实并发/有效产出观测 | DB running 不可靠是 NETEM 实证问题；Dagster/Temporal 有 lineage/metrics | APR 以 effective submissions、estimated/reported tokens、awaiting_ingest、observed peaks 作为核心指标；仍只是工程度量，不宣称理论原创 |

## 4. 直接采用/适配/不采用

- **直接可借鉴/采用（未来或当前后端/部署）**：Temporal（多机/长等待/HA 外层）；Ray Core（GPU 批推理/Actor 底座）；成熟容器/Job Object 沙箱；OpenTelemetry/Prometheus 导出（未来）；Celery 等仅在有明确多机队列需求时评估。
- **适合作为 Agent Backend 适配**：DSH headless（本版已实现适配但真实模型未成功验证）、OpenAI Codex、Claude Code/其他 CLI、OpenAI/DeepSeek API（须验证结构化输出与可信 usage）。
- **不适合本场景/不应采用**：Ray Workflows（已移除）；Microsoft AutoGen（归档不适合生产）；把 Prefect transaction/SDK Session resume/DSH session 当作全局 exactly-once；为了独立框架重写 Temporal/LangGraph 等已成熟基础设施。

## 5. 许可与复用条件

官方许可核查（2026-12-23）：Temporal MIT；Prefect Apache-2.0；Dagster Apache-2.0；Airflow Apache-2.0；Celery BSD-3-Clause；Ray Apache-2.0；LangGraph MIT；AutoGen 代码 MIT / 文档 CC-BY-4.0；OpenAI Agents SDK MIT；Codex Apache-2.0；DeepSeek Harness MIT。具体链接/版权行见 research/mature-frameworks.md 第 1、4 节。规则：
- 只阅读官方文档/独立实现思想：不复制原文/代码，不触发代码许可；仍如实引用来源，不把已有机制包装成原创。
- 若未来复制/依赖 MIT 代码：保留版权与许可文本；Apache-2.0 保留 NOTICE/专利归属并对修改文件标注；BSD-3 保留版权/免责声明且不背书；CC-BY 文档需署名/许可链接/修改说明。
- 各云服务/模型 API（Temporal Cloud、Prefect Cloud、Dagster+、OpenAI/DeepSeek API 等）有独立商业条款，不随 OSS 许可；采用前另审数据/隐私/费用。
- APR 当前未 vendoring 任何上述代码；唯一运行时第三方是 psutil（BSD-3-Clause，见 THIRD_PARTY_LICENSES.md）。

## 6. 最终定位判断

APR 目前不是「比 Temporal 更强的持久工作流」或「新 Agent 框架」，而是一个**可运行的本地参考实现/集成层**：把「任务-尝试-fencing-版本化成果-审核绑定-质量门提交-角色供需背压-有界 Supervisor-诚实有效产出度量」组合成一套无业务耦合、默认单机可用的运行时。该组合对本地中小规模生产有实用价值，但原创性主要在契约与工程整合，不在基础算法；若需多机、高可靠、超长等待，应采用 Temporal 等外层；若多日真实模型生产与外部业务复制验证通过，可作为开源参考工具/轻量基础设施继续，而非直接宣称成熟商业产品。
