# 与 NETEM 现有架构及 DSH 稳定性的关系

## 1. 工作边界与只读证据

本次 APR 工作与正式生产完全隔离：
- 受保护目录：D:/桌面/考研英语 与 D:/NETEM_DSH_Stability。APR 只读取其中的源码、报告、日志聚合和结构，从未向这些目录写入、移动、删除文件，未调用生产 Supervisor/worker/编排脚本，未重启/停止生产进程，未使用生产数据库写连接，未复制凭据、会话正文、题目/提示词或私人配置。
- APR 独立目录为 D:/APR；测试/仿真只使用 D:/APR/tests、D:/APR/runs 与临时目录。EV 证据与初始哈希基线在 evidence/netem-readonly-baseline.json。
- 研究期间检测到正式生产仍在动态调整（稳定性考古采样约 17:50-17:55 发现 drive.mjs、supervisor.py、production_report.py 被外部改动；17:39 暂停门 scheduling_optimization_deploy，之后又有新 supervisor/rolling 修复尝试）。因此本文与最终报告引用生产状态均带时间戳；外部改动不是 APR 所为，APR 不复用其运行状态或锁。
- NETEM 源码为 MIT（数据另有限制）；APR 是 Python 独立实现，未复制 NETEM 代码，只借鉴公开/自有的架构模式并标注来源。详见 NOTICE.md、THIRD_PARTY_LICENSES.md。

主要只读研究材料：
- research/netem-control-plane.md：@netem/production、v3-orchestrator、drive、revision workflow、tests 与报告逐项核对。
- research/dsh-stability.md：Supervisor、资源/缓存/稳定性报告、生产时间线与未验证项。
- research/production-db-evidence.md 与 .v1.json：对 v3-control.sqlite 的两个只读文件级快照（T1 17:47:46、T2 17:49:35 +08）审计；不导出业务文本，只聚合。
- research/mature-frameworks.md：成熟工作流/Agent 系统对照与许可。

## 2. 真实架构还原（按成熟度分层）

| 能力 | 实现位置与事实 | 成熟度/真实证据 | 对 APR 的处理 |
|---|---|---|---|
| SQLite 确定性任务队列/依赖/租约/预算/用量 | packages/production/src/scheduler.ts；7 表：tasks/task_deps/task_attempts/task_artifacts/budgets/usage_ledger/scheduler_meta | **已实现且有自动化测试**（production.test.ts 17 tests）与 v3 DB 数据；v3-control 约 2709 tasks/2739 attempts/4342 artifacts | 提炼数据模型、canonical hash、原子文件、provider/token 来源分栏；**重新实现**并修复事务内 fencing、幂等完成、当前 head 提交、CAS |
| 依赖驱动状态机与任务规划 | v3-orchestrator.mjs plan/claim/advance/rebuild/checkpoint；实体任务 vs 运输批次分离 | **真实生产验证**：大量 generate/preflight/blind/audit/repair/reV 任务与真实通过记录；但无专门单测 | 提炼「程序验证推进 + 确定性 planner」；APR 用通用 Application.plan + TaskProposal + DAG 原子入队；不照搬业务阶段 |
| 内容冻结、盲解、审核哈希绑定与修订复审 | v3-orchestrator build/freeze/validate/bind；revision-workflow；contentHash/verdict 绑定 | **真实生产验证**：audit/reaudit 任务落盘、成果/审核 digest 绑定；DB 4342 artifacts 合法 64hex；审核 JSON 内部逐项绑定仅代码验证 | 提炼为通用不可变 artifact_version + review(version_id, digest, gate, criteria, reviewer_role) + QualityPolicy；APR 杜绝自审并在事务内绑定，不内置 E4 规则 |
| canonical JSON/input_hash/result_hash | scheduler.ts；@netem/ai canonicalJson | **已实现并有真实数据验证**：2709/2709 input_hash 可复算，2465/2465 result_hash 可复算 | 采用固定 UTF-8、sort_keys、无多余空白的 canonical_json + SHA-256；协议版本显式 |
| 原子产物发布 + 完成校验 | writeArtifactAtomic 临时文件+fsync+rename；complete 前校验存在/非空/哈希/schema | 代码存在并用于生产；原 scheduler 的产物校验/状态事务在 token 校验之后但执行顺序存在窗口 | APR 改为 CAS 先复制字节并重算摘要、事务内 fencing/基础版本/审核绑定；字节不可变 |
| 外部 Supervisor 有界分块 / 锁 / 熔断 / 暂停门 | D:/NETEM_DSH_Stability/scripts/supervisor.py；5 个正式 production 分块 exit0、自动接续、峰值约 500MB WS、轮末缓存归档 | **旧版已真实生产验证**（约 1.42h 有效运行，144 子会话）；资源 guard/超时/熔断仅代码存在未在正式窗口触发；5 轮稳定性验证不是多日 soak | 提炼单控制器锁、有界进程轮换、drain、RSS/磁盘/心跳 guard、连续失败熔断、维护在无 Host 时运行；APR 独立重写并在测试中真实触发 guard/熔断/重启 |
| 滚动槽补位 / 动态角色平衡 | 旧 drive.mjs 按外层循环批次领20并 wait-all；槽级滚动补位在吞吐量审计中是 P0 建议，旧源码未实现；研究采样后期发现外部正在改 drive/supervisor 进行滚动部署，尚未验证 | **开发中/未充分验证**（研究快照时）；不能声称 NETEM 已成熟解决 | APR 作为新增实现：每结果摄取后立即补位、事件驱动等待、角色容量 + 上游 guard；测试验证早于批尾补位与审核积压节流 |
| 程序化批处理 worker / 动态批大小 / 分层路由 / 增量缓存 | production worker.ts、batch.ts、context.ts、routing.ts、incremental.ts | 代码/测试存在；真实主队列 worker 只接 profile-audit，旧报告 AI_NOT_CONFIGURED；动态分批/分层路由/增量缓存未被 v3 真实编排调用 | 不直接复用；APR v0.1 以短上下文请求/成果协议为准，未来可在 Application/Backend 层引入批处理与缓存；未把未验证优化写成核心能力 |
| 预算硬限制 | v3 init 调 setBudget('v3', {})；预算表几乎空，仅事后 usage | **仅 schema/事后账本，非事前生效**；DB 预算上限 NULL、估算 token 0 | APR 实现领取前投影 + 不可观测 fail-closed + 失败尝试用量记账；测试覆盖，但单次调用可能超预算（文档限制） |
| 真实并发测量 | 旧报告 DB running 平均 19.56 而观测实际 7.71；吞吐审计指出摄取滞后假满 | **已暴露真实问题** | APR 独立采样线程 + 状态迁移 observed_peaks，区分 configured/DB running/active/awaiting/inflight；仿真实证 DB running 8 vs active 峰值 4 |
| 只读报告守护器 | production_report.py 使用 mode=ro SQL 却调用 orchestrator status 间接读写打开/迁移 DB | 旧实现不是严格零写连接 | APR ReadOnlyDB 复制 DB/WAL/journal 至私有目录后查询；测试验证源 DB/WAL sha 与 mtime 不变 |
| DSH session_projcache 归档、会话日志多帧 zstd、active-chunk/runtime-home 文件、Windows WMI 脱离启动 | DSH/NETEM 专有 | 生产实证有效（缓存归档等），但强绑定 DSH/Windows/工作区 | **不进入 APR 核心**；作为 DSHHeadlessBackend.cache_dir/archive_dir 配置式维护钩子，以及部署方外部启动方式 |

## 3. 从真实数据看到的安全/一致性风险（APR 直接针对）

生产只读审计（T1/T2 2026-12-23 17:47-17:49 +08）显示：
- 历史库有 1 个 running attempt 挂在已 failed 的 research_repair 任务（租约过期约 29h）；33 个 succeeded 任务最新 attempt 非 succeeded（27 retryable/5 failed/1 timedout，均在正式窗口前）；10 对 attempt 自然键重复、usage 52 对重复/多 56 行（均在正式窗口前）。正式启动后窗口 144 attempt 全部 succeeded、无错误，与报告一致，但全库并非零残留。
- 原 scheduler.complete/fail 的租约校验在事务外，UPDATE 不带 token 条件；完成不幂等；v3 无 heartbeat 使用 30 分钟租约；失败依赖下游处理与 attempt revision 约束不足。
- 这些问题不代表 NETEM 正式窗口失效（窗口内报告一致），而是说明通用生产运行时必须把 fencing、幂等提交、当前版本/审核绑定、可观测口径做成核心不变量。APR 已实现并由测试覆盖；APR 不能把这些已存在/已提出问题的解决方案称为发明了持久工作流或分布式事务。

## 4. 哪些只适合 NETEM，未进入 APR 核心

- 5500 词表/词义档案/L1-L6 构念/词汇掌握度/考研真题研究/题目 schema/干扰项与开放评分规则。
- E4「4词整批生成+逐词语义预检」实验参数、盲解/审核的具体布尔字段与文件命名（var/full-*、v3-supp-* 等）。
- 研究阅读映射逐字原文/四选项审核规则、specific quality experiments、auto-supplement 选词启发式。
- DSH 的 headless profile 配置、session 日志 zstd 分帧解析、projcache 路径、active-chunk/runtime-home 文件协议、WMI/Windows 启动细节。
- 原始项目中的真实任务、提示词、审核内容、数据库/日志/凭据。

## 5. APR 中哪些属于新增实现/新整合

- 事务内 token+attempt+lease fencing、旧版本提交拒绝、current head 唯一提交、基础版本冲突检测。
- 不可变 CAS + artifact_versions/heads + 审核复合外键/触发器 + 通用 QualityPolicy（独立角色/任务/版本/标准版本）。
- durable outbox 结果采纳（租约到期恢复同一结果而不重执行）、独立 telemetry 采样线程与 observed_peaks、只读私有快照报告器。
- 通用 PlanningContext/HandlerContext/Validator + 可插拔 Backend 能力声明、Mock/Process/DSH 适配器。
- Supervisor 显式 ACTIVE/DRAINING/MAINTENANCE、资源 guard、维护钩子、连续失败熔断与单控制者锁的独立 Python 实现。
- 滚动补位的事件驱动实现与上游审核积压 guard。
- 上述很多是已有模式的工程整合，不是新算法/新理论；与成熟系统的差异见 mature-frameworks-summary.md 与最终报告。
