# NETEM v4 确定性生产控制面与 E4 语义流水线：只读源码考古

> 研究范围：`D:\桌面\考研英语` 与 `D:\NETEM_DSH_Stability`；仅读取源码、文档、报告和状态文件，未运行任何生产脚本、worker、Supervisor 或测试，未连接/查询 SQLite，未读取凭据或真实模型输入输出。数据库计数均来自已有报告/检查点，而非本次直连。
> 结论口径：**代码实现 ≠ 有测试 ≠ 真实生产调用**。以下分别标注；报告自述也不直接等同于已验证。

## 0. 先给结论

1. **实际存在两层，不是一套通用引擎**：
   - `packages/production` 提供可复用的 SQLite 任务/依赖/租约/预算/产物/用量模型和程序化 worker（`scripts/production-worker.ts`）；当前真实语义生产只在 `profile-audit` 路径有接线证据，且旧报告只记录到 `AI_NOT_CONFIGURED`，没有找到该 worker 用真实模型成功清队的生产记录。
   - 真正的 v3/v4/E4 主力生产走 `scripts/v3-orchestrator.mjs`（复用 `ProductionScheduler` schema）+ `scripts/lib/drive.mjs`（由 DSH 主 Agent 调 `tools.subagent`）+ `D:\NETEM_DSH_Stability\scripts\supervisor.py`（Windows 专用、启动一次性 DSH Headless 进程）。语义内容与审核绑定主要落在 JSON 工件，SQLite 只是任务/尝试/产物引用/用量账本，**不是**把内容、审核与修订全部放进单一事务数据库。
2. **值得提炼的架构主干**：内容寻址任务输入 + 不可变版本冻结 + 盲解隔离 + 独立审核 + 审核结论按内容哈希绑定 + 只复审改动项/其余哈希继承 + 程序按真实缺口补任务 + 外部有界监督。
3. **不能直接照搬的核心短板**：`complete()/fail()` 的租约校验在事务外、最终 UPDATE 无 token 条件；v3 生产没有 heartbeat；完成接口不幂等；`task_attempts` 更新未按 revision 限定；批量 worker 只把整批 usage 记到首个任务；v3 的 token/cost 预算实际为空；`drive.mjs` **没有**实现槽级滚动补位，审计报告只是把滚动补位列为待实施 P0。
4. **最新状态**：检查点 `2026-12-23T09:45:50.990Z`（17:45:50 +08）显示 `running=0`、`rebuildNeeded=[]`；生产暂停门为 `scheduling_optimization_deploy`（17:39:45 +08 写入）。正式 Headless 窗口已完成 5/5 分块（16:16–17:45），但读取时没有证据表明滚动优化已部署。

## 1. `@netem/production`：真实存在的数据模型与机制

### 1.1 类型与 SQLite 表

- 任务类型枚举为 9 个业务专用值：`corpus_analysis / lexical_profile / profile_audit / item_generation / independent_solve / semantic_audit / repair / reaudit / open_response_grade`（`packages/production/src/types.ts:1-11`）。状态枚举为 `pending / ready / running / succeeded / failed / quarantined / cancelled`（`types.ts:15`）。`TaskSpec` 含 `taskType/entityType/entityId/input/dedupKey/priority/maxAttempts/budgetKey/estimatedInputTokens/estimatedOutputTokens/requiresArtifact/dependsOn/notBefore`（`types.ts:17-32`）；`TaskRecord` 增加 `id/inputHash/revision/status/attempts/leaseToken/resultHash/error*/createdAt/updatedAt/completedAt`（`types.ts:34-59`）。
- `UsageMetrics` 区分 `usageSource: provider-reported | tokenizer-estimate | unobservable`，并含 input/output/reasoning/cached tokens、chars、estimated tokens、modelCalls、agentStarts、fileBytesRead、estimatedCostUsd、pricingConfigured（`types.ts:61-77`）。`ArtifactClaim` 要求 path、64 位 SHA-256、非空 schemaVersion（`types.ts:79-84`）。`TaskOutcome` 支持 `ok/status/result/resultHash/artifacts/usage/error/retryable`（`types.ts:86-96`）。
- SQLite schema 在实际 `migrate()` 中创建（`packages/production/src/scheduler.ts:83-185`，`scheduler_meta.schema_version='3'`）：

| 表 | 实际列/用途（源码依据） |
|---|---|
| `tasks` | `id PK, task_type, entity_type, entity_id, dedup_key UNIQUE, input_json, input_hash, revision, status, priority, attempts, max_attempts, budget_key, estimated_input_tokens, estimated_output_tokens, requires_artifact, lease_token, lease_owner, lease_expires_at, not_before, result_json, result_hash, error_code, error_message, created_at, updated_at, completed_at`（`scheduler.ts:85-113`）。索引 `(status, priority DESC, created_at)` 与 `(budget_key,status)`。 |
| `task_deps` | `(task_id,depends_on)` 复合主键、外键级联，用于依赖图（`scheduler.ts:116-122`）。 |
| `task_attempts` | 自增 id；`task_id, revision, attempt_no, worker_id, lease_token, status, started_at, finished_at, error_code, error_message`；索引 `(task_id,id DESC)`（`scheduler.ts:123-136`）。 |
| `task_artifacts` | `(task_id,revision,path)` 主键、`sha256,bytes,schema_version,verified_at`（`scheduler.ts:137-146`）。按 revision 保留历史行。 |
| `budgets` | 每 `budget_key` 一行：max input/output/estimated tokens、max cost、max model calls、max agent starts、max starts/min、max pending、updated_at（`scheduler.ts:147-158`）。 |
| `usage_ledger` | 自增 id；`task_id, revision, attempt_no, budget_key, recorded_at, usage_source`；可空 actual token 字段；estimated token、model_calls、agent_starts、file_bytes_read、estimated_cost_usd、pricing_configured（`scheduler.ts:159-180`）。无 attempt 唯一约束。 |
| `scheduler_meta` | `key PK,value`，当前存 schema_version，也被 v3 orchestrator 用来存 `rebuild_needed`、last_advance 等（`scheduler.ts:182-184`；`scripts/v3-orchestrator.mjs:86-96`）。 |

SQLite 初始化：非内存库自动建父目录；`PRAGMA journal_mode=WAL; foreign_keys=ON; busy_timeout=5000`；默认 `maxConcurrent=4, leaseMs=120000, defaultMaxAttempts=3`（`scheduler.ts:64-76`）。事务封装为 `BEGIN IMMEDIATE/COMMIT/ROLLBACK`（`scheduler.ts:187-197`）。

### 1.2 任务状态机、依赖与领取

- **实际转换**：新建任务写 `pending, revision=1, attempts=0`（`scheduler.ts:293-304`）；`claimNext()` 只从 `pending` 且 `not_before<=now`、所有依赖任务均 `succeeded` 的任务领取，按优先级/创建时间排序；在一个事务里改为 `running`、`attempts+1`、写随机 UUID leaseToken、`lease_owner`、`lease_expires_at=now+leaseMs`，并插入 running attempt（`scheduler.ts:468-518`）。
- **`ready` 状态名存实亡**：它只出现在枚举、背压计数和 `cancelPending` 的输入条件中；`enqueue` 从不写 `ready`，`claimNext` 也只选 `pending`（`types.ts:15`；`scheduler.ts:252-255,388-395,476-485`）。实际主路径是 `pending → running → succeeded`，失败可回 `pending` 或终态。
- **并发限制**：`maxConcurrent` 全局，以及可选 `maxConcurrentByType`；统计当前 `running` 且租约未过期（`lease_expires_at IS NULL OR > now`）的任务数；超过时写 `lastClaimBlockedReason='concurrency:global'` 或跳过该类型（`scheduler.ts:487-500`）。
- **依赖环检测**：`wouldCycle` 用递归 CTE 检查新增依赖是否形成环，校验依赖存在及自依赖（`scheduler.ts:267-277,320-329`）。测试覆盖“按实体依赖、无需整波 barrier、拒绝环”（`production.test.ts:46-64`）。**注意**：若依赖任务终态 failed/quarantined/cancelled，依赖它的 pending 任务不会被取消或隔离，只在 `stats().pendingWithFailedDependency` 中计数（`scheduler.ts:698-703`）。
- **失败/重试**：`fail()` 仅允许当前 running 且 leaseToken 匹配；`retryable && attempts < maxAttempts` 时写 `pending` 并设指数退避 `min(60000, 500 * 2^(attempts-1)) ms`；否则写 `failed`/`quarantined`（`scheduler.ts:617-648`）。`complete()` 收到 `ok=false` 也转 `fail()`（`scheduler.ts:577-580`）。显式 `retry()` 只接受终态 failed/quarantined/cancelled，可选重置 attempts（`scheduler.ts:371-385`）。`cancelPending()` 只取消 pending/ready，写 `cancelled + SUPERSEDED`（`scheduler.ts:388-396`）。
- **租约心跳**：`heartbeat()` 只更新 `running AND lease_token=?` 的行，续到 `now+leaseMs`，返回是否恰好更新一行（`scheduler.ts:520-526`）。只有 `runWorkerRound` 在设置 `heartbeatMs>0` 时用定时器给已领取任务续租（`worker.ts:43-49,61-63`）。**v3 orchestrator 不调用 heartbeat**（全 scripts 中 heartbeat 仅见 worker 与 scheduler；`v3-orchestrator.mjs:82` 设 30 分钟 lease），因此 >30 分钟子任务存在租约过期风险。
- **过期恢复**：`recoverStale()` 选 `running AND lease_expires_at IS NOT NULL AND lease_expires_at < now`；把该 attempt 标 `timed_out/LEASE_EXPIRED`，清租约；`attempts >= maxAttempts` 时任务终态 `failed`，否则回 `pending`（`scheduler.ts:398-424`）。`claimNext()` 开头和 `runWorkerRound()` 开头都会调用它，另有 CLI `recover`（`scheduler.ts:470`；`worker.ts:33`；`v3-orchestrator.mjs:1219`）。测试覆盖过期租约回收+重试+次数耗尽（`production.test.ts:122-136`）。
- **重要边界**：`recoverStale()` 没有给刚回收回 pending 的任务加退避；`complete()/fail()` 的租约校验是事务外读取，随后事务中的 `UPDATE tasks ... WHERE id=?` 不带 `status='running' AND lease_token=?` 条件（`scheduler.ts:571-576,597-613,626-630,638-646`）。单进程同步 Node 下通常不会交错，但多进程/多 worker 并发完成同一任务时，代码层存在重复提交/覆盖账本的竞态，测试未覆盖。

### 1.3 去重、修订、幂等提交与哈希绑定

- **任务 ID 与去重**：`dedupKey = spec.dedupKey?.trim() || taskType|entityType|entityId`；`id = 'job_' + sha256('netem-task-v1|'+dedupKey).slice(0,24)`；输入先 `canonicalJson` 再 SHA-256 得 `input_hash`（`scheduler.ts:279-283`）。canonicalJson 来自 `@netem/ai`：对象键排序、丢弃 undefined 对象属性、数组内 undefined→null、非有限数→null、Date→ISO（`packages/ai/src/runner.ts:47-89`）。
- **同输入幂等**：同一 `id` 且 `input_hash`、`budget_key` 都相同，`enqueue()` 不更新该行，直接返回现有任务（包括已 succeeded 的任务）。若输入或 budgetKey 变，则 `revision+1`、重置 status=pending、attempts=0、清空租约/结果/错误/完成时间，并删除旧依赖后按新 `dependsOn` 重建（`scheduler.ts:286-331`）。测试验证相同内容（含 `note:undefined`）不增 revision，改输入才 +1（`production.test.ts:33-44`）。该幂等**仅针对入队**：不改 priority/flags，依赖相同输入时也不会随新的 `dependsOn` 清旧边。
- **完成提交门禁**：`complete()` 顺序检查：任务存在且 status=running、leaseToken 匹配；若 `ok=false` 转 fail；成功必须 `result !== undefined`；计算 `sha256(canonicalJson(result))`，若调用方提供 `resultHash` 必须一致；逐个校验 artifact（path/sha/schemaVersion 非空 → 文件存在且为非空常规文件 → SHA-256 相等）；`requiresArtifact` 时至少一个 artifact；最后在一个 `BEGIN IMMEDIATE` 事务里更新 tasks=succeeded/result/hash、attempt=succeeded、`INSERT OR REPLACE task_artifacts`、记 usage（`scheduler.ts:547-615`）。
- **提交不是幂等 RPC**：同一 leaseToken 在已成功后再次 `complete()`，第一行检查任务已非 running，会抛 `LEASE_MISMATCH`；不会返回之前的成功结果。因此“网络/进程不确定后重试 complete”需要上层先查任务并比对结果，不能期待接口幂等。测试只验证坏哈希→重试→成功，及成功状态/产物/usage（`production.test.ts:66-103`），未验证重复 complete 或跨进程竞争。
- **文件原子发布**：`writeArtifactAtomic` 写同目录 `path.pid.uuid.tmp`、`fs.writeFileSync`、`fsyncSync`、close、`renameSync` 覆盖目标，并重新读取文件算 SHA/大小（`scheduler.ts:32-47`）。只有文件 fsync，无父目录 fsync；测试经成功路径间接使用（`production.test.ts:85,90-95`）。
- **用量账本**：`recordUsage` 对未提供 metrics 的任务记 `unobservable`；actual/estimated 可空、 pricingConfigured 只有 `true` 且 `estimatedCostUsd` 有值才置 1（`scheduler.ts:528-545`）。`usageSummary` 把 provider-reported 与 tokenizer-estimate/unobservable 分栏，actual token 只累加 provider-reported，estimated 对全部行累加，成本只对 pricing_configured 行累加；无行时成本为 null（`scheduler.ts:650-681`）。测试覆盖 provider-reported 与 unobservable 不混为零（`production.test.ts:86-120`）。**注意** `taskCount` 实际是 ledger 行数而非去重任务数；实际用量字段是否可信完全依赖调用方传入的 `usageSource`。

### 1.4 预算、并发、批处理与其它模块的真实地位

- **预算/背压**：`setBudget` 写 budgets；`canAccept()` 按同预算键 pending+ready+running 数量与 maxPending 比较；`enqueue()` 只有在新建或改 revision 前才检查背压，相同输入重试不触发（`scheduler.ts:229-265,286-291`）。`budgetAllows` 检查输入/输出/估算总 token 的 used+本次估算，成本只比较 used cost，maxModelCalls/agentStarts 比较 used>=max，maxStartsPerMinute 用最近 60 秒 attempt 计数（`scheduler.ts:426-465`）。测试覆盖预算/并发/背压（`production.test.ts:138-155`）。**实现细节风险**：每分钟启动查询只统计 `a.attempt_no=t.attempts` 的当前尝试，同一任务重试的旧 attempt 不计入；成本不预估本次；v3 生产 `init` 只调用 `setBudget('v3', {})`（`v3-orchestrator.mjs:1336-1341`），即阈值全 NULL，所以真实 v3 生产没有用该预算系统限制 token/费用，用量仅事后记账。
- **`runWorkerRound`**：一次最多领取 batchSize 个任务（逐次 `claimNext`），handler 为一组 task 返回 `Record<taskId,TaskOutcome>`；可选心跳；handler 抛异常时对所有 claimed 调 fail WORKER_EXCEPTION retryable；缺失结果单个 fail HANDLER_RESULT_MISSING；逐任务 complete，complete 抛异常则尝试 fail COMPLETION_REJECTED（`worker.ts:30-89`）。测试使用内存 DB，覆盖成功合批、handler 抛错/漏结果重试（`production.test.ts:258-299`）。
- **批量上下文/任务**：`createBatchTask` 把单条任务包装成 `{results:[{id,output}]}`，系统提示只写一次 base system prompt + batch protocol，输出 JSON Schema 只写一次；parse 严格要求结果 ID 与输入顺序完全一致、无重复，再用 base.parse/validate/outputSchema 逐项校验（`context.ts:110-177`）。`buildBatchContext` 先逐项 `prepareTaskInput` 再构造 batch，inputHash 来自规范化 items（`context.ts:179-208`）。测试用 MockProvider 验证一次模型调用与逐项 parse（`production.test.ts:174-214`）。`estimateTokens` 是 CJK/其他字符启发式估算（CJK 1、其他 3.6 字符/token、空白 6 字符/token），明确不是 provider tokenizer（`context.ts:29-44`）。
- **动态分批 `planDynamicBatches`**：按 contextBudget（modelContextTokens-fixedPrompt-reserve）与 outputBudget、p95/avg/default 每项输出、复杂度、历史成功率/审核通过率调整 fill 与 maxItems；单条超限进 rejected；软上限装批；尾部小批尝试并入前批（`batch.ts:49-131`）。测试覆盖预算收紧/可靠性降低/复杂度超限（`production.test.ts:216-227`）。代码风险：合并尾批只检查 item 数与 `maxItemsNow`，**没有重算 token 硬上限**，与注释“without breaking a hard cap”不完全相符；且只用于 `production-workflow.ts`/`cost-benchmark.ts` 的计划，v3 主控制面不使用它。
- **路由 `chooseExecutionTier`**：硬编码规则：schema_validation 或 deterministicComplete→deterministic；disputed 或 reaudit→independent-review；L4/L5/L6、open_response_grade、independent_solve、semantic_audit→high-capability-model；仅当 complexity=simple 且给了 lowTierAuditPassRate 才可能 low-cost-model，否则 high-capability-model（`routing.ts:22-40`）。只有单测（`production.test.ts:229-235`），全仓源码未发现生产调用；阈值默认 0.95 也未有真实对照验证。
- **`IncrementalUnitCache`**：对象按 outputHash 存在 `objects/<stage>/<prefix>/<hash>.json`；manifest 版本 `netem-incremental-manifest/v1`，按 stage/unitId 保存 inputHash/outputHash/revision；读取缓存时验证对象文本 SHA；`runStage` 重算变化/缺失项、复用未变项、从 manifest 删除已消失 unit（不删对象文件）；`commit` 原子 rename manifest（未 fsync）；`assertAggregateEquivalent` 计算全量/增量聚合 canonical SHA 相等（`incremental.ts:30-131`）。测试仅一个简单 stage 前后复用/全量等价（`production.test.ts:238-255`）。grep 显示它只被 production 包 index/test 引用；v3 `rebuild()` 调 pipeline 且带 `--force`（`v3-orchestrator.mjs:1117`），没有使用该类；pipeline 自己另有 stage cache/coverage/knowledge 增量文件，不应与它混为一谈。
- **`applyJsonPatch`**：只支持 add/replace/remove 的非根 JSON Pointer；拒绝 `/id,/wordId,/contentHash` 及缺失路径/非法数组索引，返回新文档及 canonical SHA（`patch.ts:38-76`）。仅单测（`production.test.ts:302-325`），v3 实际 revision/preflight 走的是“完整对象替换 + 不可变字段检查”，不用此函数；实现也未显式拦截 `__proto__/prototype/constructor` 路径，作为不可信输入安全边界前需加固。

### 1.5 控制面能力的证据等级与通用性

| 能力 | 代码实现 | 有自动化测试 | 真实生产调用证据 | 通用性判断 |
|---|---|---|---|---|
| SQLite 任务/依赖/租约/重试/产物/用量模型 | 完整 `ProductionScheduler`（`scheduler.ts`） | `production.test.ts` 17 个 it（内存库/临时目录/MockProvider） | 是：v3-control.sqlite 复用同一 schema，检查点有数千成功/失败/取消记录；旧报告有 16,889 pending、56 cancelled | **需抽象后复用**：模型优秀，但应先修 CAS/幂等/attempt revision/依赖失败处理 |
| 程序化批量 worker / 批量上下文 | `worker.ts`,`context.ts`,`production-worker.ts` | 有 MockProvider 单测 | **未发现真实模型成功记录**：旧报告 `AI_NOT_CONFIGURED, stateChanged=false`；主队列只有 profile-audit 执行器 | **需抽象后复用**：批调用与逐项校验是模式；usage 分摊/超时取消/跨进程需重做 |
| 动态分批 | `planDynamicBatches`，有 CLI plan 输出 | 有 | 计划报告有，但 v3 真实循环未调用，实际是固定角色 caps | **需抽象后复用**：不要把历史启发式当已证明最优 |
| 分层路由 | `chooseExecutionTier` | 有 | 全仓源码无生产调用 | **仅 NETEM 专用/不宜复用**：L2–L6 硬编码；保留“基于证据的保守路由”思想即可 |
| 增量单位缓存 | `IncrementalUnitCache` | 有 1 个基本用例 | 未被 v3 编排调用，pipeline 的 `--force` 重建也不经此缓存 | **需抽象后复用**：内容寻址缓存+聚合等价是好模式，缺淘汰/并发锁/manifest 持久性验证 |
| 字段级 JSON Patch | `applyJsonPatch` | 有 2 个用例 | 未用于 v3 真实 preflight/revision | **需抽象后加固**：保护域路径应由领域策略注入，不硬编码 wordId |
| 原子文件发布 | `writeArtifactAtomic` | 间接 | 当前 v3 有 `complete` 的哈希验证；实际 v3 写文件多处仍是直接 writeFileSync | **可直接提炼**：临时文件+fsync+rename；补父目录 fsync/事务/清理 |
| v3 编排/E4 流水线 | `v3-orchestrator.mjs` | 无专门单测（grep 0） | 是：真实生成/预检/盲解/审核/修订/复审/绑定记录 | **抽象后复用模式**；不能原样当通用库 |
| Python Supervisor 有界分块 | `supervisor.py` | 无专门单测（grep 0） | 是：验证 5 轮 + 正式 5 轮，真实自动接续 | **抽象后复用思想**；原代码 Windows/DSH 专用 |
| 滚动槽补位 | **未实现** | 无 | 只有审计报告 P0 建议、暂停原因写着优化部署；当前代码仍 wait-all | **应新建**，不要误以为已有 |

## 2. v3/v4 编排与 E4 语义质量流水线

### 2.1 真实调用链与 Supervisor 交互

实际链路（由源码和报告互证）：

1. `D:\NETEM_DSH_Stability\scripts\supervisor.py` 持跨进程锁（Windows `msvcrt`），在 Windows 上启动一次 DSH Headless 主进程；prompt 只让主 Agent 调一次 `run_code`，其中 import `scripts/lib/drive.mjs` 并执行 `drive({tools,maxMs,maxLaunches,continuous:true})`（`supervisor.py:299-349,351-399,242-253`）。
2. `drive.mjs` 获取 `var/v3-tasks/drive.lock`，读 `active-chunk.json` 拿 mainId，循环调用 CLI：`advance → status → plan → (auto-supplement-plan) → rebuild(若dirty) → running → claim → 写 last-claim → tools.subagent`；等待活动子会话；每周期还检查 `production-pause.json`（`drive.mjs:99-229`）。
3. `v3-orchestrator.mjs` 用 `ProductionScheduler` 操作 `var/production/v3-control.sqlite`（budgetKey=v3；maxConcurrent=40、leaseMs=30分钟、maxAttempts=3）（`v3-orchestrator.mjs:20-33,79-85`）。`claim` 把任务 input 里预先生成的 promptFile 路径、唯一 name、label、outputFiles 返回给 drive；`tools.subagent` 读 prompt 文件派发全新子 Agent，名称格式 `nameBase-a<attempt>-<taskId末5位>`（`v3-orchestrator.mjs:1072-1098`；`drive.mjs:185-194`）。
4. 子 Agent 只按内联提示写指定 JSON 输出文件，不读其他文件/不写脚本的部分由 prompt 约束（非程序沙箱）。`advance` 用 `dsh-usage.mjs → dsh_usage.py` 读取主会话的 DSH v4 多帧 zstd 日志，按 `label`、`finished`、`createdAt >= startedAt-3000` 找对应子会话，再进入 `processFinishedTask()`（`v3-orchestrator.mjs:722-764`；`scripts/lib/dsh-usage.mjs:1-38`）。这是 DSH 专属的会话发现与日志解析，非通用任务执行器。
5. 每个 Headless 进程退出后，Supervisor 再调用外部确定性 CLI：`advance`、若存在本轮 `NO_SESSION` 任务且已结束子会话则 `salvage`、`rebuild`、`checkpoint`；核对 DB running=0、非零退出/超时/无 session 等判 `problems`；归档 projection cache；失败达阈值写暂停门（`supervisor.py:529-577,592-642`）。**Supervisor 不直接改任务状态、不调模型**；它直接只读 SQLite 取计数/用量（`supervisor.py:154-166,204-210`），状态变化都由被调 `v3-orchestrator` 走 ProductionScheduler（`supervisor.py:191-201`）。
6. `getMainId()` 在 orchestrator 中优先读 active-chunk.json（仅 active/pending 时），再回退环境变量和 current-session.json；Supervisor 写 active-chunk/runtime-home 并注入 DSH_SESSION_ID（`v3-orchestrator.mjs:66-75`；`supervisor.py:388-394`）。这是为修补 PTC 子运行时环境变量被清洗而加的项目内文件指针，属 DSH 专用集成。

### 2.2 任务类型与状态推进（程序验证驱动）

`TASK_TYPES = generate, preflight, fix_batch, blind, audit, repair, revise_blind, reaudit, research_repair, research_audit`（`v3-orchestrator.mjs:33`）。注意这些不在 TS 的 `ProductionTaskType` 联合中，但 `.mjs` 运行时不校验、SQLite 也无 CHECK；实际靠 JS orchestrator 把字符串直接写入。`processFinishedTask` 分发（`v3-orchestrator.mjs:766-896`）：

- **generate / fix_batch**：按 `partFilesForBatch` 检查所有分片文件存在；generate 若还有 sibling generate pending/running 则先以 partial 成功结束当前分片任务；缺分片→fail OUTPUT_MISSING retryable；全部齐全后若启用预检则为每个输入词 `enqueuePreflight`，有未完成 preflight 则结束 generate 等后续；否则 `finalizeBatch`：`merge-full-parts → check-full-batch → freeze-full-batches → make-full-blind`，再核对 blind.sourceSha256 与 frozen 文件 SHA 等于生成文件 SHA，按 `v3-blind|batchId|sha前16` 入队 blind，并 `supersedeStaleTasks` 取消/失败旧 sha 的 blind/audit（`v3-orchestrator.mjs:666-683,777-799,412-427`）。fix_batch 缺分片 fail，齐全直接 finalize（不触发 preflight）。
- **preflight**：读输出 JSON，`applyPreflightPatch` 检查 batchId/wordId/changes 数组；profile patch 仅允许非 items-only 且 wordId/lemma 匹配；每条 change 必须找到 localId 且 localId/wordId/lemma/dimension/type 不可变，直接覆盖 part 文件；若还有 sibling preflight pending/running 则 partial 完成，否则 finalize（`v3-orchestrator.mjs:355-378,801-812`）。**它没有输入快照/source hash 绑定，写 part 也不是原子写**；最终由 merge/check/freeze 兜底。
- **blind**：核对 blind.sourceSha256==当前生成文件 SHA；`validateSolve` 要求 batchId 匹配、answers 覆盖每个 blindId 恰好一次、answer 非空、confidence∈high/medium/low、ambiguous 为 boolean、rationale 为字符串；通过后以 `v3-audit|batchId|sha前16` 入队 audit（`v3-orchestrator.mjs:450-467,517-535,814-822`）。
- **audit**：`validateFullVerdict` 重读生成文件字节 SHA；要求 blind.sourceSha256、frozenPath 文件 SHA 都等于生成 SHA；verdict.batchId/sourceSha256 匹配；decisions 覆盖每个 item 恰好一次、wordId 一致、verdict∈pass/revise/reject；pass 必须 5 个 semanticAudit 布尔全 true、independentSolve.ambiguous=false、answer 非空；非 pass 必须有非空 issues；full 输入中 `needsProfile` 的每个词必须有 profileAudit，pass 必须 3 个布尔 true、非 pass 有 issues；items-only 的 profileAudits 必须为空（`v3-orchestrator.mjs:537-590`）。通过后 `bindAudit` 写 bound audit 并 `markRebuild(['profiles','knowledge','items','coverage'])`（`603-624,824-832`）。
- **repair**：plan 根据当前 bound audit 的非 pass 项/档案生成 revision start 包并 enqueue；`repair` 完成时运行 `revision-workflow.mjs apply`，按新生成文件 SHA 与 `modifiedIndexes`：若没有题被改（profile-only），程序写空 revision solve JSON、直接 `audit-package`、入队 `reaudit`；否则入队 `revise_blind`（`v3-orchestrator.mjs:834-850`）。
- **revise_blind**：核对 state.newSha、校验 solve 恰好覆盖 revision blind 包的项目，跑 `audit-package`，入队 reaudit（`852-862`）。
- **reaudit**：`validateRevisionVerdict` 校验 verdict 头 sourceSha=state.newSha=audit package sourceSha，decisions 恰好覆盖 package items，pass 布尔/无歧义同 full audit，profileAudits 恰好覆盖 profilesToAudit；随后运行 `revision-workflow.mjs bind --no-rebuild`，mark rebuild（`626-663,864-873`）。
- **research_repair / research_audit**：research repair 完成跑 `research-repair-workflow review` 生成审核包，再入队 research_audit（带 dependsOn=repair 任务 id）；research audit 完成跑 `research-repair-workflow bind`，markRebuild(['corpus-shared'])（`875-893`；`research-repair-workflow.mjs:85-145`）。

`advance` 对没有匹配子会话的处理：启动超 120 秒报 NO_SESSION retryable；子会话未结束超 45 分钟报 SESSION_TIMEOUT retryable（`v3-orchestrator.mjs:739-751`）。`salvage` 是人工/监督器专用恢复：给匹配的已结束子会话强制写回 running（token=`salvage-<id>`、10 分钟租约）再 `processFinishedTask`，只接受 failed/running 且 error=NO_SESSION 或空（`1246-1264`）。它会覆盖状态/租约，绕过正常 scheduler 转换，只宜作为恢复特例。

### 2.3 冻结、盲解、审核绑定与修订继承（最强可复用设计）

- **字节级冻结 + 盲件投影**：`make-full-blind.mjs` 算生成文件字节 SHA256，冻结副本至 `data/curation/versions/v3/<batchId>/<sha>.json`（不存在才写），盲件只保留 `blindId,dimension,type,stem,instruction,passage?,options[{key,text}]`，去除答案/解析/档案/词元等（`scripts/make-full-blind.mjs:31-58`）。blindId=`b_ + sha256(batchId|localId|index).slice(0,16)`，可复现。
- **审核内容哈希绑定**：`bindAudit` 不信任审核代理填写的 hash；它用本轮 batch 中 `canonical(CuratedWord)` 的 SHA-256 绑定每个 profileAudit.contentHash，用 `canonical(CuratedItem)` 的 SHA-256 绑定每个 decision.contentHash，并把 `sourceSha256=生成文件字节SHA` 写入 bound audit；旧 bound audit 按文本 SHA 存到 audit-history（`v3-orchestrator.mjs:52-56,603-624`）。这满足“内容一变旧审核失效、不能靠文件名或最后写入 verdict 通过”的设计。
- **修订只重新审核改动项**：`revision-workflow apply` 只允许替换 `state.targetLocalIds/targetWordIds` 中的对象、禁止改 localId/wordId/lemma/dimension/type；检查后写新生成批次（失败恢复旧文本），重跑 check-full-batch、重建 blind，记录 `state.newSha` 和被改 item 索引；只有被改题的 blind 项进入 revision blind 包（`revision-workflow.mjs:102-214`）。`bind` 时：新 verdict 只覆盖修改目标；未改题取旧 bound audit 的 decision，**只有旧 contentHash 精确等于当前 canonical 哈希才继承**，否则报 hash drift；未改档案同理；对每个修改/未改结果重新写 contentHash，旧审核归档，写新 bound audit 与 raw verdict；默认自动跑 profiles/knowledge/items/coverage 四阶段，`--no-rebuild` 供聚合（`273-360`）。
- **研究证据的最强校验是逐字原文包含**：research repair 的 supportingSentence(s) 必须被所选 corpus unit 原文 `.includes()` 且无首尾空白；optionReviews 必须恰好 4 项；独立审核后才能把 pass 映射合并到 repairs（`research-repair-workflow.mjs:85-145`）。这是领域专属但“引用必须由程序逐字核验”可抽象。研究绑定没有像 v3 审核那样的 sourceSha256 字段/全文来源哈希，只以 mappingIds 精确覆盖+前一步 review 校验，注意取证边界。

### 2.4 E4：生成后全量语义预检的真实机制

- 策略：`preflightModeFor` 先看 `experiment-plan.json` 的每批 `preflight` 覆盖，否则看 `preflight-policy.json.defaultForNewBatches`（`v3-orchestrator.mjs:303-311`）；文档称生产默认 `full`，权威基线/覆盖说明在 `docs/v4-control-plane.md:85-97`，当前策略文件路径存在但本次未单独读取其内容。
- 触发与粒度：每个新生成批（4 词一批的 E4 形态）所有分片齐全且无 sibling generate 后，为该批**每个词**入队一个 preflight 任务，priority 66，dedup 含 GEN_PROMPT_VERSION；prompt 内联该词当前档案+全部题目+固定高发缺陷清单；输入为 `part.word || input.profile`、`part.items`，通过 `allowProfile = mode==='full' && part.word` 控制是否允许改档案（`v3-orchestrator.mjs:313-353,784-790`）。
- 输出与写回：子 Agent 只写 `var/preflight/<batchId>/<wordId>.json`；程序校验 header/changes、身份字段不变后把完整替换 item/profile 写回该词 part，等所有 sibling preflight 完成后才 merge→check→freeze→blind；预检不代替独立盲解/审核（`v3-orchestrator.mjs:355-378,801-812`）。
- **证据等级**：有真实生产记录（旧审计窗口 preflight 成功 217、失败 4；正式生产检查点 preflight succeeded 728 / pending 185 / failed 16；旧 58 新批首审题 3185/3209=99.25%、档案 121/124=97.58%，`NETEM最新综合执行审计报告.md:251-255`；最新检查点 `reports/v3-execution-checkpoint.v1.md:6`）。**没有**在 `production.test.ts` 中覆盖；E4 受控小样本“3/3 批、180/180 题、12/12 档案首审全清”来自 `docs/v4-control-plane.md:97` 的实验报告/自述，不能外推为生产 100%；旧审计还记录 preflight 4 次 CHECK_FAILED 均为 L6 开放题量规结构缺失（`NETEM最新综合执行审计报告.md:254`）。
- **与 `@netem/production` 批处理的关系**：E4 的“4 词整批生成”是一个子 Agent 用一份内联大 prompt 生成 4 个词，不是 `createBatchTask` 的一次 API batch；预检是逐词独立子 Agent。两者只是同样利用“共享上下文降低重复规则成本”的思想，不是同一实现。

### 2.5 调度、补位、并发、暂停门、熔断：分别在哪里、是否已启用

| 机制 | 实现位置与事实 | 真实状态 |
|---|---|---|
| 任务级重试/退避/隔离 | `ProductionScheduler.fail/retry/recoverStale`；v3 任务 maxAttempts=3 多数；finalize check 失败转 fix_batch，最多 3 个 prior fix（`v3-orchestrator.mjs:685-695`） | 真实记录有重试、failed、SUPERSEDED；验证期曾 58 次 NO_SESSION，后由 salvage 补录（稳定性报告 `:15-16,215,244`） |
| 跨分块连续监督 | Supervisor `for i in range(1,cycles+1)`：同一 Python 进程顺序跑多个 headless chunk，每轮后 post-process，失败计数/退避；`--cycles` 默认 1 但正式运行实跑 5 轮自动接续（`supervisor.py:592-642`；`NETEM_Headless正式持续生产运行报告.md:161-180`） | **已真实启用**：正式 5/5 `ok`、自动接续 4 次，非并行 chunk |
| 队列级“补位” | `drive.mjs` 每外层循环按当前 `taskCounts` 计算 `want`，调用 orchestrator `plan` 减少/补充 generate/repair/research 配额；`continuous && supplement>0` 时调 `auto-supplement-plan.mjs --max-active-batches 2 --max-new 2` 按知识点缺口新建补充批并入队；drive 入队 `generate` 时保留已有分片只补缺失词（`drive.mjs:132-153`；`v3-orchestrator.mjs:951-1067`；`auto-supplement-plan.mjs:1-67`） | **部分真实生效**：任务/批次级补位存在；不等于槽级滚动。正式 D1–D3 无新增 supplement 记录，审计称瓶颈是 preflight 供给过量（吞吐量报告 `:16,256`） |
| 槽级滚动/空闲即补 | **当前源码未实现**。`drive.mjs` cycle 内先领最多20个，启动后进入等待循环；只在“全部已见 label 子会话 finished”或 `remaining<=45s` 时离开；启动后主循环判断 `remaining<=25s` 退出；返回后 headless CLI 仍等整棵子进程树退出。当前文件 mtime 14:08，仍为该逻辑（`drive.mjs:200-226`） | **仅提出**：吞吐量审计第13节列为 P0“建议实施/只分析不实施”（`:272-285`）；暂停门 `scheduling_optimization_deploy` 说明优化部署待进行，但读取时未发现代码改动。不要写成已上线 |
| 并发硬上限 | `drive.mjs` `MAX_RUNNING_SUBAGENTS=20` 硬编码，调用方 caps.total 也只能取 min(20,值)；默认 caps：genFull3/genItems3/blind6/audit6/repair8/research1/preflight6/supplement2/total20。每周期 `slots=min(totalCap-runningNow.length, launchBudget-launchesTotal)`，两次 claim 都带 `--max-running cycleMaxRunning`（`drive.mjs:13-14,114-117,159-182`）。`claim()` 仍按传入 limits 顺序逐个角色调用 `claimNext`（`v3-orchestrator.mjs:1082-1096`），不是全局优先级队列统一排序。scheduler 自身 maxConcurrent=40、lease 30分钟（`:82`），故只有经过 drive 才限 20；直接调 orchestrator claim 可到 40（profile 的 maxActiveSubagents=1000 更只是代理池上限，不是实际目标） | **已启用并观测**：正式3轮实际峰值20、实际平均7.71；DB running 平均19.56是摄取滞后造成的“假满”（吞吐量报告 `:90-108`）。稳定性验证与正式窗口均到20 |
| 暂停门 | 文件 `var/v3-tasks/production-pause.json`。Supervisor 启动时若 paused=true（且未 ignore）直接 exit 3；每个 chunk 循环前检查；Drive 入口与每外层循环检查；不中断已启动 chunk/已领取但尚未派发的 for 循环。资源guard触发也只是写 pause，不立即杀当前进程（`supervisor.py:339-349,474-487,592-642`；`drive.mjs:49-54,103-108,122-123,185-194`） | **已真实使用**：最终验收暂停、当前 `scheduling_optimization_deploy` 17:39:45 写入；当时 production-5 继续运行至17:45:51结束，证明是边界软门。当前 active=false、running=0 |
| 资源阈值保护 | Supervisor 每 poll 采样 V8 heapUsed 与进程 working_set；`heapUsed≥heap_guard_mb(默认1800)` 或 `WS≥ws_guard_mb(默认2500)` 时写 `runtime_resource_guard` pause；`elapsed > chunk_timeout_sec(默认1800s)` 时 `taskkill /PID /T /F` 杀自己的子进程树（`supervisor.py:437-505,474-487,645-657`） | **代码存在，生产未触发**：正式/验证窗口 guard 触发0、超时0；报告明确只代码级，未压力触发（稳定性报告 `:106-107,244,259`；正式运行报告 `:220-226,259`） |
| 失败熔断 | Supervisor `consecutive_failures`：chunk `status!='ok'` 或 cycle 异常 +1，ok 清0；≥`max_failures`（默认2）写 `supervisor_failure_circuit_breaker` pause 并退出；失败后短退避 `min(60,10*failures)`（`supervisor.py:614-633`） | **实现但未在报告的真实运行中触发**；验证/正式窗口失败0（正式报告 `:222,259`；稳定性报告 `:244,266`）。这是监督器级熔断，不是模型/provider级熔断 |
| 主队列预算/token 限制 | v3 `init` 调 `setBudget('v3', {})`；唯一 setBudget 调用；无 maxTokens/费用阈值；`projectedUsage` 只在 claim 时用（`v3-orchestrator.mjs:1336-1339`；`scheduler.ts:444-465`） | **未启用**：只有事后 usage_ledger 与外部会话审计，不是事前硬预算 |
| 自动知识点补充规划 | `auto-supplement-plan.mjs` 只读 DB/canonical，挑已审档案、已有一维以上可用题、assessable 未覆盖点≥3的词，最多2词且总点数≤48，构建 v3-supp 输入并 enqueue-supplement（`auto-supplement-plan.mjs:24-67`） | **真实运行存在**：旧审计记录 11 个补充批/12 词；最新 checkpoint 不列补充批数量；正式 D1–D3 报告每轮 `supplements: []` 或未新增，不能宣称已规模化 |

## 3. 最新真实生产快照（均来自已有报告/检查点）

- **检查点**（`reports/v3-execution-checkpoint.v1.md:3-9`；JSON updatedAt=`2026-12-23T09:45:50.990Z`）：
  - 可用题 36,713；AI 审核通过档案 4,050；AI 精编档案 4,346；任一维有可用题词 4,053；六维均有可用题 1,877；六维 mastery-ready 1,480。
  - 批次 planned 1,378 / generated 471 / audited 460；auditedItemsPass 26,651 / revise 392；auditedProfilesPass 1,285 / fail 0；invalidVerdicts 8；remainingBatches 907。
  - 任务：running 0、rebuildNeeded []；pending 合计 196（preflight185、reaudit4、revise_blind4、blind3）；succeeded 合计包含 generate304、blind376、preflight728、audit267、repair247、reaudit240、revise_blind236、fix24、research repair21、research audit22；failed 含 preflight16、audit11、generate10、fix3、blind2、repair1、research_repair1；cancelled 仅 blind4。
  - 持久化 checkpoint 的 `usage.byTaskType` 显示累计 `generate` 356 runs / 520.15M total tokens、`preflight` 789 runs / 272.87M、`blind`412/154.01M、`audit`333/189.73M、`repair`279/104.90M；全部为账本聚合（非供应商账单，含缓存）。
- **最新自动运行报告**（`NETEM_Headless正式持续生产运行报告.md:1-17,161-180,208-237`）：正式窗口 16:16:42–17:46:06（1.49h），5 个完成分块成功5、失败0；自动接续4次；宿主异常退出0、超时0、资源guard0、自动salvage0；`consecutive_failures=0`；5轮轮末归档后活动 cache 回 0。当前暂停门 `scheduling_optimization_deploy`，无运行中 chunk。Token 两种口径不能混：ledger 只含已摄取任务尝试（676 calls/57.29M tokens），完整主+子会话日志 815 calls/59.08M（含主会话、重试/通知，`report:123-159`）。
- **前期稳定性验证**（`NETEM_DSH长期运行稳定性修复与生产恢复验收报告.md:13-19,209-244`）：此前 5 轮（13:48–15:17，88.98分钟）144 个真实子 Agent、峰值并发20、5/5 exit0；修过 PTC 环境变量清洗导致 `NO_SESSION` 的项目内指针问题；15 个过期租约 recover、4 次 salvage 批次。该报告自评 PARTIAL：验证了有界分块和数据恢复，不证明多天/多周连续运行，熔断/资源guard仅代码级。
- **吞吐/Token 审计**（`NETEM_Headless生产吞吐量与性能退化专项审计报告.md:9-19,90-108,154-177,272-285`；`NETEM_Token实际用途专项审计报告.md:10-28,216-234`）：正式 D1–D3 实际子Agent平均并发7.71、峰值20，DB running均值约19.56是假满；尾部排空12m41s/13m49s/19m38s，空槽64%–75%、合计约38,408 slot-s≈10.67 agent·h；模型同角色输出速率下降约9%–26%（总162 vs 旧209 tok/s），GEN/PREFLIGHT 输出分别+15.8%/+42.5%。这些都是新架构的真实成本/退化证据。Token审计是更早的 Desktop 窗口：总Token 90%+是缓存读取；可见 reasoning+工具代码+文本共享 `outputTokens`，无独立 reasoning 明细；不能按美元计价。新 Headless 首调缓存降至约8.3k（旧约109k），所以不能拿旧单位成本外推新窗口。
- **旧程序化队列**（`reports/current-status-2026-12-22.md:72-83`；`reports/v0.3.0-production-optimization.md:21-45`）：主 `scheduler.sqlite` 曾有 16,889 pending、56 cancelled；实际 completed 的 approach/course/L6 cohort/L1/inevitable 运行用独立 SQLite 账本逐项 record（`scripts/record-*-production.ts` 把已产生的审计/盲解结果写成 scheduler 任务与工件，属于记账/回放，不是自主 worker 驱动生产）；主队列程序化 worker 仅完成 profile-audit 路径，缺 provider 时返回 `AI_NOT_CONFIGURED,stateChanged=false`，其余大规模类型未接执行器。

## 4. 逐项通用性判断（给新框架的建议口径）

| 能力/模式 | 判断 | 理由与提炼方式 |
|---|---|---|
| 任务/依赖/租约/attempt/产物引用/用量账本的字段模型 | **需抽象后复用（优先）** | 结构与“运输批次 vs 实体任务分离”的 dedupKey 思路很通用；但状态枚举/类型应业务可扩展；至少修：complete/fail 在事务内按 `(lease_token,status)` CAS；拒绝过期 token 完成；complete 幂等（同 token 重试返回同结果或对账）；TaskAttempt 唯一键含 revision，更新带 revision；失败依赖的后续任务显式阻塞/取消；启动限速按所有 attempt 计；budget 前后校准。SQLite 可做单机 MVP，多机换 Postgres/外部队列。 |
| 输入规范化和 canonical SHA/内容绑定 | **可直接提炼** | 纯函数 + SHA256 + canonical JSON 很通用；注意 canonicalJson 版本应作为哈希域一部分（v3-orchestrator 的 canonical 是手写实现，与 @netem/ai 的 canonicalJson 并不完全等同，需要固定/域隔离）；对象键排序、undefined 丢弃等规则写进协议版本。 |
| 原子产物发布 + 产物声明校验 | **可直接提炼** | 先写临时文件、fsync、rename、返回 sha，完成后校验 existence/non-empty/hash/schema；补上目录 fsync、清理临时文件、内容存储层接口。新框架别把绝对路径/本地文件当唯一产物模型，抽象 blob ID。 |
| 盲解投影与独立审核 + contentHash 绑定 | **抽象后复用（核心）** | 把“答案/解析/元数据从待审输入剥离”“审核结论 sourceVersion+itemContentHash 绑定”“旧 verdict 不能自动沿用”做成通用复审管线；具体布尔字段（glossAccurate 等）、审核员 AI/人工边界由业务定义。必须保持：审核输出不写 hash，绑定器计算 hash；审核覆盖完整；任何非 pass 有具体 issues。 |
| 只复审改动项、其余按精确 hash 继承 | **抽象后复用（核心）** | revision-workflow 的 `oldHash===currentHash` 才携带旧结论 + 归档旧版本是很好模式；适用于任何“编辑后复审”。需补：修改项 hash 生成规则固定版本、不可变字段由 schema 配置、文件写入事务化/原子化、审计历史写前日志。 |
| 生成→语义预检→结构校验→冻结→盲解→审核→修订→复审→发布 | **抽象后复用（流程模式）** | E4 的价值是“先由同阶段质量代理粗筛，再独立盲解与审核；不牺牲独立门”；但预检不是通用必需，需 A/B/成本评估。当前实现高度耦合 NETEM 词条/题目/文件路径，不能直接拿 `v3-orchestrator` 当通用引擎。 |
| 任务批次/角色配额/队列补给 | **需抽象后复用** | `drive` 的固定角色 caps、按当前 DB 计数调整 want、auto-supplement 的“按缺口补充”可抽象为容量预算/配额调度器；槽级补位需新写为 event-driven/lease-aware refill，不要沿用 wait-all。 |
| 运行时监督（有界一次性 worker、外部 post-processing、投影缓存归档、暂停/熔断） | **思想可复用，代码仅 DSH/Windows 专用** | 模式：把长寿命宿主换成有界进程；每次从持久状态恢复；外部采样资源；边界时停发；停止/失败后确定性摄取；缓存与持久日志分离；连续故障熔断。实现应换跨平台进程管理/容器，不要带死路径、任务等 DSH 细节。 |
| 批次调用封装/动态批量/分层路由/增量单位缓存 | **需抽象后复用；当前实现多数未入主生产** | 批量模板、输出契约一次描述、ID 顺序校验、输入哈希缓存都通用；但 usage 分摊、fold 预算 bug、可靠性阈值缺证据、硬编码任务维度和路径必须移除。路由的 L1–L6 规则完全 NETEM-only。 |
| 字段级 patch | **抽象后复用（低优先）** | 安全 JSON Patch 有通用价值，但当前未入生产、保护路径硬编码、需防原型链；新框架应先定义“可编辑字段策略”而不是复制 `id/wordId/contentHash` 判断。 |
| 研究阅读映射的逐字原文/四选项审核 | **仅 NETEM 专用** | 资料形态与题型规则强绑定；可借鉴“程序校验引用逐字存在于源文”的思想，不复制工作流/字段。 |
| 程序化 SQLite 队列通过 `.mjs` 直接绕 TS 联合类型 | **不宜复用** | 任务类型无运行时校验，实际超出枚举；新框架用任务注册表/schema 校验或数据库约束。 |

## 5. 本次新框架不应照搬的内容

1. **NETEM 业务构念与词表**：L1–L6、5500 词、`wordId/lemma/dimension/senseLocalId/knowledgeLabel/taskFamily/distractorType`、每词3题/证据池规则、mastery-ready、5500固定边界、知识点补充口径等；这些在 `types.ts:1-11`、`routing.ts:4-9,29-31`、`v3-orchestrator.mjs:112-127`、`docs/full-content-production-v3.md:32-126` 中；只能作为业务插件，不应进入通用内核。
2. **判断题/开放题特定审核字段与规则**：五个 `semanticAudit` 布尔、profile 三个布尔、L6 semantic_text concepts/contradictions、A–D四选项/唯一正解、盲解 confidence/ambiguous 的精确枚举、preflight 硬编码词例（`excellent/exceptional/...`）等（`v3-orchestrator.mjs:326-335,563-585`）。通用框架只保留可配置的 verdict/coverage/check schema。
3. **文件布局与命名假设**：`var/full-input/<batchId>.json`、`var/full-parts/<batchId>/NN-lemma.json`、`data/curation/...`、`var/full-revision-work/<batchId>/state.json`、`data/reviews/reading-mappings-review-part<N>.json` 等硬编码（`v3-orchestrator.mjs:99-105,100-109`；`revision-workflow.mjs:63-77`；`research-repair-workflow.mjs:18-22`）。通用层应定义 ArtifactStore、版本不可变 key、内容哈希和路径生成策略。
4. **`v3` 的“文件写完再 DB complete”双写模型照搬时需补一致性**：内容在 FS、状态在 SQLite、审核绑定又依赖文件读取；崩溃窗口靠 advance/salvage 对账（`processFinishedTask` 多次 `exists` 后 `completeTask`；`completeTask` 对缺失文件静默跳过，`v3-orchestrator.mjs:704-711`）。新框架要把内容写入/登记做成可验证提交（outbox/两阶段/对账器），并保证 DB 成功必然对应完整产物。
5. **Windows/DSH 专有细节**：`supervisor.py` 的 `msvcrt.locking`、`windll.kernel32.GlobalMemoryStatusEx`、`taskkill.exe /T /F`、`CREATE_NO_WINDOW`、硬编码 `D:\next\DSH NEXT`/node/Python PATH；`NODE_OPTIONS --require host_probe.cjs --expose-gc`；DSH headless `--profile headless --json --permission-mode danger-full-access --approval-policy never`；`%USERPROFILE%/.dsh/sessions` 的 `session.v4.jsonl.zstd` 多帧 zstd、`childSessions` 按 label/createdAt 的启发式匹配、`tools.subagent`/PTC 环境变量清洗与项目内 `active-chunk.json/runtime-home.json` 指针（`supervisor.py:20-40,169-188,316-337,386-398,483-487`；`v3-orchestrator.mjs:66-75,722-751`）。这些是宿主适配层，应该封装成 Runner/Inspector 接口，不应污染通用调度器。
6. **全局单机假设**：SQLite + 本机文件 + 单 drive.lock + 单 supervisor 锁适合单机；跨机器需外部队列、共享对象存储、分布式租约/fencing；`ProductionScheduler` README 也承认仅单机多 worker（`packages/production/README.md:62-66`）。
7. **不照搬“同阶段预检作为默认质量保险”的强耦合**：E4 真实把首审通过率拉高，但增加约 25% 子Agent工时/Token（旧窗 PREFLIGHT 占子 Agent 23.6% Token，`NETEM最新综合执行审计报告.md:254`；吞吐报告 `:13,73`），且模型输出更长导致整体变慢。新业务应先做小规模 A/B，再决定是否设默认预检；预检不应替代独立审核。
8. **不照搬旧 `@netem/production` 的预算/路由/批量“已实现”宣传**：README/报告把它们列为能力（`packages/production/README.md:9-16,33-38`），但源码/配置表明 v3 未启用真预算、routing 未调用、动态分批未入 v3、IncrementalUnitCache 未接线、patch 未入生产。新设计文档应区分 library capability / wired path / live evidence。

## 6. 对新框架最关键的工程风险清单（源码级）

1. **租约/提交的原子性**：`complete` 的 lease 校验先读后事务；更新不加 token/status 条件；`fail` 同。需 `UPDATE ... WHERE id=? AND status='running' AND lease_token=? AND revision=?` + 检查 changes=1，否则多 worker 竞态可能双完成/双记 usage（`scheduler.ts:571-646`）。
2. **完成幂等**：重试同一 lease 的 complete 会抛 LEASE_MISMATCH；需以 `(taskId, attempt, idemKey)` 记录终结结果或让上层先对账；否则网络重试被记为失败。
3. **attempt 账本跨 revision**：`task_attempts` 无 `(task_id,revision,attempt_no)` 唯一约束；`fail()` 更新只按 `task_id,attempt_no`，旧 revision 同编号 attempt 可能被覆盖（`scheduler.ts:123-135,636-637`；`enqueue` revision 重置 attempts 位于 `:305-317`）。
4. **v3 租约无续期**：30分钟 lease、无 heartbeat；>30分钟子会话若遇到 claim/recover 可能被重领/重做；`SESSION_TIMEOUT` 45分钟才处理（`v3-orchestrator.mjs:82,747-748`）。应定期 heartbeat 或让子任务租约较长/可续期。
5. **v3 预算不生效**：`setBudget('v3',{})`；没有实际 token/费用护栏，只有队列并发与外部采样；新框架要真正强制预算，须在 claim 前预占、完成后结算、超限隔离/停线。
6. **批量 worker usage 分摊**：`scripts/production-worker.ts:170-193` 把整批调用的 usage 只赋给第一个 `valid` 任务，其余任务写 provider-reported 但 input/output undefined、modelCalls=0；`recordUsage` 会以 estimated tokens 兜底并插入 provider-reported 行，`projectedUsage` 与实际 `usageSummary` 口径会扭曲（`scheduler.ts:434-440,528-543,650-680`）。应改为调用级账本 + 任务分摊表，或明确整批只记一次而非伪按任务拆。
7. **暂停边界不是实时取消**：Supervisor/drive 只在轮/周期边界检查；已领取的任务在 for 循环继续 launch；资源guard只写 pause 不 kill；需区分“停止新领取”“取消/终止已领取”“等待当前任务”，并提供幂等 drain。
8. **v3 结果契约弱于 scheduler 通用性**：`v3` 多数任务未设 `requiresArtifact`，`completeTask` 只登记存在文件、缺失跳过，`schemaVersion` 常回退到 `netem-v3-artifact/v1`；真正的结构校验在 `processFinishedTask` 的外围脚本（`v3-orchestrator.mjs:428-476,697-714,766-896`）。新框架不要把“任务 succeeded”当业务产物已通过验证。
9. **状态查询/对账依赖文字日志**：`advance` 通过 DSH 日志 label/时间窗找子会话，非唯一 run ID；`salvage` 可绕过 lease 强制写 running；仅适合专用适配层且需严格审计，不应成为通用恢复路径（`v3-orchestrator.mjs:734-745,1246-1264`）。

## 7. 不确定性与未验证点（必须保留）

1. **未连接 SQLite**：本报告没有直接查询 `v3-control.sqlite`/`scheduler.sqlite`；表结构与字段来自当前迁移源码，生产计数来自 checkpoint/reports。故无法独立验证当前库是否与迁移完全一致、有无手工表/行、数据完整性、行级审计；只能确认代码使用同一 schema 且报告互相对齐。
2. **未运行测试**：`production.test.ts` 17 个用例已读，稳定性报告称 `npm test` 9 文件/139 通过，但本次未重跑；无 v3-orchestrator/Supervisor/drive 的自动化测试（grep `*.test.*` 命中 0），它们的行为证据主要来自真实运行报告/日志，不是单元测试。
3. **没有程序化 worker 真实模型成功记录**：只发现 `AI_NOT_CONFIGURED` 和 `record-*` 回放记账；不能断言 `production-worker.ts` 在真实 provider 下的批输出解析、用量分摊、重试/隔离已经生产验证。
4. **滚动补位是否“正在开发”**：读取到的源码与文件 mtime 显示未部署，审计只给方案；暂停原因 `scheduling_optimization_deploy` 可能意味着部署准备中，但本次没有看到实现/提交/测试，不应把意图当已实现。读取后若文件被修改，结论以新版本为准。
5. **Supervisor 熔断/资源guard/超时**：仅有代码和阈值，报告明确未在真实压力中触发；不能声称已验证其实际杀进程/保留现场/恢复流程。
6. **provider 报告 usage 的真实性**：`v3` 的 `usageOf(child)` 把 DSH 日志汇总标为 `provider-reported`（`v3-orchestrator.mjs:697-703`）；DSH 日志 usage 与 provider 原始计费之间无直接账单校验；旧 Token 审计还指出无独立 reasoning tokens、无缓存/美元计价、字符分摊只是估算。成本/用量只能当观测指标，不可当财务账。
7. **`v3` 的 E4 效果与质量口径**：99.25%/97.58% 是旧窗口的 AI 审核结果，humanApproved=0、未校准，不能证明真实学习效果或人工效度；预检、审核均为 AI，新 Headless profile 与旧 Desktop profile 未做严格 A/B（正式报告 `:260`；吞吐报告 `:196-198`）。
8. **`IncrementalUnitCache`/`planDynamicBatches`/`chooseExecutionTier`/`applyJsonPatch` 的通用生产成熟度**：只有小规模单测/计划报告；未见到它们在高并发、跨进程、真实模型失败、恶意 JSON Pointer 下的验证。
9. **`current-source` 与运行中版本可能漂移**：本次读到 `drive.mjs` mtime 14:08、`v3-orchestrator.mjs` 14:24、`supervisor.py` 14:27；正式运行在 16:16 之后，且当前暂停可能伴随后续部署。读取的是某一时刻快照；报告数字时点各异（Token/综合审计是 12-22 旧 Desktop，吞吐是 17:07–17:24，正式运行报告 17:46）。比较时不能混时点/分母。
10. **`ready` 状态/依赖失败**：`ready` 未真正生成；依赖失败留 pending 未自动处理；测试未覆盖；属源码观察到但未在真实生产造成事故的潜在问题。`maxStartsPerMinute` 重试漏计、尾批 fold 可能超预算、`applyJsonPatch` 原型路径等也是代码审阅发现，未真实触发/未写回归。
11. **没有证据证明旧 Desktop home live cutover 已完成**：稳定性报告说原用户 home 下 `.dsh` 的 1.34GB 投影缓存未切；新 Headless 用隔离 home 正常工作，与此无直接冲突，但不能宣称旧环境已清理。

## 8. 最重要的 15 条原始证据

1. `packages/production/src/scheduler.ts:83-185`：实际创建 `tasks/task_deps/task_attempts/task_artifacts/budgets/usage_ledger/scheduler_meta` 七表，schema_version=3；这是数据模型的一手来源。
2. `packages/production/src/scheduler.ts:279-333`：dedupKey→稳定 job id、canonical input_hash；同输入同预算不新增 revision，输入变更才 revision+1、重置任务并重建依赖。
3. `packages/production/src/scheduler.ts:398-424`：过期租约仅在 `lease_expires_at<now` 时回收为 pending 或 failed；`claimNext`(468-518) 创建 running attempt 并设 lease；`heartbeat`(520-526) 只续匹配 token 的 running。
4. `packages/production/src/scheduler.ts:547-615`：complete 门禁（lease/result/hash/非空常规文件/SHA/schema/requiresArtifact）和单事务写 task+attempt+artifact+usage；验证不是仅凭 handler 返回值。
5. `packages/production/src/worker.ts:30-89`：runWorkerRound 批量领取、可选心跳、handler 异常全部重试、缺失结果标记、逐任务 complete；`production.test.ts:258-299` 用内存数据库和普通模拟 handler 验证，不涉及真实模型。
6. `packages/production/src/production.test.ts:32-166,174-255,302-325`：17 个 it 覆盖去重/依赖环/产物校验/unobservable usage/stale lease/预算背压/quarantine/批量 context/动态批量/路由/增量缓存/worker/patch；`:memory:` 与 MockProvider 是测试边界。
7. `scripts/v3-orchestrator.mjs:82`：`new ProductionScheduler(... {maxConcurrent:40, leaseMs:30*60*1000, defaultMaxAttempts:3})`；结合 `:1337` `setBudget('v3',{})` 和未调用 heartbeat，可证 v3 并发/租约真实配置及无预算硬限。
8. `scripts/v3-orchestrator.mjs:537-590`：validateFullVerdict 逐项核对生成/盲件/冻结哈希、覆盖完整、pass 布尔全真与非 pass issues；`603-624` bindAudit 以 canonical JSON SHA 绑定每条 item/profile 内容哈希并归档旧绑定。
9. `scripts/revision-workflow.mjs:273-335`：修订 bind 只接受改目标精确覆盖；未改 item/profile 必须旧 contentHash===当前 canonical hash 才 carry-forward，否则报 hash drift；旧审核归档，新 contentHash 重写。
10. `scripts/v3-orchestrator.mjs:951-1067`：plan 按 manifest/已有分片/当前 bound audit 非 pass/研究队列生成任务；`:766-896` advance 仅程序验证通过才推进 generate/preflight/blind/audit/repair/reaudit/research。
11. `scripts/lib/drive.mjs:13-17,114-117,159-176,200-226`：实际硬并发20、角色 caps、两次 claim、启动后等待所有已见活动子会话 finished 或临近预算才进下一 cycle、剩余≤25s退出；这是“槽级滚动未实现”的直接代码证据。
12. `D:\NETEM_DSH_Stability\scripts\supervisor.py:191-201,231-253,529-576`：Supervisor 用 subprocess 调 node v3-orchestrator，读只读 DB，通过 prompt 注入 drive，chunk 后确定性执行 advance/salvage/rebuild/checkpoint；这不是模型改状态的通道。
13. `D:\NETEM_DSH_Stability\scripts\supervisor.py:474-487,592-642`：资源 guard=heapUsed≥1800/WS≥2500 写暂停；timeout=1800s kill own tree；max_failures 默认2 触发 supervisor_failure_circuit_breaker；`645-657` CLI 参数。报告未真实触发 guard/熔断。
14. `NETEM_Headless生产吞吐量与性能退化专项审计报告.md:154-177,272-285`：正式 D1–D3 maxMs=240s 导致尾部12m41s/13m49s/19m38s、空槽64–75%、总计38,408 slot-s；P0“滚动补位+延迟摄取”仅为建议，源代码当前未实现。
15. `reports/v3-execution-checkpoint.v1.md:3-9` 与 `NETEM_Headless正式持续生产运行报告.md:10-17,208-226`：最新 checkpoint usable 36,713/auditedProfiles 4,050/ready 1,480、running=0、pending196；正式5/5 chunk成功、failed0、自动接续4次；当前暂停门 scheduling_optimization_deploy。另 `reports/v0.3.0-production-optimization.md:36,45` 记录旧主队列16,889 pending/56 cancelled及 `AI_NOT_CONFIGURED,stateChanged=false`。

## 9. 一句话建议

把 NETEM 的经验提炼为“**可内容寻址、可冻结、可复审、可恢复的工件工作流**”：保留任务账本、强哈希绑定、盲解/审核隔离、修订只重审改动、缺口驱动补任务、外部有界监督；但不要复制它的业务构念/路径/DS，先实现事务内租约 CAS、幂等完成、事务性产物登记、真实预算与按调用分摊用量、事件驱动的槽级补位，再谈扩展。
