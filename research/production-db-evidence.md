# APR 生产数据库与运行证据只读审计

- **审计时点**：2026-12-23 17:47:46–17:51（Asia/Singapore，UTC+08:00）；SQLite 内部时间均以 UTC `Z` 存储，本文同时标注 UTC 与本地时间。
- **审计对象**：`D:\桌面\考研英语` 的生产状态数据库、最新报告与只读进程快照。
- **隔离方式**：未运行任何生产脚本，未修改源目录；仅将 SQLite 主文件、WAL/SHM 复制到 `D:\APR\research\db-snapshot`，在副本上以 `mode=ro` + `PRAGMA query_only=ON` 打开；只导出 schema、计数、状态分布、时间范围和聚合数字，未导出题目、提示、答案、文本正文、任务 ID、去重键、租约令牌或凭据。
- **结论适用范围**：这是两个离线快照时点的证据，不是实时监控；数据库事实不等同于对业务内容质量的独立认证。

## 1. 结论摘要

1. **现役队列/控制面数据库是 `var/production/v3-control.sqlite`**。`scripts/v3-orchestrator.mjs:21,82` 显式把该文件传入 `ProductionScheduler`；`reports/v3-execution-checkpoint.v1.json` 与最新运行报告也把它列为控制面证据。`var/pipeline.sqlite` 只是旧式命令运行/stage-cache 账本；`var/production/scheduler.sqlite`、各 `*-run.sqlite` 已不是当前队列；`data/production/*.sqlite` 不存在。
2. **副本完整，T1/T2 一致**：`integrity_check=ok`、`quick_check=ok`、`foreign_key_check=0`；T1（17:47:46）与 T2（17:49:35）主文件 SHA-256 完全相同，均为 `2a008132812af8fdea262b14fdf16ceeef8f2548950c202160d95bf500b691ab`；复制时 WAL 均为 0 字节。
3. **T1 生产状态**：tasks 共 2,709；`succeeded=2465`、`pending=196`、`failed=44`、`cancelled=4`、`running=0`。数据库没有字面量 `completed`，成功终态是 `succeeded`。pending 构成为 preflight 185、reaudit 4、revise_blind 4、blind 3；这 196 条均 `attempts=0`、无租约、无 `not_before` 延迟。
4. **最近业务状态写入**：最后 task `updated_at/completed_at` 为 2026-12-23T09:45:12.023Z（17:45:12.023 +08）。截至 T2（17:49:35）主文件仍未变化。
5. **当前没有活跃生产任务或监督器**：17:49:20 的只读进程扫描未见 `supervisor.py`、`v3-orchestrator.mjs`、`full-progress.mjs` 或 Headless 生产宿主；外部观测器 `production_report.py --daemon`（PID 23088）仍在运行。暂停门 `var/v3-tasks/production-pause.json` 自 17:39:45 +08 起为 `paused=true`（原因 `scheduling_optimization_deploy`），`active-chunk.json` 显示分块已于 17:45:51.075 +08 结束，`supervisor_state.json` 显示 `paused=true`、`last_status=ok`、`consecutive_failures=0`。这与 pending 196 未被继续领取一致。
6. **确有实际数据的机制**：2,739 条 task_attempts、205 条 `failed_retryable`、48 条 `timed_out/LEASE_EXPIRED`、176 个任务经历多次尝试、2,465 个成功任务均有 artifact 记录、2,465 个 `result_hash` 均可由 `result_json` 重算命中。
7. **必须保留的结构性异常**：
   - 有 **1 条过期约 29.55 小时的 `running` attempt 残留**，挂在 1 个 `failed` 的 `research_repair` 任务（revision 3）上；该任务仍保留 2026-12-22T04:44:43.353Z 已过期的租约字段。因为该任务状态已是 `failed`，`recoverStale()` 只扫 `status='running'` 的任务，不会清掉此残留。
   - **33 个 `succeeded` 任务的最新 attempt 不是 `succeeded`**（27 条最新为 `failed_retryable`、5 条为 `failed`、1 条为 `timed_out`）；它们全部发生在正式生产窗口之前。另有 10 组 `(task_id, revision, attempt_no)` 重复的 attempt 行；`usage_ledger` 有 52 个自然键重复对（56 条多余行），也全部在正式生产窗口之前。
   - **预算与 artifact 强制标记基本停留在 schema 层**：`budgets` 只有 1 行且所有 `max_*` 均为 NULL；任务估算 token 均为 0；`requires_artifact` 全部为 0；`usage_ledger.pricing_configured` 全为 0、`estimated_cost_usd` 全为 NULL。Artifact 虽仍实际写入并带哈希，但不是由 `requires_artifact` 强制触发。
   - 数据库侧能验证 artifact 文件级 SHA-256 元数据、task 输入/结果哈希；**不能仅凭数据库声称审核文件内部的逐项 `contentHash`/`sourceSha256` 已重新核验**，那需要读取业务 artifact 正文，超出本次只读聚合范围。

## 2. 现役数据库定位

| 候选 | 判定 | 证据 |
|---|---|---|
| `var/production/v3-control.sqlite` | **现役队列/控制面** | `v3-orchestrator.mjs:21` 定义 `DB_PATH`，`:82` 以 `new ProductionScheduler(DB_PATH,{maxConcurrent:40,leaseMs:30*60*1000,defaultMaxAttempts:3})` 打开；`node:sqlite` 使用 WAL。报告检查点与 DB 的 task/usage 聚合逐项一致。 |
| `var/pipeline.sqlite` | 旧式命令运行/stage-cache 账本，不是队列 | 只读副本：`journal_mode=delete`，表 `runs=1351`、`stage_cache=11`；`runs` 状态 `ok=1342, failed=8, running=1`。最后一次 `finished_at=2026-12-23T09:45:40.017Z`，确实随最近 rebuild 被写过，但没有 task/attempt/lease/budget 表。其 1 条 `running` 账本行是残留迹象，不构成生产控制进程证据。 |
| `var/production/scheduler.sqlite` | 非现役 | 这是 `ProductionScheduler` 无参时的默认文件名（`packages/production/src/scheduler.ts:64`），但现役 orchestrator 显式覆盖为 `v3-control.sqlite`。文件 mtime 为 2026-12-22 02:33:47 +08，未参与本轮刷新。 |
| `var/production/approach-run.sqlite`、`course-run.sqlite`、`inevitable-run.sqlite`、`l1-profile-run.sqlite`、`l6-cohort-run.sqlite` | 非现役 | 均为 2026-12-22 01:50–02:35 +08 的一次性工作流运行库；其 WAL 为 0，SHM 更新可能来自只读打开。 |
| `data/production/*.sqlite` | 不存在 | `data\production` 目录不存在。 |
| `var/netem.sqlite` | 旧库 | 主文件仅 4,096 字节，WAL 停留在 2026-12-21；不是 v3 控制队列。 |

**判定**：生产队列与任务证据以 `v3-control.sqlite` 为准；`pipeline.sqlite` 的 `runs/stage_cache` 不应与 task 队列计数混用。

## 3. 快照、只读完整性与边界

- **副本位置**：`D:\APR\research\db-snapshot\v3-control-T1`、`v3-control-T2`、`pipeline-T1`。原始 SQLite 文件从未在本次审计中以读写方式打开。
- **T1**：复制窗口 2026-12-23 17:47:46.332–46.378 +08；主文件 6,148,096 字节，mtime 2026-12-23T09:45:43.711Z；WAL 0 字节（mtime 09:46:33.624Z）；SHM 32,768 字节。
- **T2**：复制窗口 17:49:35.837–35.875 +08；主文件字节数、mtime、SHA-256 与 T1 一致；WAL 仍为 0；SQLite 副本的 SHM 在只读查询期间由 SQLite 更新，主文件/WAL 未变。
- **非原子复制说明**：使用文件级 `Copy-Item`，不是 SQLite backup API，因此不能宣称获得了严格事务原子快照。两次复制窗口约 45 ms，复制前后源主文件长度/mtime 未变、WAL 为 0，且间隔约 109 秒的 T2 主文件哈希一致，故本次一致性与聚合可信度高；但这是基于观测的稳健性，不是原子性保证。
- **离线检查**：Python 3.13.9 / SQLite 3.50.4，`file:...?mode=ro`、`PRAGMA query_only=ON`。`integrity_check=[ok]`、`quick_check=[ok]`、`PRAGMA foreign_key_check` 行数 0、`journal_mode=wal`、`page_size=4096`、`page_count=1501`、`freelist_count=0`、`user_version=0`、`application_id=0`。
- **foreign_key_check 的边界**：schema 只有 `task_deps` 声明了外键；tasks/task_attempts/task_artifacts/usage_ledger 之间没有声明外键。因此另查聚合引用：无 task 的 attempt=0、无 task 的 artifact=0、无匹配 attempt 的 usage 行=0、悬挂 dependency=0。

## 4. 表结构（CREATE TABLE 摘要）与索引

完整列定义与原始 DDL 摘要见 `db-snapshot/v3-control-T1/schema.json`。核心结构：

| 表 | 主键/唯一键 | 关键字段与用途 |
|---|---|---|
| `tasks` | `id` PK；`dedup_key` UNIQUE | `task_type, entity_type, entity_id, dedup_key, input_json, input_hash, revision, status, priority, attempts, max_attempts, budget_key, estimated_input_tokens, estimated_output_tokens, requires_artifact, lease_token, lease_owner, lease_expires_at, not_before, result_json, result_hash, error_code, error_message, created_at, updated_at, completed_at`。任务队列主表。 |
| `task_attempts` | `id` INTEGER PK AUTOINCREMENT | `task_id, revision, attempt_no, worker_id, lease_token, status, started_at, finished_at, error_code, error_message`；每次领取写入一条，含独立租约令牌。 |
| `task_artifacts` | `(task_id, revision, path)` PK | `sha256, bytes, schema_version, verified_at`；完成时登记的产物文件级哈希/字节数/校验时间。 |
| `task_deps` | `(task_id, depends_on)` PK | 两个外键均指向 `tasks(id)` `ON DELETE CASCADE`；任务依赖。 |
| `usage_ledger` | `id` INTEGER PK AUTOINCREMENT | `task_id, revision, attempt_no, budget_key, recorded_at, usage_source, input_tokens, output_tokens, reasoning_tokens, cached_input_tokens, input_chars, output_chars, estimated_input_tokens, estimated_output_tokens, model_calls, agent_starts, file_bytes_read, estimated_cost_usd, pricing_configured`。 |
| `budgets` | `budget_key` PK | `max_input_tokens, max_output_tokens, max_estimated_tokens, max_cost_usd, max_model_calls, max_agent_starts, max_starts_per_minute, max_pending, updated_at`。 |
| `scheduler_meta` | `key` PK | `value` JSON 文本：最近 advance/rebuild、`rebuild_needed`、版本等。 |

**索引**：

- `idx_tasks_status ON tasks(status, priority DESC, created_at)`
- `idx_tasks_budget ON tasks(budget_key, status)`
- `idx_attempts_task ON task_attempts(task_id, id DESC)`
- `idx_usage_budget ON usage_ledger(budget_key, recorded_at)`
- 外加 `tasks.dedup_key` 唯一约束/主键隐式自动索引；无其他显式索引。

**状态与约束**：schema 没有 CHECK 约束来限制状态枚举；实际观测的 task 状态为 `pending/running/succeeded/failed/cancelled`，attempt 状态为 `running/succeeded/failed_retryable/failed/timed_out`。`quarantined` 在代码/schema 中存在，但两张表观测均为 0。`scheduler_meta.schema_version=3`，无独立 migration 历史表。

**相关代码行为**：`ProductionScheduler` 的 `claimNext` 在事务中置 task 为 `running`、写 `lease_token/worker_id/lease_expires_at`、插入 `task_attempts(status='running')`；`complete` 校验租约令牌、重算并检查 `result_hash`、核验 artifact 文件存在/非空/SHA-256/schema 后再置 task 和 attempt 为 `succeeded`；`fail` 支持可重试回落 `pending` 或终态；`recoverStale` 只处理 task 状态仍为 `running` 且租约过期的记录。

## 5. 采样时点的计数、时间与状态关系

### 5.1 行数

| 表 | T1 行数 |
|---|---:|
| tasks | 2,709 |
| task_attempts | 2,739 |
| task_artifacts | 4,342 |
| task_deps | 21 |
| usage_ledger | 2,736 |
| budgets | 1 |
| scheduler_meta | 7 |

`sqlite_sequence` 自增高水位：`task_attempts=2739`、`usage_ledger=2736`，没有已删除尾部空洞的迹象。

### 5.2 task 状态

| 状态 | 数量 | 备注 |
|---|---:|---|
| succeeded | 2,465 | 成功终态；均有 `completed_at`、`result_json`、`result_hash`、artifact |
| pending | 196 | 全为 `attempts=0`、无租约、无 `not_before` |
| failed | 44 | 全部有 `completed_at/error_code`；31 个 1 次尝试、5 个 2 次、8 个 3 次 |
| cancelled | 4 | 均为 blind，`attempts=0`，有 `completed_at` |
| running | 0 | 与 checkpoint `running=[]` 一致 |
| quarantined | 0 | — |
| **合计** | **2,709** | — |

按任务类型 × 状态：

| task_type | succeeded | pending | failed | cancelled |
|---|---:|---:|---:|---:|
| audit | 267 | 0 | 11 | 0 |
| blind | 376 | 3 | 2 | 4 |
| fix_batch | 24 | 0 | 3 | 0 |
| generate | 304 | 0 | 10 | 0 |
| preflight | 728 | 185 | 16 | 0 |
| reaudit | 240 | 4 | 0 | 0 |
| repair | 247 | 0 | 1 | 0 |
| research_audit | 22 | 0 | 0 | 0 |
| research_repair | 21 | 0 | 1 | 0 |
| revise_blind | 236 | 4 | 0 | 0 |

终态错误码（failed+cancelled 共 48 条有 `error_code`）：`CHECK_FAILED=23`、`ABANDONED=11`、`SUPERSEDED=7`、`VERDICT_INVALID=4`、`SOLVE_INVALID=2`、`REPAIR_APPLY_FAILED=1`。有 36 个 failed 任务在未耗尽 `max_attempts=3` 时终止，8 个耗尽后终止；是否可重试由错误码决定。

### 5.3 attempt 状态与时间

| attempt 状态 | 数量 | 说明 |
|---|---:|---|
| succeeded | 2,434 | 有 `finished_at` |
| failed_retryable | 205 | 可重试失败记录 |
| failed | 51 | 终态失败 |
| timed_out | 48 | 错误码全为 `LEASE_EXPIRED` |
| running | 1 | 过期孤立残留，详见 §5.5 |
| **合计** | **2,739** | 涉及 2,509 个不同 task |

- `task_attempts.started_at` 范围：2026-12-22T03:48:16.328Z → 2026-12-23T09:38:16.755Z。
- `finished_at` 范围：2026-12-22T03:52:58.673Z → 2026-12-23T09:45:12.023Z（唯一缺失 `finished_at` 的是那条 running 残留）。
- attempt 编号分布：attempt_no=1 有 2,519 行、=2 有 177 行、=3 有 43 行；176 个任务有 attempt_no>1。
- 尝试错误码前列：`NO_SESSION=73`、`LAUNCH_FAILED=59`、`VERDICT_INVALID=48`、`LEASE_EXPIRED=48`、`CHECK_FAILED=23` 等。
- 反复尝试的实际证据：task 表 `attempts=1` 2,333 个、=2 134 个、=3 42 个；`failed_retryable` 与 `timed_out` 均非空。

### 5.4 最近活动与 pending 含义

| 项 | 时间（UTC / +08） |
|---|---|
| task 最早 created | 2026-12-22T03:48:01.495Z / 11:48:01.495 |
| task 最新 created | 2026-12-23T09:45:11.994Z / 17:45:11.994 |
| task 最新 updated / completed | **2026-12-23T09:45:12.023Z / 17:45:12.023** |
| attempt 最新 started | 2026-12-23T09:38:16.755Z / 17:38:16.755 |
| attempt 最新 finished | 2026-12-23T09:45:12.023Z / 17:45:12.023 |
| 最近 5 分钟内有 updated 的 task | 49（相对 T1 17:47:46） |

- 最后完成的 20 个任务被 `scheduler_meta.last_advance` 记录为 `at=2026-12-23T09:45:12.024Z`、`summary={succeeded:20,failed:0,pending:0}`。
- `scheduler_meta.last_rebuild` 为 `at=2026-12-23T09:45:40.132Z`，5 个 stage（profiles/knowledge/corpus-shared/items/coverage）返回码均为 0，合计约 27,914 ms；`rebuild_needed=[]`。更早的 `last_rebuild_error` 停留在 2026-12-22T04:48:02.786Z（profiles 阶段），不是本次失败。
- 196 个 pending 全部没有 attempt、租约或 backoff；结合暂停门与无控制器进程，最合理解读是**队列有意停住、未开始领取**，而不是 196 个运行中任务。T1/T2 之间没有任何 task 状态变化。

### 5.5 running 与 succeeded 的详细对账、stale/retry/revision

1. **当前活跃 running = 0，但残留 1 条 running attempt**：
   - task：`research_repair`，状态 `failed`，`error_code=ABANDONED`，revision=3，`attempts=1`，`completed_at=updated_at=2026-12-22T04:19:19.775Z`。
   - attempt：revision=3、attempt_no=1、状态 `running`、`started_at=2026-12-22T04:14:43.353Z`、`finished_at=NULL`、`error_code=NULL`。
   - 任务上的三个租约字段仍非空：`lease_token`、`lease_owner`、`lease_expires_at=2026-12-22T04:44:43.353Z`；该过期时刻距 T1 已约 29.05 小时，attempt 已 running 约 29.55 小时（106,382.979 秒）。
   - 这是全库唯一一个 task 仍保留租约字段的记录，也是唯一一个 `task_attempts.status='running'` 记录。按 scheduler 源码，`recoverStale()` 只查 `tasks.status='running'`，不会回收挂在 failed task 上的残留；仅凭 DB 不能还原造成该状态的调用序列。
2. **最新 attempt 与 task 终态有 34 条不一致**：
   - 33 个 `succeeded` 任务的最新 attempt 不是成功：27 条 `failed_retryable`、5 条 `failed`、1 条 `timed_out`，分布为 audit 5、blind 5、fix_batch 1、generate 2、preflight 6、repair 8、research_repair 1、revise_blind 5。
   - 1 个 `failed` 任务的最新 attempt 仍 `running`（即上面的残留）。
   - 这些异常全部发生在正式生产窗口开始（2026-12-23T08:16:42.533Z）之前；34 条不一致中在正式窗口内为 0 条。对账：2,432 个 succeeded 任务的最新 attempt 为 `succeeded`，加上 33 个最新 attempt 非成功的 succeeded 任务，恰为 2,465 个 succeeded 任务。
   - 代码层面，`salvage` 路径直接 SQL 将 failed/running 任务改回 running，`complete()` 只把仍为 running 的对应 attempt 置 succeeded；这可解释“任务已 succeeded 但旧 attempt 未成功”，但本文未用历史事件逐条证实，因此只作为与数据一致的机制解释。
3. **修订（revision）只有 1 个任务**：
   - 2,708 个任务 revision=1，1 个任务 revision=3；没有 revision=2 的任务终态。该任务即上述 `research_repair`。
   - 它的 3 条 attempt 行：revision 1/attempt 1 `succeeded`、revision 2/attempt 1 `succeeded`、revision 3/attempt 1 `running`；2 条旧 revision succeeded attempt 不被当前 task 终态覆盖。
   - 该 failed task 名下仍有 2 条旧 revision 的 artifact 行（total artifact 中仅此 2 行归属 failed task，且属于非当前 revision）；其余 4,340 行均归属 succeeded task 当前 revision。
4. **retry/reset 污染自然键**：
   - `task_attempts` 2,739 行对应 2,729 个不同 `(task_id,revision,attempt_no)`；10 对重复（每对 2 行）。其中一个 `repair`（最终 succeeded，revision=1）有 6 条 attempt 行：两轮各 attempt_no=1/2/3，同 revision 重用 attempt_no。
   - `usage_ledger` 2,736 行对应 2,680 个不同 `(task_id,revision,attempt_no)`；52 对重复（48 对 2 行、4 对 3 行），多出 56 行；其中 36 对在 token/model_calls 等值上不同（即不是完全相同的镜像行）。全部重复记录的时间范围最晚到 2026-12-23T06:36:48.976Z，早于正式生产窗口。
   - 这说明 attempt/usage 的历史不能把自然键当唯一键来推断“每键仅一次执行”；做历史去重或成本归因时必须先处理手工 retry/reset/salvage 造成的重复。

## 6. 机制实际数据 vs 仅 schema

| 机制/字段 | 是否实际有数据 | 数据库证据与结论 |
|---|---|---|
| task_attempts / 重试 | **是** | 2,739 条 attempt；205 `failed_retryable`、51 failed、48 timed_out；176 任务有 attempt_no>1；仅 8 个 failed 任务耗尽 max_attempts。实际重试与 lease 过期重试有历史记录。 |
| 租约字段 | **有历史/无活跃任务** | 每次 attempt 的 `lease_token`、`worker_id` 均非空（2,739 个不同 token）；当前 task 上租约仅剩 1 条 failed 任务残留，无 running task。不存在当前可据 DB 声称活跃的租约；无法验证租约令牌的密码学强度，未输出 token。 |
| 依赖 `task_deps` | **是（少量）** | 21 行、21 个 task、21 个 parent；所有 parent 当前均 succeeded，无悬挂；仅 `task_deps` 有声明外键。 |
| 幂等/去重键 | **是，带小缺口** | 2,709 个 `dedup_key` 全唯一；`input_hash` 2,709/2,709 等于存储 `input_json` 的 SHA-256；`job_` ID 可由 `netem-task-v1` 与 `dedup_key` 拼接串的 SHA-256 前 24 位复算 2,705/2,709，4 个 preflight ID 不符合当前公式（可能历史 ID；未输出原值）。`enqueue` 对同 ID/不同 hash 会 revision+1/reset attempts，实际仅 1 个任务 revision>1。 |
| 结果哈希 | **是** | 2,465 个 succeeded task 的 `result_hash` 均非空、64 位小写十六进制，且 2,465/2,465 可由存储 `result_json` 重算命中；succeeded 中 result_json/result_hash 无缺失。 |
| Artifact 文件哈希/审核产物 | **是，有例外残留** | 4,342 行 artifact、2,466 个不同 task；SHA-256 格式全部合法（4,342/4,342），字节数均>0（合计 201,807,198 B，单文件 81–317,702 B），schema 全为 `netem-v3-artifact/v1`。归属 succeeded task 当前 revision 的 4,340 行其 `verified_at` 全部等于 task `completed_at`；succeeded 任务无 artifact 的为 0。audit/reaudit 分别 267/240 个 succeeded 任务各有对应 artifact 行（267、480 行）。另有 2 条旧 revision artifact 属于 failed revision3 任务。`bytes` 是登记值，不是逐文件重新哈希。 |
| Audit 内容哈希绑定 | **DB 只能证明文件级绑定元数据** | `task_artifacts` 只存 `path/sha256/bytes/schema_version/verified_at`；逐 decision 的 `contentHash`、`sourceSha256` 是绑定审核 JSON 内部字段（由 `bindAudit` 生成），不是 `v3-control.sqlite` 的独立列。本次未读取业务文件，故不声称这些内部绑定已重新核验；只确认审核任务存在成功终态和文件级 artifact 元数据。 |
| 预算控制 | **基本仅 schema/空配置** | 1 行 budgets（budget_key=`v3`），9 个上限字段全部 NULL；tasks 估算 input/output tokens 非零数均 0；`requires_artifact` 全部 0；usage 的 `pricing_configured` 全部 0、`estimated_cost_usd` 全部 NULL。因此 DB 层没有可观测的 token/成本/调用/并发预算约束被配置；`maxConcurrent`、leaseMs 等在进程参数/代码中，不存于此表。 |
| 用量账本 | **是，数值可观，口径需小心** | 2,736 行（2,586 `provider-reported` + 150 `unobservable`），覆盖 2,509 个 task。累计 input=54,630,188、output=78,572,343、cached_input=1,325,384,704、model_calls=9,712、agent_starts=2,586、rows=2,736。`reasoning_tokens`、`estimated_input/output_tokens` 非空数 0/或全 0；`input_chars/output_chars/file_bytes_read` 全 0；不能从账本验证推理 token、字符数、读文件字节或美元成本。 |
| `requires_artifact` 强制门 | **否** | 2,709 个任务 `requires_artifact=0`；artifact 的写入是 orchestrator 在每次 `completeTask` 显式传入 files 并调用 Scheduler 校验，非该标志触发。 |
| `quarantined` 状态 | **仅 schema/代码** | task_attempts 与 tasks 当前无 quarantined 行；不能据此说该分支在历史执行过。 |

**usage 重复的量化影响**：全账本口径与每个自然键仅取一条（MAX id）相比，多出 input_tokens 324,822、output_tokens 836,910、cached_input_tokens 8,572,544、model_calls 90、agent_starts 15；这是历史 52 对重复自然键的额外账本行贡献。正式生产窗口（见 §8）144 条 usage 行全部唯一且 provider-reported，因此报告中的窗口增量不受这一历史重复影响；但“全库累计每次尝试独立成本”的解读需先去重/按执行事件归因。

## 7. 当前生产控制进程与运行证据

### 7.1 只读进程扫描（2026-12-23 17:49:20.611 +08，`Win32_Process`）

- **未发现现役生产控制器**：没有命令行/脚本标记命中 `supervisor.py`、`v3-orchestrator.mjs`、`full-progress.mjs`、Headless 生产宿主或 `active-chunk` 的进程。
- 观察到的是 Desktop DSH 主进程及其 Electron 子进程、一个 artifact-session host-daemon node、一个 rea MCP node、以及：`pythonw.exe` PID 23088（启动 17:25:23.586 +08），命令行 `D:\NETEM_DSH_Stability\scripts\production_report.py --daemon --poll-sec 60 --report-interval-sec 300 --max-hours 72`。它是在后台刷新报告的独立观测器，不是生产调度器。
- 因此不能把 DSH Desktop/本次审计自身进程误算成生产控制进程；在扫描时点没有可归属的 Supervisor/Headless 生产主进程。

### 7.2 暂停门与控制状态文件

- `var/v3-tasks/production-pause.json`：mtime 2026-12-23T09:39:45.7418212Z；内容字段 `paused=true`、`reason=scheduling_optimization_deploy`、`at=2026-12-23T09:39:45.605Z`。
- `D:\NETEM_DSH_Stability\state\supervisor_state.json`：mtime 2026-12-23T09:45:51.0788846Z；`paused=true`、`runs_total=10`、`consecutive_failures=0`、`last_status=ok`、`last_exit_code=0`、`last_run_id` 指向已结束的 production-5。
- `var/v3-tasks/active-chunk.json`：mtime 17:45:51.075 +08；`active=false`、`pending=false`、`capturedAt=09:34:10.232Z`、`endedAt=09:45:51.075Z`。
- `var/v3-tasks/last-claim.json`：mtime 17:38:16.943 +08，`count=0`、`dispatch=[]`。
- **解释边界**：这些文件与“无控制器进程 + 队列无 running task + WAL 0 + T1/T2 无变化”相互印证为生产暂时停住；但仅凭单次进程表不能证明所有短生命周期进程均不存在，也没有在 DB 中直接记录 supervisor PID。

### 7.3 最新文件 mtime 时间线（+08）

| 时间 | 文件/事件 |
|---|---|
| 17:39:45.605（文件 mtime .741） | 暂停门置为开启 |
| 17:45:12.023 | task 最后 updated/completed；`last_advance` 09:45:12.024Z |
| 17:45:40.019 / .132 | `pipeline.sqlite` 写入 / `last_rebuild` 完成 |
| 17:45:43.653 / 17:45:43.711 | `full-production-status.v1.json` 生成 / `v3-control.sqlite` 主文件 mtime |
| 17:45:50.990 | `v3-execution-checkpoint.v1.json`（及 .md .991） |
| 17:45:51.075 / .078 | active-chunk 结束 / supervisor_state mtime |
| 17:46:15.517 | 最新运行报告 `NETEM_Headless正式持续生产运行报告.md` 刷新（正文生成时间 17:46:06.545） |
| 17:46:33.624 | `v3-control.sqlite-wal` mtime，长度 0 B |
| 17:47:46.332–.378 | T1 副本 |
| 17:49:19.927 | 源 `v3-control.sqlite-shm` mtime（无 WAL 数据/主库改动） |
| 17:49:20.611 | 只读进程扫描 |
| 17:49:35.837–.875 | T2 副本（主文件哈希同 T1） |

**读法**：主库 mtime 早于一次 checkpoint/rebuild 收尾，WAL 在之后清零/检查点化并保持 0 字节；之后 SHM 的 mtime 可被只读连接刷新，不代表产生了新业务写入。业务任务最新活动时间应以 DB 内 `updated_at`/`completed_at` 为准（17:45:12 +08）。

## 8. 与报告声明的对账

### 8.1 支持的部分

1. **检查点任务计数完全一致**：`v3-execution-checkpoint.v1.json` 的 `tasks.counts` 与 T1 DB 按 task_type×status 的 10 类聚合逐项相等；`tasks.running=[]`、`rebuildNeeded=[]` 一致。其 `updatedAt=2026-12-23T09:45:50.990Z`，`capturedAt=09:45:45.496Z`。
2. **检查点 usage 完全一致**：报告 `usage.byTaskType` 按 10 种任务类型与 DB `usage_ledger JOIN tasks` 的 runs/modelCalls/inputTokens/outputTokens/cacheReadTokens/agentStarts/totalTokens 全字段相等。DB 全量：rows 2,736、model_calls 9,712、input 54,630,188、output 78,572,343、cache 1,325,384,704、agent_starts 2,586；报告总 token `1,458,587,235 = input+output+cache` 可复算。
3. **full-production-status 与 checkpoint 的内部数值一致**：`generatedAt=2026-12-23T09:45:43.653Z`；其 `totals` 的 planned/generated/audited/passed/revise/profiles/invalidVerdicts，以及 `canonical` 的 usable/aiAuditedProfiles 和 total/usable/candidate/quarantined/rejected，均与 checkpoint 中对应字段相等（如 usable 36,713、AI audited profiles 4,050、planned 1,378、generated 471、audited 460、passedItems 26,651、reviseItems 392）。**但这是报告间一致性，不是对 canonical 业务文件的独立复算。**
4. **最新运行报告的正式生产窗口数字可复算**：以报告定义的生产启动 `2026-12-23T08:16:42.533Z` 为界，DB 中：
   - started_at 在该时点之后的 attempt：**144 行、144 个任务，全部 `succeeded`，每个任务恰 1 次，error_code 全为空**；没有 running/重试/重复成功 attempt。
   - 该窗口内 completed 的 task：144 个，全部 succeeded；updated 的 task 276 个（另有 132 个 pending 入队）。
   - usage 中 recorded_at 在该时点后的记录：**144 行，全部 provider-reported**；model_calls=676、input=3,697,783、output=7,010,752、cache=46,577,792、agent_starts=144。与报告 §4 的 ledger 增量一列逐项相等。
   - 窗口内 artifacts：284 行、144 个任务；audit 任务成功 18 个、reaudit 8 个，与报告 §9 的窗口口径一致（只验证任务/产物元数据聚合，不验证审核决定的业务正确性）。
5. **当前暂停/无运行分块声明得到支持**：报告写明当前 Supervisor 未检测到、暂停门 `scheduling_optimization_deploy` 开启、当前无运行中分块；与 17:49 的进程扫描、暂停门文件、supervisor_state、active-chunk、DB `running=0` 和 T1/T2 一致性相符。
6. **未配置计价的声明被 DB 支持**：`pricing_configured` 全 0、`estimated_cost_usd` 全 NULL，故报告只报 token/调用数、不报美元成本是符合数据库事实的。

### 8.2 需要限定或提示的口径

1. **“0 次过期/孤立租约恢复（检查 0 次）”只在正式窗口口径下成立**：DB 内确实存在 1 条 2026-12-22 遗留的 `running` attempt 和 failed task 过期租约字段；窗口内新增 attempt 全 succeeded、无异常。报告若被解读为“全库不存在孤立 running/租约”，则与数据库不符。
2. **“已完成/成功任务”与 DB 字面量**：报告中的 succeeded 数与 DB 的 `status='succeeded'` 对齐；若外部以“completed”称呼，DB 应查 `status='succeeded'` 或 `completed_at`，不存在 `status='completed'`。
3. **全库 usage_ledger 累计是“所有账本行求和”，不是去重后的独立尝试用量**：52 对自然键重复（56 多出行）均在正式窗口前；按自然键去重后累计 model_calls 少 90、input tokens 少 324,822、output tokens 少 836,910、cache 少 8,572,544、agentStarts 少 15。报告本身已注明重试可能多次计账；数字可复算，但资源/成本/效率分析应避免把它当作唯一尝试数或每任务精确成本。窗口增量 144 行则没有该重复问题。
4. **内容/质量指标不在本次 DB 审计可证实范围**：`usableItems=36,713`、AI audit profiles=4,050、六维 ready=1,480、knowledge covered=27,222 等来自 canonical/coverage/业务 artifact；本次只确认 `full-production-status` 与 checkpoint 的内部一致性，未读取 canonical 题目、提示、档案去独立重算。`full-production-status` 的 batch 计数（如 auditedBatches=460）与 DB 中 audit 任务数（succeeded 267）也不是同一口径，不能直接用任务表复算批次质量指标。
5. **报告称“生产窗口内 complete/succeeded attempt 仅144、无失败重试”有 DB 支持**；但窗口外的 33 条任务/attempt 状态不一致说明历史 salvage 使日志并非完全关系一致，不能外推“全库任何时刻 attempt 与 task 一一对应”。

## 9. 关键不确定性

- **快照非原子**：文件级复制，不是 SQLite backup API；T1/T2 哈希一致、WAL=0、复制期间源 mtime/size 未变，降低了撕裂风险，但不构成严格事务边界证明。
- **时点性**：所有计数只对应 T1/T2 这两个时点；若之后解除暂停门或重启生产，状态会变化。本文未执行任何写操作，也未终止/重启任何进程。
- **进程可见性**：单次进程枚举可能漏掉极短命进程；未附加调试器、未读取生产环境变量或凭据；不把 Desktop DSH 进程当作生产。
- **原因与意图**：DB 能证明残留和重复行的存在，不能单独证明每个异常的人工操作意图；salvage/reset 等解释来自源码路径与数据的吻合。
- **外部文件哈希与审核内容**：未读取/重算磁盘上 artifact 当前 SHA-256，未验证报告称的审核内部 `contentHash/sourceSha256` 与当前生成文件的一致性；只验证了 DB 中记录值格式、时间与任务状态关系。
- **legacy 账本残留**：`pipeline.sqlite` 有 1 条 `running` run 行，因缺少活动控制器且主库 WAL=0，本文不据此判断存在活跃进程，但它说明 legacy ledger 存在未清零状态，未进一步追溯到具体命令。

## 10. 证据文件

- `D:\APR\research\production-db-evidence.md`（本报告）
- `D:\APR\research\production-db-evidence.v1.json`（紧凑聚合证据，含机器可读关键数字；无业务正文/ID/token）
- `D:\APR\research\db-snapshot\v3-control-T1\`：`v3-control.sqlite`、`-wal`、`-shm`、`schema.json`、`aggregates.json`、`deep-anomalies.json`、`report-comparison.json`、`copy-metadata.json` 及本次只读脚本
- `D:\APR\research\db-snapshot\v3-control-T2\`：第二时点副本与 `copy-metadata.json`
- `D:\APR\research\db-snapshot\pipeline-T1\`：legacy `pipeline.sqlite` 只读副本、`schema.json`

**最终判定**：`v3-control.sqlite` 是唯一现役生产任务/控制面数据库；其基本完整性、主要计数、哈希/幂等机制均有实际数据，且与最新检查点和窗口资源增量吻合。当前生产处于暂停且无控制器运行状态。数据库同时暴露了若干历史恢复残留（1 条 stale running attempt/过期租约、33 条任务/attempt 终态不一致、10 对 attempt 自然键重复、52 对 usage 自然键重复）以及预算/强制 artifact 标志未实际启用的问题，报告的解释应限定在相应窗口和口径内。
