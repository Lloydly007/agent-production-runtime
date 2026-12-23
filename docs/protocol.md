# 任务、工作流与 Worker 协议（v1）

## 1. 任务模型

Application 通过 PlanningContext.propose_task 提交 TaskProposal：

| 字段 | 含义 | 规则 |
|---|---|---|
| dedup_key | 工作流内幂等键 | 非空；定义哈希不同但键重复会抛 IDEMPOTENCY_CONFLICT；改变定义/配置版本时应更改键（如带版本） |
| task_type | 应用定义的任务种类 | 由 Application.execute / validate 分派，核心不枚举业务类型 |
| role | 角色 | 参与角色容量、WIP、上游 guard、独立审核判断 |
| backend | 执行后端名 | 必须是配置中声明的后端；省略用 default_backend |
| input | JSON 对象 | 任务参数与领域输入；canonical JSON 参与 input_hash |
| depends_on | dedup_key 列表 | 所有依赖必须存在/同批定义；检测环；只有 succeeded 解锁 |
| input_artifacts | [{name, version_id, digest?}] | 精确引用不可变 artifact_version；digest 可省略或用于声明校验；物化为只读 inputs/ 文件 |
| priority | 数值，默认 50 | 越大越优先；加等待老化后排序 |
| max_attempts | 整数 ≥1，默认 3 | 含首次尝试 |
| timeout_ms | 整数 ≥1，默认 60000 | 每次 attempt 的执行超时 |
| budget_key | 可空 | 关联 budgets 表资源上限 |
| estimated_tokens | 整数 ≥0 | 领取前预算投影 |
| is_rework | bool | 应用于返工率统计 |

持久 task 还包含：id、workflow_id、config_version、input_hash、status、attempts、not_before_ms、current_attempt_id、created_at_ms、updated_at_ms、completed_at_ms、error_code/class/message、result_hash。任务定义在入队后不可变：相同 dedup_key 仅接受相同定义哈希；重新规划不能静默改变既有任务。

## 2. 幂等与规划协议

- Application.plan(ctx) 必须是确定性、幂等的：只根据持久状态/配置通过 ctx.propose_task / ctx.request_submission 表达动作；重复执行不得产生重复任务。Runtime 在状态变化后及空闲时重复调用 plan。
- ctx.get_task(key)、ctx.list_tasks、ctx.head、ctx.version、ctx.versions、ctx.reviews、ctx.latest_review、ctx.submission_for_version、ctx.submissions 提供只读查询。
- 动态分支不靠固定 DAG 声明：planner 观察到某个版本、审核 verdict 或失败状态后，创建修订/复审/补充/提交动作。示例 A/C 展示了 revise → re-audit → submit 分支。
- 提交动作由 run_plan_cycle 在规划事务后执行；失败记 artifact.submission_rejected，不修改成功任务；planner 不应重复请求已确定无法通过的动作（避免事件噪声）。
- WIP 限流：role_wip_limits 按 pending+running；max_pending 按 pending；超限提案跳过，下游因依赖被跳过而延后；入队使用一个事务。

## 3. 状态机

任务状态：pending → running → succeeded；running → pending（可重试失败/租约回收）；running → failed（不可重试/耗尽）；预留 quarantined/cancelled。任务状态不允许非法迁移（SQLite 触发器）。

尝试状态：running → succeeded / failed / timed_out / abandoned / cancelled。每次 claim 生成 attempt_id、随机 lease_token（只存 SHA-256）与 result_nonce（只存 SHA-256）。

失败类别：transient、rate_limited、timeout、resource、backend、contract、conflict、permanent、cancelled、dependency、policy。若 Worker/后端未显式给出 retryable，由配置 scheduler.retry.retryable_classes 决定（默认 transient/rate_limited/timeout/resource/backend 可重试）。退避 = min(max_delay, base * factor^(attempt_no-1))，可选确定性抖动。

## 4. 工作区与 Worker 输入

每个 attempt 获得 runtime_dir/work/attempts/<attempt_id>/：

~~~text
request.json          完整 ExecutionRequest（任务 input、输入成果元数据/路径、nonce、应用配置、限制等）
inputs/<slot>.json    输入成果的只读副本，来自 CAS
artifacts/            Worker 输出文件目录
prompt.txt            DSH 等 CLI 后端的文本提示（仅相应后端写）
stdout.log / stderr.log（进程后端）
result.json           结构化输出 manifest（必须）
~~~

Worker 不得修改 inputs/，不得读取无关宿主文件/凭据（后端环境边界见 security.md）。

## 5. result.json manifest v1

~~~json
{
  "protocol_version": 1,
  "task_id": "t_...",
  "attempt_id": "a_...",
  "nonce": "<request.result_nonce 原样回显>",
  "ok": true,
  "result": {"structured": "JSON object"},
  "usage": {"source": "reported", "input_tokens": 120, "output_tokens": 80, "cache_read_tokens": 0, "model_calls": 1, "agent_starts": 1},
  "artifacts": [
    {
      "logical_key": "kb-item:demo",
      "kind": "knowledge_item",
      "schema_version": "kb-item/v1",
      "media_type": "application/json",
      "path": "artifacts/kb-item_demo.json",
      "base_version_id": null,
      "metadata": {"tag": "draft"},
      "declared_sha256": null
    }
  ],
  "reviews": [
    {
      "gate": "independent_review",
      "artifact_version_id": "v_...",
      "artifact_digest": "<sha256>",
      "verdict": "pass",
      "criteria_version": "kb-review/v1",
      "findings": []
    }
  ],
  "finished_at_ms": 1798000000000
}
~~~

失败 manifest：ok=false 且 error={code,message,class,retryable}；失败尝试不提交成果/审核，但若有已报告 usage 仍记入账本。

校验规则：
1. protocol_version=1；task_id/attempt_id 精确匹配；nonce 与当前 attempt 的 nonce hash 匹配。
2. result 必须对象；artifacts/reviews 必须列表；usage.source ∈ {reported, estimated, unavailable} 且数值为非负整数。
3. artifacts[].path 必须为工作区内相对路径，拒绝绝对路径、.. 与解析后越界；拒绝符号链接逃逸；非空、大小 ≤ quality.max_artifact_bytes。
4. 框架从复制进 CAS 的实际字节计算 digest；declared_sha256 只作不一致时拒绝的附加断言，从不作为权威值。
5. 同一 manifest 内 logical_key 不得重复；同一 attempt 对同一 logical_key 只能产生一版。
6. 版本写入必须带正确 base_version_id：首次 null；后续必须等于当前 head，否则 ARTIFACT_BASE_CONFLICT。
7. reviews 只能指向当前 task 的 input_artifacts 之一（禁止自审），digest 必须匹配输入；verdict ∈ pass/revise/fail。
8. Application.validate 可做领域 schema/引用/程序断言；失败则以 contract 错误结束本次 attempt，不创建版本/审核/提交。
9. 提交成功后，结果、成果版本、审核记录、用量与事件在同一事务可见；不存在「任务成功但审核漏写」的中间状态。

## 6. 质量门与提交协议

~~~python
QualityPolicy(
    name="kb-item-policy",
    version="v1",
    gates=(
        GateRequirement("independent_review", "kb-review/v1", "pass", True),
    ),
)
~~~

- 每个 gate 取该 artifact_version 的最新审核（按 seq 最大）。历史 pass 不覆盖较新的 revise/fail。
- criteria_version 必须与 policy 一致；独立门要求 reviewer_role 不同于 producer_role，reviewer_task 不同于 producer_task。
- 策略由 Application.policy_for(artifact_version) 按 kind 等元数据提供；框架不知道业务规则含义。
- 提交键 submission_key 幂等；同一版本不能有两个提交。新版本产生后，旧版本不再是当前 head，新提交键提交旧版本会被拒绝。
- 程序校验（测试/结构检查）也建模为审核型任务：任务验证通过后以 pass verdict 写入 review 记录（如示例 B 的 tests_passed 和示例 C 的 evidence_verified），从而统一进入版本绑定与审计。

## 7. 事件协议

事件持久在 SQLite events 表（append-only 触发器保护），并可用 apr events 导出 JSONL：

~~~json
{"ts": "2026-12-23T10:00:00.000+00:00", "ts_ms": 1798000000000, "kind": "task.succeeded", "workflow_id": "...", "task_id": "t_...", "attempt_id": "a_...", "role": "generator", "data": {"attempts": 1, "ingest_latency_ms": 12, "artifacts": ["v_..."], "reviews": []}}
~~~

主要事件：task.enqueued、plan.throttled、task.claimed、worker.started、task.succeeded、attempt.failed、task.retry_scheduled、task.failed、task.requeued、task.lease_expired、task.recovered_from_outbox、outbox.*、artifact.version_created、review.recorded、artifact.submitted、artifact.submission_rejected、usage.recorded、runtime.epoch_started/epoch_finished/drain_started/force_drain/paused/resumed、worker.timeout_detected、worker.lease_lost、ingest.discarded_*、planner.failed。Supervisor 独立 JSONL 日志使用同一信封字段并追加 epoch/supervisor_pid。

## 8. 版本与演化

- protocol_version、schema_version、policy.version、criteria_version、config_version 共同提供可追踪的契约版本。
- 任务入队后不可变；应用升级配置时需提升 config_version 并调整受影响 dedup_key（或新 workflow/运行目录），避免幂等冲突。
- 尚未实现 schema migration 工具：数据库 schema_version=1，升级需要备份/新目录/迁移脚本（路线图）。
