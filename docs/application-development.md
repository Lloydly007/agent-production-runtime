# 上层应用开发指南

## 1. 最小 Application

Application 是唯一的业务适配入口；核心不要求修改任何模块。工厂函数接收 application_config 字典并返回 Application 子类实例。

~~~python
from apr.application import Application
from apr.model import GateRequirement, QualityPolicy, Usage, ValidationOutcome

REVIEW = "my-review/v1"
POLICY = QualityPolicy("my-policy", "v1", (GateRequirement("independent_review", REVIEW, "pass", True),))

class MyApp(Application):
    name = "my-workflow"
    config_version = "my-app/v1"

    def __init__(self, config=None):
        super().__init__(config)

    def policy_for(self, artifact):
        if artifact.get("kind") == "my_document":
            return POLICY
        return None

    def plan(self, ctx):
        draft_key = "doc:item-1:draft"
        task = ctx.get_task(draft_key)
        if task is None:
            ctx.propose_task(
                dedup_key=draft_key,
                task_type="write_document",
                role="writer",
                backend="mock",
                priority=60,
                input={"topic": "sample"},
                max_attempts=3,
                timeout_ms=30000,
            )
            return
        if task["status"] != "succeeded":
            return
        head = ctx.head("doc:item-1")
        if head is None:
            return
        version = ctx.version(head["artifact_version_id"])
        reviews = ctx.reviews(version["id"], "independent_review")
        if not reviews:
            audit_key = f"doc:item-1:audit:v{version['version']}"
            if ctx.get_task(audit_key) is None:
                ctx.propose_task(
                    dedup_key=audit_key, task_type="review_document", role="reviewer",
                    backend="mock", priority=70, depends_on=[draft_key],
                    input_artifacts=[{"name": "draft", "version_id": version["id"], "digest": version["digest"]}],
                    input={"item": "item-1"},
                )
            return
        latest = ctx.latest_review(version["id"], "independent_review")
        if latest["verdict"] == "pass" and ctx.submission_for_version(version["id"]) is None:
            ctx.request_submission("doc:item-1", version["id"], f"submit:doc:item-1:v{version['version']}")
        elif latest["verdict"] == "revise":
            rev_key = f"doc:item-1:revise:from-v{version['version']}"
            if ctx.get_task(rev_key) is None:
                ctx.propose_task(
                    dedup_key=rev_key, task_type="revise_document", role="writer", backend="mock",
                    priority=80, is_rework=True, depends_on=[f"doc:item-1:audit:v{version['version']}"],
                    input_artifacts=[{"name": "draft", "version_id": version["id"], "digest": version["digest"]}],
                    input={"findings": latest["findings"], "expected_base_version_id": version["id"]},
                )

    def execute(self, ctx):
        if ctx.task_type == "write_document":
            ctx.write_artifact("doc:item-1", {"text": "hello"}, kind="my_document", schema_version="doc/v1")
            ctx.set_result({"written": True})
            ctx.set_usage(Usage.estimated(input_tokens=10, output_tokens=10, model_calls=0, agent_starts=1))
        elif ctx.task_type == "review_document":
            draft = ctx.read_input_json("draft")
            verdict = "pass" if draft.get("text") else "revise"
            ctx.add_review("draft", gate="independent_review", verdict=verdict, criteria_version=REVIEW,
                           findings=[] if verdict == "pass" else ["text missing"])
            ctx.set_result({"verdict": verdict})
            ctx.set_usage(Usage.estimated(input_tokens=5, output_tokens=5, model_calls=0, agent_starts=1))
        elif ctx.task_type == "revise_document":
            draft = ctx.read_input_json("draft")
            ctx.write_artifact("doc:item-1", draft, kind="my_document", schema_version="doc/v1",
                               base_version_id=ctx.inputs[0]["artifact_version_id"])
            ctx.set_result({"revised": True})
        else:
            ctx.fail("UNKNOWN_TASK_TYPE", ctx.task_type, error_class="permanent")

    def validate(self, ctx, task, result, staged):
        if task["task_type"] == "write_document":
            if len(staged) != 1 or staged[0]["kind"] != "my_document":
                return ValidationOutcome.rejected("expected one my_document artifact")
            payload = ctx.staged_json(staged[0])
            if not isinstance(payload.get("text"), str):
                return ValidationOutcome.rejected("text field must be a string")
        return ValidationOutcome.passed()

def create_app(config=None):
    return MyApp(config)
~~~

配置 application 为 "my_package.my_app:create_app"，python_paths 指向包含 my_package 的项目根。注意：Handler 在 MockBackend 中直接使用 ctx.usage/ctx.result；ProcessBackend 子进程通过同一 HandlerContext 执行相同代码，返回 manifest。

## 2. PlanningContext API（只读查询 + 提案/提交）

| 方法 | 作用 |
|---|---|
| propose_task(dedup_key, task_type, role, input, backend=None, priority=50, depends_on=[], input_artifacts=[], max_attempts=3, timeout_ms=60000, budget_key=None, estimated_tokens=0, is_rework=False) | 追加幂等提案；backend 必须在配置中；返回 dedup_key |
| request_submission(logical_key, artifact_version_id, submission_key=None) | 请求质量门校验与提交；实际执行在 planner 之后，由 Store 在同一事务复核当前 head 与 gate |
| get_task(dedup_key) / get_task_by_id(id) | 查询任务视图（dict） |
| list_tasks(status=None, task_type=None, role=None) | 当前 workflow 查询 |
| head(logical_key) / version(id) / versions(logical_key) | 成果头/版本元数据 |
| latest_review(version_id, gate) / reviews(version_id, gate=None) | 审核历史 |
| submission_for_version(version_id) / submissions() | 提交记录 |
| app_config / default_backend / workflow_id / store（只读用途） | 上下文信息 |

规划约定：
1. 使用确定性键（如含版本/角色），不以随机数或时间生成 dedup_key。
2. 需要将 input_artifacts 的 version_id 固定为精确版本；不要把 logical_key 当版本引用。
3. 只有所有依赖 succeeded 才可在下一 tick 解锁；不要假设同 tick 新任务立即执行完成。
4. planner 反复被调用；任何「已存在」分支都应跳过提案，避免重复事件与死循环。
5. 如果修改 input 或 config_version，应使用新 dedup_key（如加 :v2）；不同定义复用键会触发 IDEMPOTENCY_CONFLICT，这是有意的安全失败。

## 3. HandlerContext API

| 成员/方法 | 说明 |
|---|---|
| task_id / attempt_id / task_type / role / input / inputs | 当前尝试标识与输入；inputs 是输入成果元数据列表（name/logical_key/artifact_version_id/digest/...） |
| read_input_bytes(name) / read_input_text(name) / read_input_json(name) | 从只读 inputs/ 读取；name 对应 propose_task 的 input_artifacts[].name |
| write_artifact(logical_key, content, kind, schema_version, filename=None, media_type=None, base_version_id=None, metadata=None) | dict/list 写 JSON、str 写 text、bytes 写 binary；写入工作区 artifacts/；返回 ArtifactSpec；同一次执行 logical_key 唯一 |
| add_review(input_name, gate, verdict, criteria_version, findings=[]) | 生成绑定到输入成果版本与 digest 的审核；verdict 为 pass/revise/fail；只能审输入，不能审自己生成的成果 |
| set_result(dict) / result | 设置结构化 result（必须 JSON object） |
| set_usage(Usage) | 上报 usage；默认 unavailable；Mock/离线仿真应使用 estimated，真实 provider 才用 reported |
| sleep(seconds) / check_cancelled() | 可协作取消等待；Mock 中响应 timeout/drain/lease lost；Process 中进程会被终止 |
| self.workspace | 当前 attempt 独立工作区绝对路径 |
| fail(code, message, error_class, retryable=None) | 抛 WorkerFailure；Host 记录错误与用量，按重试策略处理 |

**注意 base_version_id：** 生成新逻辑成果时为 None；修订时填输入成果的 artifact_version_id。没有正确 base 会因 ARTIFACT_BASE_CONFLICT 被拒绝，这正是并发冲突保护。

**Usage 诚实性：** Mock/本地确定性处理器没有真实调用模型时不得 Usage.reported；使用 Usage.estimated(...) 或 unavailable。真实后端若解析得到 provider 用量才使用 reported 并提供 model_calls/agent_starts。

## 4. ValidationContext 与 Application.validate

validate(ctx, task, result, staged) 在写入版本/审核之前运行，用于 schema/领域约束/引用完整性等程序验证：
- staged 是待摄取成果列表字典（logical_key/kind/schema_version/media_type/base_version_id/metadata/digest/size_bytes/source_path）；文件已在 CAS 中。
- ctx.blob_bytes(digest) / blob_text / blob_json / staged_json(staged_item) 读取已摄取字节（有 max_validation_text_bytes 限制）。
- ctx.head(logical_key) / ctx.version(version_id) / ctx.inputs 可做引用检查。
- 返回 ValidationOutcome.passed() 或 ValidationOutcome.rejected(message, code=..., error_class=..., retryable=...)。默认 error_class=contract、retryable=false，失败不会创建版本/审核；可重放临时错误可显式设 retryable=True。

## 5. QualityPolicy 与质量流水线建模

- 质量门是框架通用机制，不固定 E4 或任何领域流水线；简单应用可只设一个审核门，复杂应用可设程序测试门 + 独立审核门，甚至人工审批门（由外部任务写入审核记录）。
- 生产者角色与审核者角色必须不同，审核任务必须为独立任务（不能自审）。框架验证角色/任务不同，但不做身份密码学证明；运行环境/人员隔离由部署方保证。
- 审核/程序校验任务由于不是直接修改成果，通常以「完成并写入 review」作为任务成功；verdict=revise/fail 时任务本身可 succeeded（例如审核结论就是修订），planner 根据 verdict 生成修订/重审；下游解锁条件由 planner 依赖该审核任务的 succeeded + 检查 verdict 实现。示例 A/C 展示了该模式。
- 修订后再审必须针对新版本；旧审核只绑定旧 digest，不会 carry forward。若应用确实需要「未改项哈希继承」，应在 Application 中显式验证旧/新内容子项哈希并产生新的审核记录，而不是绕过绑定。

## 6. 动态扩展与背压

- 动态 fan-out：plan 根据当前目标/输入生成多个并行任务（示例 C 4 来源、示例 B 3 文件）。
- 动态修订/补充/终止：plan 查看审核 verdict 或失败状态创建修订/补充任务；不再需要生产的分支自然停止（无新提案）。
- 提前/请求式提交：当 gate 满足时调用 request_submission；不要在审核还没完成时反复请求。
- 背压：给高产出角色配置 role_wip_limits 与 upstream_guards；不要只在 Prompt 中要求 AI 少做。配置错/过紧会导致 plan.throttled，见 status/report 和事件。
- 若应用需要在全目标层面控制计划，可使用单例 planner/analyst 任务产出结构化计划成果，再由确定性 planner 解析该成果生成执行任务；不要让 AI 直接写数据库。v0.1 不内置 AI planner 解析器，这个协议由 Application 自定义。

## 7. maintenance 与测试

- 可选实现 maintenance(ctx)；Supervisor 只在无 Host 运行时调用；ctx.runtime_dir、ctx.epoch、ctx.now_ms() 可用；异常被记录为钩子错误，不阻塞新 Host 启动（但会出现在 supervisor 事件/state）。
- 测试：单元测试 handler 与 validator；集成测试用 Mock/Process；多任务用 Runtime + fake clock/加速模拟；真实 Host/Supervisor 行为用子进程测试（见 tests/ 与 docs/testing.md）。
