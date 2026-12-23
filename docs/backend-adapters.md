# 执行后端适配指南

## 1. 能力声明而不是「等价替换」

不同后端不是可互换的：Mock 没有独立进程，Process 能杀进程树但默认没有模型 Token 上报，DSH Headless 依赖外部 CLI 的权限/认证与结构化输出能力。Backend 必须显式实现 capabilities()：

| 字段 | 含义 |
|---|---|
| fresh_process | 每次 attempt 是否新进程 |
| reports_usage | permitted（应用/适配器可按实际提供 reported/estimated/unavailable）或 unavailable |
| cancellable | 是否支持停止/终止 |
| structured_output | in_process / manifest / workspace_result_json_or_final_json |
| maintenance_hook | 是否有后端专有维护（缓存归档等） |
| tracks_inflight_model_calls | 是否通过 RunControl.model_call_started/ended 报告真实在途模型调用；未实现的适配器会使用量指标显示为不可观测，不把 Worker 数冒充模型请求数 |

## 2. Backend 接口

~~~python
class Backend:
    type = "my_backend"
    def __init__(self, name: str, spec: dict, *, config_dir: Path | None = None): ...
    def capabilities(self) -> BackendCapabilities: ...
    def execute(self, request: ExecutionRequest, app, control: RunControl) -> RawExecutionResult: ...
    def maintenance(self, ctx) -> dict: ...
~~~

Runtime 会：
1. 创建独立 attempt 工作区并将声明的 input_artifacts 物化到 inputs/；
2. 调 backend.execute(...)，在工作线程中同步执行，支持协作取消 control.cancel_event、超时 monitor 与 kill；
3. 对返回的 RawExecutionResult 做 nonce/结构验证、CAS 摄取、Application.validate、租约 fencing 事务提交。

Backend.execute 可抛异常（Runtime 归类 backend 可重试），但推荐返回 RawExecutionResult(ok=False, error_code, error_message, error_class, retryable, usage, diagnostics)。使用 backends.manifest.parse_manifest 解析 result.json 以获得一致校验。必须在工作区内写 result.json（含 nonce 原样回显；框架只存 nonce SHA-256）。

## 3. 内置后端

### 3.1 MockBackend
- 同进程调用 app.execute(HandlerContext)；适合确定性测试/回放。
- 仍完整经过工作区、result.json outbox、租约、CAS、事务摄取；crash 恢复测试也适用于它。
- 无独立进程，不是安全边界；不用于生产真实模型。

### 3.2 ProcessBackend（本地进程）
- 每次 attempt 启动新 Python 子进程：python -m apr.worker_process --request <workspace>/request.json。
- 子进程导入配置的 Application，在隔离工作区执行同一 handler 并写 result.json；退出后 Host 解析 manifest。
- 环境：minimal_env 只继承 OS 引导变量（PATH/SYSTEMROOT/TEMP/HOME/USERPROFILE/APPDATA 等）与显式 env_passthrough；设置独立 PYTHONPATH/PYTHONNOUSERSITE。不会继承任意父进程 Secret 环境变量（测试 APR_SECRET_SENTINEL）。
- 取消/超时：control 通知后先优雅 terminate 进程树，Monitor 宽限后强制 kill；使用 psutil 处理子进程树。
- 限制：不是文件系统/网络 OS 沙箱；应用代码在同一用户权限下运行，需以工作区/最小环境/不信任外部输入配合部署隔离（容器/专用用户）使用。

### 3.3 DSHHeadlessBackend
- 配置二选一：command 数组（测试/自定义 CLI：在末尾追加 prompt 或通过 stdin）或 executable + cli_path + profile + permission_mode + approval_policy + extra_args。
- 默认按 DSH headless 公开 CLI 形态启动：executable --expose-internals cli_path --profile <profile> --json [--permission-mode ...] [--approval-policy ...] <prompt>；真实 CLI 实测支持 --profile headless --json --permission-mode --approval-policy，prompt 可由参数或 stdin 传入。
- prompt 由 Application.build_prompt(request, inputs, workspace) 生成（默认模板告诉 Agent 读取 request.json、inputs/，写 result.json，并给出 nonce/envelope）；也可在 Application 中按任务覆盖。
- 环境隔离配置：runtime_home（设置 HOME/USERPROFILE）、dsh_home（DSH_HOME）；仅按 env_passthrough 继承显式变量；allow_secret_env_passthrough 是显式 opt-in，用于必须通过环境变量提供模型凭据的外部 CLI，凭据值绝不入配置/数据库/事件。默认拒绝 NAME 含 KEY/TOKEN/SECRET/PASSWORD/CREDENTIAL/COOKIE/AUTH 的隐式继承。
- 结构化输出：读取工作区 result.json（推荐，支持成果/审核/nonce）；若没有 result.json，尝试 final 事件中的 JSON 对象（不支持产物）。CLI 错误事件解析为错误码（如 MISSING_CREDENTIAL → permanent、retryable=false）；无有效输出 → AGENT_OUTPUT_MISSING/backend。
- 用量诚实性：该适配器无法可靠解析 provider token 账本时强制 usage=unavailable，即使 Agent 自报用量也忽略；token 上限预算会 fail-closed。若需要真实 Token 预算，应扩展适配器解析可信 CLI 用量事件并声明 reports_usage 能力。
- 维护：可在配置 maintenance 指定 cache_dir 与 archive_dir；仅由 Supervisor 在无 Host 时调用，将源目录内容移动到时间戳归档目录；archive_dir 不得在 cache_dir 内。DSH 专有 projcache 路径由配置提供，不进入核心。
- 权限：permission_mode/approval_policy 由部署显式配置；不要在生产随意用危险预设。隔离 home 未配置合法凭据时返回 MISSING_CREDENTIAL，不读取其他生产 home。

## 4. 真实 DSH 接入核查

本机 2026-12-23 有限探测（evidence/dsh-live-probe.json）：
- 在全新隔离 HOME/DSH_HOME 中启动官方 CLI，成功创建 session（session id 捕获到 diagnostics），CLI 输出合法 JSONL session/status/final 事件；
- 无模型凭据 ⇒ 正常识别 MISSING_CREDENTIAL，不重试、不落成果、usage=unavailable；
- 未读取/复制 D:/NETEM_DSH_Stability 的 profile/会话/凭据，未指向任何正式生产 home。
要完成真实模型端到端验证，部署方应提供隔离凭据（仅对其自己的隔离 home 生效），然后通过 DSHHeadlessBackend 运行一个小任务并检查 result.json、事件与 usage 记录。当前未宣称真实推理成功。

## 5. 新增后端检查清单

1. 声明能力：进程隔离、取消、结构化输出位置、usage 可信度、in-flight 模型调用信号支持情况。
2. 只把允许的最小环境传给孩子；默认 shell=False，参数数组，不在 Shell 字符串中拼接用户输入。
3. 设置工作目录为 attempt 工作区；限制 stdout/stderr 日志长度；对非零退出/超时/取消给出稳定错误码与诊断。
4. 让孩子写带 task_id/attempt_id/nonce 的 result.json；宿主用 parse_manifest 校验；不要仅凭进程退出码判断成功。
5. 超时/取消要终止整个进程树，不遗留孤儿；使用 RunControl/psutil 或成熟隔离机制（容器/cgroup/Job Object）。
6. 用量：只有可信来源才标 reported；否则 unavailable/estimated；不要假造 cost。
7. 后端专有清理用 maintenance(ctx) 且只在无 Host 时运行；不要依赖核心硬编码路径。
8. 对新增后端跑契约测试：成功、非零退出、缺失 manifest、错误 nonce、超时、取消、路径逃逸、环境变量隔离、维护钩子与权限边界。

## 6. 未来后端评估

- Codex CLI / Claude Code / 其他 CLI：遵循相同 manifest/工作区协议包装；各 CLI 权限/非交互模式/结构化输出能力不同，先做小任务适配测试。
- OpenAI/DeepSeek API：可实现 Backend 在单进程中调用 provider，并用可信响应 usage 报 reported；若要 token 级并发限制，可在 Backend 中加信号量并在 RunControl 上发送 in-flight 信号；或把 provider call 放在单独 worker 中。此类适配器尚未在本版本实现/验证。
- 多机/容器：v0.1 的锁与 SQLite 仅单机；不要直接把本地 ProcessBackend 当作跨机器执行环境。
