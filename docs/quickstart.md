# 快速启动指南

## 1. 运行环境与安装

- Python 3.11+；Windows / macOS / Linux（本次实际验证环境：Windows 11、Python 3.13.9、SQLite 3.50.4、psutil 7.2.2）。
- 运行时依赖仅 psutil ≥5.9。
- 在独立目录执行（示例路径 D:/APR）：

~~~powershell
cd D:/APR
python -m pip install --no-deps --no-build-isolation -e .
apr --version
~~~

安装后可用 apr 或 python -m apr。源码修改后无需重新安装 editable 包。

## 2. 运行三个示例

### 2.1 示例 A：知识库题目生产（Mock 执行器）

~~~powershell
apr --config examples/configs/kb_mock.json run --exit-when-idle
apr --config examples/configs/kb_mock.json status
apr --config examples/configs/kb_mock.json report --out evidence/kb-demo-report.md
apr --config examples/configs/kb_mock.json verify
~~~

预期：10 任务成功、5 个版本、5 条审核（1 条 revise 后修订为 v2）、4 个最终提交；verify ok。覆盖生成→校验→独立审核→定向修订→复审→提交。

### 2.2 示例 B：隔离代码仓库补丁（真实子进程 Worker）

~~~powershell
apr --config examples/configs/code_process.json run --exit-when-idle
apr --config examples/configs/code_process.json report --out evidence/code-demo-report.md
apr --config examples/configs/code_process.json verify
~~~

预期：7 任务全成功（每次 attempt 新 Python 子进程）；在 runtime 工作区内的合成 calculator 副本上应用补丁并运行 unittest；tests_passed 与 independent_review 两条审核均绑定同一 patch 版本 digest；1 个提交。不会修改任何真实仓库。

### 2.3 示例 C：研究报告生产（Mock）

~~~powershell
apr --config examples/configs/research_mock.json run --exit-when-idle
apr --config examples/configs/research_mock.json report --out evidence/research-demo-report.md
apr --config examples/configs/research_mock.json verify
~~~

预期：14 任务成功；4 来源采集+逐字证据校验；首次报告漏引第 4 个来源被独立审核退回，修订 v2 补全后复审通过并提交；8 个版本、6 条审核、1 个提交。

### 2.4 加速仿真与真实 DSH 有限探测

~~~powershell
python scripts/run_simulation.py
$env:APR_RUN_LIVE_DSH = "1"
python scripts/live_dsh_probe.py
Remove-Item Env:APR_RUN_LIVE_DSH
~~~

仿真：40 项 / 120 任务，9 个任务注入一次瞬时失败并重试成功，40 个有效提交，verify ok。真实 DSH 探测在全新临时 HOME/DSH_HOME 中启动已安装 CLI；若没有隔离凭据，以 MISSING_CREDENTIAL 清晰失败，不复制生产凭据、不伪造成功。

## 3. 配置字段

配置为 JSON；相对路径相对配置文件所在目录解析。

~~~json
{
  "runtime_dir": "../../runs/my-app",
  "application": "my_package.my_app:create_app",
  "application_config": {"param": "value"},
  "python_paths": ["../.."],
  "backends": {"process": {"type": "process"}},
  "default_backend": "process",
  "scheduler": {
    "max_running": 4,
    "lease_ms": 8000,
    "heartbeat_interval_ms": 1000,
    "poll_interval_ms": 25,
    "aging_per_second": 1.0,
    "aging_cap": 100.0,
    "role_limits": {"generator": 2, "reviewer": 2},
    "role_wip_limits": {"generator": 12, "reviewer": 8},
    "max_pending": 200,
    "upstream_guards": [{"upstream_role": "generator", "downstream_role": "reviewer", "max_downstream_ready": 4}],
    "retry": {"base_delay_ms": 200, "factor": 2.0, "max_delay_ms": 10000, "jitter_fraction": 0.0, "retryable_classes": ["transient", "rate_limited", "timeout", "resource", "backend"]}
  },
  "budgets": {"default": {"max_total_tokens": 1000000, "max_model_calls": 500, "allow_estimated": false}},
  "quality": {"max_artifact_bytes": 16777216, "max_validation_text_bytes": 1048576},
  "runtime": {"exit_when_idle": true, "idle_grace_ms": 800, "metrics_interval_ms": 100, "db_busy_retry_ms": 1500, "min_free_disk_mb": 50, "cancel_grace_ms": 1200, "work_retention_hours": 24, "keep_successful_workspaces": false},
  "supervisor": {"host_epoch_seconds": 60.0, "drain_grace_seconds": 15.0, "max_host_rss_mb": 768.0, "min_free_disk_mb": 100.0, "failure_threshold": 2, "restart_backoff_ms": 500, "max_restart_backoff_ms": 10000, "heartbeat_stale_seconds": 30.0, "max_epochs": null, "stop_on_idle": true, "pause_on_circuit_breaker": true, "host_start_timeout_seconds": 10.0}
}
~~~

说明：
- runtime.exit_when_idle=true 适合有限示例；持续生产应设 false，让 Host 等待新任务直到外部 drain。
- 角色 WIP 只约束规划入队；claim 时仍以 max_running/role_limits/upstream_guards/预算为准。
- 配置不得存放密钥；需要给 CLI 传递凭据时使用 env_passthrough 明确列出变量名并显式配置 allow_secret_env_passthrough（详见 security.md）。值绝不写入数据库/事件。
- python_paths 用于 Application 导入和 ProcessBackend 子进程导入；不是 Python site-packages 复制。

## 4. CLI 操作

~~~powershell
# 初始化独立状态并验证 Application 可加载
apr --config CFG init

# 提交任务（对象或数组；省略的字段使用 default_backend/max_attempts=3/timeout_ms=60000）
apr --config CFG submit --file tasks.json
apr --config CFG submit --spec '{"dedup_key":"demo:1","task_type":"echo","role":"worker","input":{"value":1}}'

# 单 Host 前台运行（内部会获取 controller.lock）
apr --config CFG run --exit-when-idle
apr --config CFG run --max-seconds 300

# 外部 Supervisor：有界 Host 轮换 + 资源guard + 维护 + 熔断
apr --config CFG supervise --label my-prod
apr --config CFG supervise --max-epochs 10 --max-seconds 3600

# 控制
apr --config CFG pause --reason maintenance
apr --config CFG resume
apr --config CFG stop --reason operator_request

# 观测与导出（不写源数据库）
apr --config CFG status
apr --config CFG report --out evidence/report.json
apr --config CFG report --out evidence/report.md
apr --config CFG events --out evidence/events.jsonl --since-id 0 --kind task.succeeded
apr --config CFG verify
~~~

stop 通过 state/stop.request 文件请求 Supervisor 优雅停止；如果只运行了前台 apr run，请在终端 Ctrl+C（第一下触发 drain，第二下取消活动 Worker 以便重排）。

## 5. Supervisor 推荐起点

- 有界 Host：host_epoch_seconds 建议按单个 AI 任务 P95 与宿主内存增长设定（例如 900-1800 秒），drain_grace_seconds 必须大于最长活动任务的剩余执行时间；Host 到点只停发新任务，不强杀活动任务。
- 资源 guard：max_host_rss_mb 观察的是 Supervisor 启动的 Host 进程树 RSS（含 ProcessBackend Worker），建议留足峰值余量；memory_guard 触发安全 drain 后 Supervisor 会启动新 Host 继续。disk guard 会写全局 pause，腾出磁盘后需人工 resume。
- 熔断：failure_threshold 默认 2；连续失败达到阈值写 supervisor_circuit_breaker 并退出 CIRCUIT_OPEN。修复原因后人工 resume 并重新启动 Supervisor（不会自动清除熔断）。
- 暂停门：pause 文件存在数据库 control_state；Host 在下一轮停止领取并安全排空后退出；Supervisor 保持 PAUSED 等待 resume。已提交/已启用质量的成果不受影响。

## 6. 目录、只读观测与备份

- 每次运行都在配置的 runtime_dir 下写入：apr.sqlite+WAL、artifacts/blobs、work/attempts、state、logs。多个应用必须使用不同 runtime_dir。
- status/report/verify/events 把 DB 与已有 WAL/journal 复制到私有临时目录查询；不会在源目录产生 WAL/SHM 或修改源 DB。
- 一致性备份：在无活动 Host 时对 SQLite 执行 online backup，复制 CAS artifacts 目录和配置；恢复后运行 apr verify。不要用不一致的半份文件覆盖正在运行的数据库。

## 7. 常见问题

| 症状 | 原因与处理 |
|---|---|
| CONTROLLER_LOCKED / exit 4 | 已有 Supervisor 或 Host 持有锁；查看 state/supervisor.json 与 apr status，先 apr stop 或等待排空，不要启动第二个控制者 |
| APPLICATION_LOAD_FAILED | 检查配置 application 的 module:attr 与 python_paths；在 D:/APR 运行或把仓库根加入 python_paths |
| task 一直 pending | 查看 error/blocked：依赖 failed、pause、role WIP/max_pending、budget 限制、上游 guard、或尚未到 not_before |
| 任务失败 VALIDATION_FAILED / contract | 应用 validator 或 manifest 不符合协议；失败 attempt 的 work 目录日志与 error_message 可诊断；修改应用/版本键后重跑新 workflow |
| 真实 DSH 返回 MISSING_CREDENTIAL | 隔离 home 没有模型凭据；为独立 runtime_home/dsh_home 配置合法凭据，勿把生产凭据写入 APR 配置或数据库 |
| 仿真吞吐低 | 当前 synchronous=FULL 与逐结果多阶段 fsync 是瓶颈；快速微任务场景需要批量摄取优化（路线图） |
