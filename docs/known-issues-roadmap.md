# 已知问题与后续开发计划

## 1. 当前明显缺陷（v0.1.0）

### 高优先级 / 影响生产可靠性
1. **Supervisor 强杀后的遗留 Host。** Supervisor 持有 controller.lock，Host 以 --lock-held 运行不自行加锁；Supervisor 被 kill -9 时 OS 锁释放但 Host 可能继续运行，新 Supervisor 可获取锁并启动第二个 Host。租约 fencing 防止过期提交破坏成果一致性，但不能阻止旧 Host 继续占资源/执行无 DB 副作用任务。缓解：外部进程管理器统一回收 Supervisor 进程树；正常 apr stop 安全。修复方向：Host 持有不可继承/可验证的父进程租约或 Supervisor 崩溃时 Host 自动 drain，或 Supervisor 启动前发现并验证遗留 Host。
2. **无成功真实模型推理与长期验证（正式产品定位的首要缺口）。** 产品已定位为“滚动调度 Headless Agent 运行时”，但 DSH 适配器仅通过 fake CLI 契约测试与真实 CLI 隔离失败探测；未验证真实模型结果质量、真实限流、长上下文、Token 用量和 72h+ 稳定运行。限制：任何真实生产推广前必须做隔离凭据小任务和受控长跑，不能把 Mock/Process 验证代替 Headless 真实闭环。
3. **单机 SQLite 单控制者。** 无多主机、无共享存储一致性、无高可用；SQLite/锁只适合同一 runtime_dir/同一 OS 文件系统。若需多机/长等待/高可靠，应选 Temporal 等外层，而不是继续自研分布式协议。
4. **日志/工作区/CAS 增长治理有限。** 成功工作区默认删除、失败保留 + Supervisor 维护清理过期工作区；但无自动 orphan CAS GC（校验失败/事务回滚产生的未登记 blob 永久保留）、无工作区压缩/配额、无事件表归档。长时间生产需外部周期任务与磁盘阈值告警。
5. **Supervisor 的强杀/异常退出恢复不完整。** 正常停止/重启与连续失败熔断已验证；强制崩溃/父进程死亡/OS 重启后的锁与遗留进程清理未完全验证（见 1）。
6. **未测真实磁盘满写入。** Disk guard 在 Supervisor 启动前与 Host 补位前检查阈值；但若运行中单次大成果写入瞬间耗尽磁盘，未在每个 CAS 写入前预留空间；可能得到 OSError 并失败重试，未验证真实满盘行为。建议在文件系统层设置配额/预留与监控。

### 中优先级 / 功能与性能
7. **快速微任务吞吐受 fsync 限制。** 仿真 120 任务 11.5s：摄取 p50 400ms、p95 667ms；outbox result.json + CAS 文件 + SQLite synchronous=FULL 多次 fsync。改进：结果摄取批处理/组提交、CAS/outbox 在同目录事务化、SQLite WAL 可配置 synchronous（权衡断电耐久）、异步 CAS 复制但保持提交前完成。不可在没有耐久性测试下直接降低同步级别。
8. **DSH 适配器用量不可得。** 现强制 unavailable；Token 上限预算 fail-closed 导致配置了 Token 限额后所有 DSH 任务无法领取（除非 allow_estimated 且任务有估算，当前实现仅对已有非 reported 行加估算，首任务投影仍用 estimated_tokens）。需解析真实 CLI 可信 usage 事件或接入 provider 计量；不要把 Agent 自报当权威。
9. **没有取消/重试/删除/重排 CLI API。** 有 stop/pause/resume、失败重试由策略自动执行；没有单任务取消、人工 retry、重新打开 failed、放弃 blocked 下游等管理命令；也没有工作流级完成判定 API（exit_when_idle 只基于队列空/依赖失败）。示例/生产需 Application 自己判断终态。
10. **预算为领取前近似。** 单次调用可能超过剩余预算；失败尝试用量按返回记录，超时/杀进程可能不可观测；allow_estimated 语义较粗；无费用币种/价格表。需要更细的预算预留/结算与 provider 配额。
11. **Application.validate 在 Host 内同步执行。** 重验证/慢测试会阻塞摄取与补位主线程；测试示例 B 把耗时测试放在 worker，validator 仅查 JSON/字段；未来可把 validator 分离成可取消子步骤/只读沙箱，或作为独立验证任务（本框架已允许测试型审核任务）。
12. **规划健壮性。** Application.plan 抛异常会导致 Host 失败并触发 Supervisor 重启/最终熔断；这保护了状态不被破坏，但没有局部 planner 错误隔离/退化模式。planner 每次状态变化会运行，任务数极大时全量查询 tasks 的次数与开销需优化（增量查询/缓存）。
13. **没有 schema migration 与兼容矩阵。** prototype schema_version=1；升级可能破坏旧 DB；需要迁移工具/版本化事件/manifest 兼容策略。
14. **DSH/Process 后端未实现原生预算级资源隔离。** 仅进程树监控与 terminate；无 cgroup/Job Object 内存硬上限/CPU 配额/网络隔离；内存 hog 只会在 Supervisor/RSS guard 后 drain/终止。
15. **未实现可选持久 Worker / 模型路由/批量上下文优化。** 所有任务默认新 attempt（Mock 线程或 Process 进程/CLI）；AI 推理强度、多模型路由、批量调用合并、语义去重未纳入核心；这些应作为 Backend/Application 插件，经真实 A/B 证明有效后再引入。

### 低优先级 / 工程清理
16. Orphan CAS、失败工作区的保留策略只有固定小时阈值，无按大小/数量上限；work_retention_hours 极端值未做磁盘保护。
17. 并发/锁表只在本地 OS 文件系统测试（Windows NTFS）；POSIX flock 路径单元未在本机实跑（代码分支存在但本机未验证）。
18. 真实 Windows/POSIX 信号差异只在本机 Windows 验证；SIGTERM/SIGBREAK 语义在其他平台未测试。
19. 事件/指标无保留/降采样；metrics_samples 每 interval 一行长期增长；需归档/rollup。
20. 性能/资源数值只有当前机器、Windows 11、Mock 场景；无标准 microbenchmark 套件与跨机器基线。
21. 文档/代码一致性靠人工；APR 核心仓库尚无 Python CI（仅 dsh-apr 插件仓库有 Node CI）；应补充 lint/typecheck/coverage/package smoke 与文档链接检查。
22. 少量配置字段（如 host_start_timeout_seconds 已用于无心跳启动宽限、runtime.min_free_disk_mb 已用于补位）已生效；尚无统一 schema 校验错拼写；建议配置 schema 严格校验未知字段。

## 2. 后续路线图

### Phase 0 / M1：证明滚动调度 Headless 真实闭环（下一门禁）
- 用外部进程管理器/系统服务封装 Supervisor，确保 Supervisor 被杀时同时清理 Host 进程组；或实现 Host 自持锁+父租约。添加真实 kill Supervisor 的恢复测试，消除第 1 条。
- 为 DSHHeadless 真实模型小任务提供隔离凭据演练，跑通真实 result.json / 审核证据 / usage；记录真实 token/错误率/延迟；加入 2-4 小时有限 soak（有界预算）后再逐步扩大到 24-72h。这是正式产品定位的第一验证门禁。
- 添加 schema migration 框架、配置严格 schema 校验、事件/样本保留/归档与 orphan CAS GC；加 CI 与覆盖率门。
- APR 核心与 dsh-apr 插件已作为 v0.1.0 公共参考实现发布；后续版本继续更新产品定位口径、验证证据与发布说明。

### Phase 1（性能与生产可运维性）
- 结果摄取批量/组提交与异步 CAS GC；benchmark 对比 p50/p95 摄取、吞吐与断电/进程崩溃耐久性。
- 进程隔离升级：专用 OS 用户、容器/Job Object/cgroup、网络白名单；可选只读/工作区挂载；沙箱契约测试。
- 完善 CLI：任务 cancel/retry/drop、工作流终态、diagnostics/inspect、bundle 备份/恢复；更细 metrics 导出（Prometheus/OpenTelemetry）与告警。
- 真实后端：DSH trusted usage parser、Codex CLI/API、DeepSeek/OpenAI API adapter；为每种后端独立能力/权限/成本/限流测试。
- 细粒度预算预留/结算、缓存/估算策略、单模型请求层并发限制。

### Phase 2（应用生态与多机决策门）
- 再构建至少 3 个真实外部应用（非合成数据）验证核心无改动；改进 Application SDK 模板与后端契约测试套件。
- 评估集成 Temporal（多机/长等待/HA）或 Dagster（数据资产血缘/检查）而不是重造；定义 APR 作为质量/成果协调层的外层映射或采用 PostgreSQL 事务队列。
- 若进入开源/商业基础设施：明确差异化验证指标（有效产出/成本、审核吞吐/积压、返工率、恢复率/丢失率、模型不可观测率）；在达到真实模型长期可靠证据前保持 prototype 标签。

## 3. 不应继续投入/明确淘汰
- 不重写分布式持久工作流引擎；直接采用 Temporal/类似成熟项目。
- 不基于 Ray Workflows（已移除）或已归档 AutoGen 构建生产关键路径。
- 不把 DSH session_projcache 路径、NETEM 业务字段、Windows 特定脚本放入通用核心。
- 不宣称已有「exactly-once 执行」「完整生产成熟度」或「成功真实模型验证」；除非对应证据到位。
