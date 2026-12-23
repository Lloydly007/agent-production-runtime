# 数据存储与恢复说明

## 1. 存储布局

runtime_dir/：

~~~text
apr.sqlite (+ -wal/-shm)       持久任务/尝试/成果/审核/提交/用量/事件/采样
artifacts/blobs/<2hex>/<sha256> 内容寻址只读 blob（临时文件+fsync+rename）
work/attempts/<attempt_id>/    每次尝试独立工作区（inputs/、artifacts/、result.json、日志）
state/                         controller.lock、supervisor.json、host.json、host-heartbeat.json、host_drain.json、stop.request
logs/                          supervisor-events.jsonl、host-epoch-*.stdout/stderr.log、host-errors.log、runtime-local.log
~~~

SQLite：WAL、foreign_keys=ON、synchronous=FULL、busy_timeout 短超时 + busy_retry 应用重试；写事务 BEGIN IMMEDIATE。成果字节只在文件系统 CAS，SQLite 存元数据/digest/版本/引用；两者通过提交前先 CAS、再 DB 事务的顺序协调。

## 2. 事务边界

- **入队：** tasks + task_deps + task_artifact_inputs + task.enqueued 事件同一事务；失败全回滚。
- **领取：** UPDATE task pending→running、写 attempts（token hash/nonce hash/lease）、写 task.claimed 同一事务；并发 BEGIN IMMEDIATE 串行化。
- **完成：** 成果字节先复制进 CAS（幂等，可能留下孤儿 blob 若后续校验/事务失败）；随后一个事务内校验 fencing、写入 artifact_blobs/versions/heads、reviews、task/attempt succeeded、usage_ledger 与事件。任何检查失败不留下版本/审核/成功状态。
- **失败：** attempt 状态/错误分类、task pending/failed、not_before、usage（含失败尝试已消耗 token）与事件同一事务。
- **租约回收：** 过期 attempt 标 abandoned、task 回 pending 或 failed、usage unavailable 行、事件同一事务；实际 outbox 采纳由 Runtime 在此前按过期 attempt 执行。
- **提交：** head 当前性、最新 gate 审核、submissions、artifact.submitted 同一事务；唯一约束防重复。

## 3. 异常场景与系统行为

| 异常 | 行为与保证 |
|---|---|
| Worker 完成但结果尚未摄取时 Host 崩溃 | Worker 先原子写 result.json（outbox）再通知；Host 崩溃时 attempt 仍 running/租约未过期；租约过期后新 Host 先尝试读取 outbox 并用 nonce hash/ID 校验，再执行完整摄取/校验/事务提交。成功时 recovered_from_outbox+1，任务直接 succeeded（attempts 不增加），不重新执行。测试：真实 Host 在 after_worker_finished hook 退出码 77，恢复后 attempts=1、版本=1 |
| Worker 运行中被杀 | ProcessBackend 返回失败（MANIFEST_MISSING/退出码）或 Monitor 超时；按错误类别重试或耗尽；旧尝试 fencing 阻止后续提交 |
| 成果已写但任务状态未提交 | CAS 可含孤儿 blob（不登记版本）；若 outbox 可采纳则恢复；若校验/冲突失败则任务按 contract/conflict 失败，不产生版本；孤儿 blob 不影响完整性校验，后续 GC 清理（路线图） |
| 同一任务被重复领取 | 每次领取新 attempt_no + 新随机 token；旧 token/attempt 提交被拒绝；任务可能重复执行（at-least-once），成果写入靠唯一约束/base 版本/提交键保持幂等 |
| 租约过期 | 心跳检查 lease_expires_at > now；过期 attempt 被回收；旧 Worker 即使稍后完成也无法提交（LeaseExpired），其 outbox 仅在仍为过期当前 attempt 时可能被采纳 |
| 重试产生不同成果版本 | 每次成功尝试按 attempt_id/logical_key 唯一写一版；旧审核绑定旧 digest；若新成果基于旧版本，需声明 base；新版本成为 head，旧版本不能新提交 |
| 审核完成后成果被修改 | 成果版本不可 UPDATE/DELETE（SQLite 触发器）；修改即新版本、新 digest；旧 pass 审核仍只属于旧版本；新版本须重新过 gate；若直接篡改 CAS 文件，verify 重算 sha 检测 corrupt |
| Supervisor 重启 | 任务、attempt、版本、审核、提交、用量、事件、暂停门在 SQLite；重启 Supervisor/新 Host 从 pending/租约恢复继续；测试 max_epochs=1 中断后再运行完成余下任务且无重复版本 |
| 两个控制者同时启动 | controller.lock 非阻塞 OS 锁；第二 Supervisor/前台 Host 返回 CONTROLLER_LOCKED(exit 4)。锁随进程退出自动释放 |
| 数据库短暂不可用 | 写操作 busy_retry 有界重试；Runtime/telemetry/outbox 捕获 StorageUnavailable，Worker 结果可延迟摄取（deferred_results）并在锁释放后提交；若超过租约，走过期/outbox 恢复 |
| 磁盘不足 | 启动/轮换前 Supervisor 比较 min_free_disk_mb：低于阈值写全局 pause(supervisor_disk_guard) 并停止启动新 Host；Host 内 Runtime 在每次补位前比较 runtime.min_free_disk_mb，低于阈值不领取新任务（blocked=resource:disk_free）；需人工腾出空间后 resume |
| 模型服务限流 | 适配器/应用将错误归类 rate_limited（可重试）；退避 base*factor^(n-1) 有界并加确定性抖动可选；不会因 429 永久失败除非尝试耗尽；预算/背压持续限速 |
| Supervisor 崩溃但 Host 存活 | **已知缺陷（v0.1）：** Supervisor 持 controller.lock，Host 以 --lock-held 启动不自行加锁。Supervisor 被强杀后 OS 锁释放，旧 Host 可能仍在排空；新 Supervisor 可能取得锁并启动第二个 Host。租约 fencing 防旧 Host 提交过期结果，但不能阻止旧 Host 继续占资源。正常 stop/受控退出不受影响；v0.1 推荐外部进程管理器统一管理 Supervisor 与 Host 进程组（见 known-issues）。 |

> **重要修正/透明说明：** 上表最后一行指出 v0.1 的实际边界：Supervisor 持锁，Host 使用 --lock-held 不再加锁。Supervisor 被强制杀死且子 Host 仍存活时，新 Supervisor 可能取得锁，造成旧 Host 与新 Host 并行；租约 fencing 仍防止旧 Host 在租约过期后提交，但旧 Host 可能继续消耗资源。这是 v0.1 的已知缺陷，不能宣称已完全解决；路线图包括 Supervisor 崩溃回收/双锁或 Host 持有可验证父进程租约。

## 4. Supervisor 重启与恢复操作

正常停止：

~~~powershell
apr --config CFG stop --reason maintenance
# 或对前台进程 Ctrl+C；等待 state/supervisor.json phase=STOPPED 且 host pid 退出
~~~

检查没有控制者/残留 Host 后，再启动新 Supervisor。若 Supervisor 异常退出：用 psutil/taskkill 只终止属于该 runtime_dir、由 state/supervisor.json/host.json 记录的 Host 进程树，确认状态后在调查基础上重启；不要同时启动两个控制者。

## 5. 备份与恢复

在无活动 Host 时：
1. 用 SQLite online backup API 或 sqlite3 .backup 生成一致数据库副本；
2. 复制整个 artifacts/（含 blobs）；复制配置与必要 state（state 不含锁语义，只是诊断）；
3. 恢复时放入新的 runtime_dir（或停止后覆盖），运行 apr verify；必要时运行一个 Host 恢复未到期/过期租约；
4. CAS 文件为只读；复制后仍可校验 digest。测试 test_database_backup_restore_recovery_and_tamper_detection 验证在线 backup、删除活库后恢复、继续提交新任务、篡改 blob 被 verify 发现。

若在运行中需要近似监控快照，可用 apr report/status：它复制 DB/WAL/journal 到私有临时目录查询；这是时点近似（Host 活跃时非原子），不应用于替代备份。

## 6. 完整性与不可变性

apr verify 检查：PRAGMA integrity_check、foreign_key_check、关键不可变/状态迁移触发器存在、blob 文件存在/大小/sha256 复算、引用未登记 blob、审核与提交 digest 与版本 digest 一致、head 指向存在版本。SQLite 触发器阻止六类证据表更新/删除。示例/测试/仿真全部 verify ok；篡改测试返回 exit 1 并列出 corrupt blob。

## 7. 限制

- SQLite 单机单控制者，无跨机复制/同步；多机需要外部数据库/队列（Temporal 等）或明确选主与 fencing 方案。
- 无自动 schema 迁移；schema_version=1；升级前备份并使用新 runtime_dir 或迁移脚本。
- 无自动 orphan CAS GC；失败校验/崩溃可能留下未登记 blob；清理需离线按未引用 digest 执行。
- synchronous=FULL/WAL 优先持久性；快速微任务吞吐受 fsync 限制（仿真见 testing.md），未实现组提交。
- Supervisor 强制崩溃后的旧 Host 回收缺陷见第 3 节。
