# 安全及权限设计说明

## 1. 威胁模型与信任边界

APR v0.1 是本地单用户/单机生产运行时，不是多租户安全沙箱。它假设：
- 控制面代码、配置和安装的 runtime 包由运营方控制；Worker/Agent 输出、输入成果、外部 CLI 输出与模型生成内容均视为**不可信数据**；
- 宿主 OS 用户是信任根；同用户下的恶意本地代码不被 ProcessBackend 的文件权限隔离；
- 模型供应商、CLI 认证与外部网络属于部署方职责。

设计防范：
1. **数据/指令分离**：Agent 输出只作为 manifest/成果字节进入，经结构校验、Application.validate、CAS 摘要与质量门后才成为版本/提交；审核不信任 Agent 自报哈希。
2. **避免越权写入控制面**：Worker 不接收数据库路径，不直接调用 Store；只写尝试工作区并读 inputs/；结果由 Host 验证后事务摄取。
3. **路径与摘要完整性**：拒绝绝对路径、..、符号链接逃逸；从复制字节重算 sha256；执行文件/审核/提交不可变触发器。
4. **Fencing**：租约 token 与 nonce 只存 SHA-256；过期/旧 attempt 不能提交。所有令牌为本地能力令牌，不是用户身份凭证。
5. **审核独立性**：框架禁止自审（review target 必须为任务输入且不能是同一尝试的产出），提交门要求 reviewer_role != producer_role、reviewer_task != producer_task。此为工作流/角色隔离的工程保证，不是人员身份认证；部署方需保证不同角色的 Agent/进程真正独立，不能把同一个人/同一后端伪造角色当作独立审核。
6. **资源与生命周期**：单控制器 OS 锁；Supervisor drain/终止进程树、RSS/磁盘 guard、连续失败熔断；pause 门。

## 2. 凭据与秘密

- 配置、数据库、事件、prompt、manifest 应不含 API Key/Token/密码。配置规范禁止秘密；公共快照只记录字段键名与结构。
- 需要把环境变量传给 CLI 时，配置 env_passthrough 列变量名；默认拒绝对含 KEY/TOKEN/SECRET/PASSWORD/CREDENTIAL/COOKIE/AUTH 的变量隐式继承；确需模型 API Key 的独立 CLI 必须显式设置 allow_secret_env_passthrough=true 并只列所需名称。运行时读取宿主环境当前值传给子进程，不写入配置/DB/日志。
- 凭据值如出现在 CLI 输出中可能进入 stdout/stderr 日志（tail 记录）；部署方应使用专用凭据服务/隔离 home/短期令牌并限制日志访问，且不要将生产凭据复用于测试 runtime。
- APR 不读取、不复制 NETEM 或 DSH Stability 的会话/配置/凭据。真实 DSH 探测在全新临时 HOME/DSH_HOME 中进行，未配置隔离凭据则以 MISSING_CREDENTIAL 失败。
- 锁文件/事件/结果中不存租约明文 token；但完整工作区 result.json/config 可能含任务输入的业务数据，需按数据敏感度限制目录权限与保留期。

## 3. 进程与文件边界

### ProcessBackend
- 每次 attempt 新 Python 子进程；cwd 为独立 attempt 工作区；shell=False 参数数组；stdout/stderr 独立文件。
- 环境通过 minimal_env 白名单构造：PATH/SYSTEMROOT/TEMP/HOME/USERPROFILE/APPDATA/LOCALAPPDATA 等 OS 引导变量 + 显式 extra/env_passthrough；PYTHONPATH 仅包源码/应用 python_paths；PYTHONNOUSERSITE=1。测试证明父进程 APR_SECRET_SENTINEL 不进入子进程。
- 局限：HOME/USERPROFILE 仍存在（Python/OS 需要），Worker 应用代码理论上可读用户有权读的文件；这不是 OS 隔离。对不可信/高价值工作负载请使用专用 OS 用户、容器/VM、只挂载工作区、网络策略与资源限制。v0.1 未实现 cgroup/Job Object/Seatbelt 类隔离。

### DSHHeadlessBackend
- 启动独立 CLI 进程（新进程组/会话）；cwd 工作区；最小环境 + 显式 runtime_home/dsh_home 覆盖；不复制生产 profile/凭据。
- 权限模式与审批策略由配置显式指定并传给 CLI；v0.1 不默认赋予 danger-full-access（示例探测用 workspace-write/never）；不要把低权限配置声称为未经测试的能力。
- 外部 CLI 自身可能写凭据存储/会话目录；runtime_home/dsh_home 必须指向隔离可清理目录。当前 real probe 在临时目录中创建了默认 headless profile 和 session 后删除。
- CLI 输出/最终 JSON 是不可信数据；nonce 必须匹配；usage 强制 unavailable，不信任 Agent 自报 token。MISSING_CREDENTIAL 被识别为 permanent 不重试。

### MockBackend
- 同进程执行 Python 应用代码；仅用于测试/确定性回放，绝不提供安全隔离，不运行不可信应用/模型代码于生产 runtime。

## 4. 文件与磁盘安全

- CAS 写入：临时文件（mkstemp）→写→flush/fsync→chmod 只读→os.replace；blob 路径由 64 位小写 hex sha256 校验，不接受路径参数。
- 成果读取：解析路径必须位于工作区 resolve 后根内；拒绝绝对路径/..；空成果拒绝；单成果 ≤ quality.max_artifact_bytes；result.json ≤ 4MiB；校验读取有 max_validation_text_bytes 上限。
- 工作区：每次 attempt 独立目录；成功后默认删除（keep_successful_workspaces=false），失败目录保留供诊断；Supervisor 维护按 work_retention_hours 清理过期目录（只应在无 Host 运行时执行；当前 Supervisor 维护在 Host 退出后调用）。注意 Windows 只读 CAS 文件清理需要 chmod/自定义删除（脚本/ArtifactStore._rmtree 已处理）。
- 配置中的路径（application python_paths、DSH runtime_home/dsh_home、maintenance cache/archive）以配置文件目录解析；DSH maintenance 拒绝 archive_dir 位于 cache_dir 内；不跟随任意用户提供的 glob。
- 默认磁盘阈值 min_free_disk_mb 在 Host/Supervisor 均生效；磁盘不足时暂停而不继续写爆盘（已有 min_free_disk_mb 检查在 Supervisor 领取前和 Runtime 领取策略中；v0.1 Runtime 自身未在每次 CAS 写入前单独查剩余空间，主要依赖 Supervisor guard 与 CLI 启动前检查——已知限制）。

## 5. 运行时权限与数据访问

- APR 不需要 root/管理员权限；本机以普通用户运行。不要把 runtime 目录暴露为可写共享。
- 数据库与状态目录默认继承进程 ACID 权限；未设置显式 chmod/ACL/静态加密。生产部署应放在受限用户目录并使用磁盘/备份加密。
- 事件日志、报告与快照可能包含 task/role/error 摘要与产物元数据，不含明文凭据；导出前按组织数据政策审查。
- 无 RBAC/操作者认证：任何能运行 apr 与该 runtime_dir 文件访问权限的人都能 pause/resume/stop/修改配置；v0.1 通过 OS 账户与目录权限控制访问。
- 网络：框架核心不发起网络请求（除 Process/DSH 子进程自身行为）；示例全部离线合成数据；未内置 HTTP 服务/ Dashboard，无监听端口。

## 6. 已知安全缺口

1. 没有 OS 级沙箱/容器隔离；ProcessBackend/Worker 具备宿主用户文件与网络权限。
2. Supervisor 被强杀而 Host 仍存活时，新 Supervisor 可能获取锁并启动新 Host；租约 fencing 保成果一致性，但不能阻止旧 Host 继续占资源/执行无 DB 副作用任务（见 storage-recovery.md）。
3. 应用 validator 在 Host 进程内运行（Mock/Process 均在 worker 子进程执行 handler，validator 在 Host 执行）；恶意应用代码等同宿主权限，不是安全边界。
4. 无自动 secret 扫描；日志 tail 可能记录 CLI stderr。
5. 审核独立性靠角色与任务分离，不提供签名/身份证明；需要强审计时扩展签名审核或人工审批。
6. SQLite/文件未加密；备份/归档目录权限由部署方负责。

## 7. 安全部署建议

- 为生产 runtime 建独立 OS 用户/服务账户与独立目录；限制 ACL；不要把 D:/APR/runs 放到同步盘/公共目录。
- 外部 CLI 使用隔离 home+专用凭据、最小 permission_mode、无网络（如可）；不要复用个人/生产凭据。
- 用 Supervisor 管理有界 Host；外部进程管理器若监督 Supervisor，请确保异常时同时清理其 Host 进程组（或等待遗留 Host 退出）。
- 定期运行 apr verify、备份并离线恢复演练；监控 pending/失败/租约过期/磁盘/RSS 与事件导出。
- 将真实生产与测试/仿真 runtime_dir、数据库、凭据、DSH home 完全隔离，不放同一目录/端口。
