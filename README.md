# APR — 滚动调度 Headless Agent 运行时

> Agent Production Runtime（APR）· v0.1.0 · **正式产品定位：滚动调度 Headless Agent 运行时**（Rolling-Scheduled Headless Agent Runtime）

APR 的正式产品定位是**滚动调度 Headless Agent 运行时**：把长时 AI 生产从交互会话中剥离出来，用持久化控制面持续调度无界面的 Headless Agent Worker；任务完成即摄取并滚动补位，外部 Supervisor 以有界 Host epoch 接续运行，成果以不可变版本、精确审核绑定和质量门验收，崩溃可恢复。本地优先，v0.1 运行在单机 SQLite 上。

一句话：**让 Agent 生产成为一条可恢复、可审计、可持续补位的流水线，而不是一串等人盯着的聊天会话。**

> 口径说明：这里的“滚动”指**滚动调度 / 滚动补位（rolling refill）与多 epoch 接续**，不是零停机滚动部署或多机调度；这里的“Headless”指执行面由无界面 Agent Worker 承担，DSH 插件只是操作入口。完整定义、边界和验证状态见 [docs/product-positioning.md](docs/product-positioning.md)。

APR 从 NETEM 长期生产与 DSH 稳定性实践中提炼、重新设计并独立实现。它不是聊天机器人、不是多 Agent 对话框架，也不控制、导入或修改现有 NETEM 正式生产。

APR 让应用层只定义四件事：要交付什么、任务类型和 Agent 角色是什么、任务依赖如何推进、成果必须通过哪些质量门。程序化控制面统一负责：持久任务与尝试、租约与 fencing、依赖调度、角色容量/背压、Agent 执行后端、不可变成果与审核绑定、幂等提交、故障恢复、有界 Host 生命周期、事件日志和可复算指标。

---

## 1. 当前真实状态（2026-12-23）

| 项目 | 状态 |
|---|---|
| 正式产品定位 | **滚动调度 Headless Agent 运行时**；v0.1.0 为该定位的参考实现 |
| 独立工作区 | D:/APR，与 NETEM、D:/NETEM_DSH_Stability 完全分离 |
| 核心实现 | Python 3.11+；stdlib sqlite3/subprocess/threading + psutil；无 Web/服务端依赖 |
| 安装与 CLI | 已以 editable 方式安装；apr init/run/supervise/status/report/verify 等命令可运行 |
| 自动化测试 | 46 个 unittest：Mock、真实子进程 Worker、真实 Host/Supervisor 进程、故障注入 |
| 跨业务示例 | 3 个：知识库题目生产、隔离代码补丁测试、证据型研究报告；全部端到端通过 |
| 加速仿真 | 40 项 / 120 任务 / 9 次瞬时重试 / 40 个有效提交；Mock 执行器，非真实模型 |
| 真实 DSH CLI | 在全新隔离 HOME/DSH_HOME 下成功启动真实 DSH headless CLI 并捕获 session；因未复制任何凭据，按预期以 MISSING_CREDENTIAL 清晰失败 |
| 真实模型推理 | **未完成成功调用/长期验证**；不能用 Mock/仿真结果代替真实模型长期产能证明 |
| 生产成熟度 | 参考实现 / 可运行 MVP；滚动补位与 Supervisor 已用 Mock/Process 验证，真实 Headless 模型端到端尚待隔离凭据验证；未做多机 HA、安全沙箱、多日 soak |

证据位于 evidence/ 与 research/；验收结论与限制见根目录的《AI Agent生产运行框架——架构提炼与工程验收报告.md》。

---

## 2. 核心设计

1. **确定性控制面与 AI 执行面分离**  
   调度、依赖检查、租约、验收、持久化、重试和预算由程序完成；应用在 Agent 中只做语义生成/判断/修订，并用结构化 manifest 返回结果。
2. **状态在持久化控制面，不在 Agent 或主会话里**  
   任务、尝试、租约、成果版本、审核、提交、用量、事件与采样都在 SQLite 与 CAS 中；Host 是短生命周期执行进程，可被杀、重启或替换。
3. **可恢复不等于恰好一次执行**  
   采用「任务可能重复执行 + 成果幂等提交」：每次领取有 attempt 与随机租约 token/result nonce；提交在事务内校验尝试、租约、基础版本和审核绑定。宿主在 Worker 完成但未摄取时崩溃，租约到期后可采纳持久 outbox 中的同一结果，不重复写成果版本。
4. **不可变成果 + 精确版本质量门**  
   成果字节进入内容寻址 CAS；每次修改产生新版本并要求 base_version_id，乐观并发拒绝陈旧写入。审核记录绑定 artifact_version_id + digest + criteria_version；新版本不继承旧 pass；提交只接受当前 head 且每个质量门最新结论通过。
5. **滚动调度：完成即摄取、立即补位**  
   滚动调度是产品第一定位。Runtime 每次循环先摄取已完成结果，再立即补位，不等待整批结束。支持全局/角色并发上限、角色 WIP、max_pending、优先级 + 等待老化防饥饿，以及「下游待审核积压超过阈值时限制上游角色领取」。这里的滚动是任务级滚动补位与多 epoch 接续，不是零停机滚动部署。
6. **Headless 执行面：有界 Host epoch + 外部 Supervisor 接续**  
   Headless 是产品执行定位：任务由无界面 Agent 后端执行（DSHHeadless / Process / Mock），DSH 交互会话与插件只是操作入口，不作为生产宿主。Supervisor 持有独占 controller 锁，持续启动有界 Host 子进程，监控进程树 RSS、磁盘与心跳，ACTIVE/DRAINING/MAINTENANCE 状态显式化；到时限或资源阈值时写 drain 请求，让活动任务在宽限期内完成，超时才终止进程树。维护钩子仅在没有 Host 运行时执行。
7. **诚实的资源与并发观测**  
   分别记录配置并发上限、数据库 running、实际运行 Worker 数、等待摄取数、后端上报的模型调用在途数；采样值与状态迁移峰值分开报告。Token 区分 provider-reported / estimated / unavailable；无上报时绝不伪造 0 或金额。

---

## 3. 快速开始

环境：Python 3.11+（本机验证 Python 3.13.9 / SQLite 3.50.4 / psutil 7.2.2）。

~~~powershell
cd D:/APR
python -m pip install --no-deps --no-build-isolation -e .
apr --version

# 运行示例 A（Mock；预计 1-3 秒）
apr --config examples/configs/kb_mock.json run --exit-when-idle
apr --config examples/configs/kb_mock.json status
apr --config examples/configs/kb_mock.json report --out evidence/kb-demo-report.md
apr --config examples/configs/kb_mock.json verify
~~~

运行全部测试：

~~~powershell
python -m unittest discover -s tests -t . -v
~~~

更多命令、配置字段和三个示例见 docs/quickstart.md；二次开发接口见 docs/application-development.md 和 docs/backend-adapters.md。

---

## 4. CLI 概览

| 命令 | 作用 |
|---|---|
| apr --config CFG init | 初始化独立 runtime 目录与数据库，校验应用加载 |
| apr --config CFG submit --file FILE / --spec JSON | 直接提交任务（幂等 dedup_key；受 WIP 限制） |
| apr --config CFG run [--exit-when-idle] | 前台运行一个有界 Host epoch，获取 controller 锁 |
| apr --config CFG supervise [--max-epochs N] | 外部 Supervisor：有界 Host 轮换、drain、维护、熔断 |
| apr --config CFG status | 只读快照；不打开写连接、不改源数据库文件 |
| apr --config CFG pause --reason R / resume | 全局暂停门；暂停期间不规划/不领取，活动任务完成 |
| apr --config CFG stop --reason R | 请求 Supervisor 优雅停止（当前 Host 安全排空后退出） |
| apr --config CFG report [--json --out FILE] | 指标、关键路径、质量门和完整性报告 |
| apr --config CFG events [--out FILE] [--kind K] | 导出追加式事件 JSONL |
| apr --config CFG verify | 校验 SQLite、触发器、摘要绑定、CAS 文件完整性与审核 digest |

status/report/verify/events 通过**私有文件副本**查询 SQLite，源 DB/WAL/SHM 不会被 SQLite 打开或修改；Host 活跃时的副本是时点近似，静止时精确。

---

## 5. 目录结构

~~~text
D:/APR
├─ src/apr/                 框架核心（无业务依赖）
│  ├─ store.py              SQLite schema、状态机、租约、成果/审核/提交事务
│  ├─ runtime.py            规划→领取→执行→摄取→补位循环；outbox 恢复；采样
│  ├─ scheduler 策略         位于 store.claim_next + apply_plan（角色/WIP/老化/上游 guard）
│  ├─ artifacts.py          内容寻址 CAS、工作区、路径约束、完整性校验
│  ├─ quality.py            质量门判定（绑定版本/digest/criteria/独立角色）
│  ├─ context.py            PlanningContext / HandlerContext / ValidationContext
│  ├─ backends/             base协议、mock、process、dsh_headless、manifest解析
│  ├─ supervisor.py         外部进程生命周期、资源 guard、drain、熔断、维护
│  ├─ host.py               有界 Host、心跳、信号、controller锁
│  ├─ metrics.py            只读快照、报告、关键路径、完整性验证
│  ├─ config.py / cli.py / locking.py / proc.py / util.py / model.py
├─ examples/                三个跨业务应用 + 配置
├─ tests/                   46 个测试与辅助夹具/模拟应用
├─ scripts/                 仿真与真实 DSH 有限探测脚本
├─ docs/                    架构、协议、指南、测试、安全、NETEM 关系、路线图
├─ research/                四份只读考古/对照/数据库审计报告
├─ evidence/                基线、测试输出、示例/仿真/真实 CLI 探测证据
└─ runs/                    示例与仿真运行目录（隔离状态）
~~~

---

## 6. 三个应用示例（均不改框架核心）

| 示例 | 流程 | 实测（2026-12-23 最终运行） |
|---|---|---|
| A 知识库题目生产 examples/knowledge_base.py | 生成 → 程序校验 → 独立审核 → 对 osmosis 定向修订 → 新版本独立复审 → 质量门提交 | 10 任务全成功；5 版本（osmosis v1→v2）；5 审核（4 pass/1 revise）；4 提交；返工率 0.1；verify ok |
| B 代码仓库维护 examples/code_repo_ops.py | 任务拆分 → 3 文件分析 → 隔离补丁 → 在合成副本运行 unittest → 独立审核 → 两门提交 | 7 任务全成功（真实子进程 Worker）；1 提交；tests_passed + independent_review 均绑定同一 patch digest；verify ok |
| C 研究报告 examples/research_report.py | 规划 → 4 来源采集 → 证据逐字校验 → 分析 → 汇总 → 独立审核发现漏引 → 修订 → 复审 → 提交 | 14 任务全成功；8 个版本；6 条审核（4 evidence pass；报告 1 revise/1 pass）；1 最终提交；verify ok |

框架核心不包含词条、L1-L6、题库规则、补丁文件格式或城市热岛领域字段；这些全部在 examples 中定义。示例只替换 Application 与配置，调度器/Supervisor/Store 未改一行。

---

## 7. 验收与已知限制

**已验证：** 租约过期 fencing、旧 Worker 无法提交、崩溃前 outbox 的精确恢复、幂等重复摄取、基础版本冲突、审核 digest/独立角色绑定、提交当前 head 校验、质量门失败不落库、角色/WIP/上游背压、滚动补位早于批尾、真实子进程超时杀进程树、DB 写锁短暂不可用、磁盘/内存 guard、暂停门、单控制器、Supervisor 重启续跑、连续失败熔断、CAS 篡改检测、SQLite 备份恢复、观测接口区分采样与峰值/Token来源。

**未验证或明显不足：**
- 成功真实模型调用与多日真实生产未完成；DSH 真实探测只因未配置隔离凭据而验证了 CLI 启动、会话捕获和诚实失败路径。DSH 适配器默认无法获得可信 Token 用量，因此启用 Token 上限预算时会 fail-closed。
- SQLite 单机单控制者；无多主机 HA/分布式事务；不保证 exactly-once 执行，只保证幂等成果提交。
- 快速微任务场景下，持久 outbox + CAS + SQLite synchronous=FULL 的逐结果 fsync 是吞吐瓶颈：120 任务仿真 11.5 秒，摄取 p50 400ms；真实 AI 任务通常以秒/分钟计，但仍需批量摄取优化。
- 本地 ProcessBackend 是独立进程与最小环境变量，不是 OS 级文件/网络沙箱；DSH 后端权限取决于 CLI 自身配置。
- 无任务取消/删除 API、无自动孤儿 CAS 清理与工作区压缩、无 schema 迁移工具、无 RBAC/加密静态存储；审核「独立性」依赖角色与任务分离的工程约定，非密码学身份证明。
- 更多限制与演进路线见 docs/known-issues-roadmap.md 与最终验收报告。

---

## 8. 与 NETEM 的关系及来源

- NETEM 正式源码、配置、数据库、提示词与 Supervisor **未被本次工作修改或调用**；只读研究材料在 research/，基线与来源清单在 evidence/ 与 docs/netem-relationship.md。
- 本框架以 Python 从零实现，未复制 NETEM 源码；概念借鉴（canonical hash、原子发布、冻结/盲解/哈希绑定、有界外部监督、诚实计量）已注明来源。APR 代码采用 MIT；psutil 为 BSD-3-Clause；详见 LICENSE、NOTICE.md、THIRD_PARTY_LICENSES.md。
- 未复制任何凭据、Token、API Key、生产会话或业务题目；示例数据全部为合成数据。
- 更多对照研究见 docs/mature-frameworks-summary.md 与 research/mature-frameworks.md；研究来源与 URL 均已保留。

## 文档索引

- docs/product-positioning.md — **正式产品定位：滚动调度 Headless Agent 运行时**（定义、边界、验证状态、里程碑与口径规范）
- docs/architecture.md — 架构、状态机、调度、质量流水线、Supervisor
- docs/quickstart.md — 安装、配置、CLI、三个示例运行
- docs/application-development.md — 上层应用与 PlanningContext/HandlerContext API
- docs/backend-adapters.md — 执行后端协议、能力声明与 DSH Headless 适配
- docs/protocol.md — 任务模型、输出 manifest、审核与提交协议
- docs/storage-recovery.md — 数据模型、租约/outbox/恢复、数据库备份与只读观测
- docs/security.md — 权限边界、秘密处理、环境隔离与威胁模型
- docs/testing.md — 测试方法、结果与证据索引
- docs/netem-relationship.md — 与 NETEM/DSH 稳定性的精确关系及成熟度口径
- docs/mature-frameworks-summary.md — 成熟系统对照与许可结论摘要
- docs/known-issues-roadmap.md — 已知问题与后续计划
- DSH 操作插件（独立仓库）— https://github.com/Lloydly007/dsh-apr
- AI Agent生产运行框架——架构提炼与工程验收报告.md — 最终验收报告
