# QYFlow 系统架构

QYFlow 将工作流定义、单次运行状态和模型调用账本分别持久化。两个引擎实例可接受同一已发布修订版的请求，并通过 Redis 共享 DSL 正文、模型租约和取消信号。

```mermaid
flowchart LR
    UI["Studio / HTTP 客户端"] --> A["Engine A"]
    UI --> B["Engine B"]
    A <--> DB[("MySQL · DSL 修订 / 运行历史 / 检查点 / 账本")]
    B <--> DB
    A <--> R[("Redis · L2 / 检查点 Hash / Lua 租约 / 取消总线")]
    B <--> R
    A --> M["OpenAI 兼容 SSE 上游"]
    B --> M
    A -->|"有界 SSE"| UI
    B -->|"有界 SSE"| UI
```

## 不可变 DAG DSL 与统一调度

草稿可更新，发布会分配单调递增的修订编号，并在 `wf_revision` 固化 JSON、SHA-256 摘要与发布时间。编译器校验节点和边标识、入口和出口、分支类型、可达性与无环性，构建拓扑顺序及入边和出边索引。运行支持指定修订、使用当前已发布版本或显式运行草稿。

调度器以任务完成事件驱动，串行和并行共用同一协调循环。`maxConcurrency` 控制每次运行的在途节点数量，运行、节点、定时尝试及 SSE 写入各用有界执行器。每条边只从 `PENDING` 决议一次。正常边随成功节点激活，条件边依据结果选择，`ON_ERROR` 边随失败节点激活。汇合节点等待所有入边决议，只要至少一条入边为 `TAKEN` 就执行一次。无激活入边时节点变为 `SKIPPED`，跳过继续沿出边传播。

```mermaid
stateDiagram-v2
    [*] --> PENDING
    PENDING --> TAKEN: 源节点结果匹配边类型
    PENDING --> SKIPPED: 分支未选中或上游跳过
    PENDING --> SKIPPED: 运行终止后收尾
    TAKEN --> [*]
    SKIPPED --> [*]
```

原生 `AGENT_GRAPH` 节点在同一运行时承载工具白名单、步骤与调用预算、审批检查以及带轨迹的检查点。模型调用和普通 LLM 节点走同一准入与记账路径。压测中的 Agent 各执行一次模型综合，固定调用次数便于比较调度。

## LangGraph4j 混合检查点、审批与 Time-Travel

`HybridCheckpointSaver` 实现 LangGraph4j Core 1.6.0 的 `BaseCheckpointSaver`（`put`、`get`、`list`、`release`）。`CheckpointService` 将 `runId` 映射为 `RunnableConfig.threadId`，将输入、已接受节点记录和边状态映射为 `Checkpoint`。协调器在每次节点记录提交和出边决议之后写入不可变的 `wf_run_checkpoint`，终态单独追加检查点。每个运行内的 step 单调递增，父检查点标识连接审计链。

启用 Redis 时，每次提交仅将当前节点记录写入 `qyflow:ckpt:v1:{runId}:nodes` Hash，并更新 `qyflow:ckpt:v1:{runId}:meta` 最新指针及状态，TTL 为 24 小时。JDBC 保留完整快照并负责精确历史读取，Redis 不可用时继续通过 JDBC 恢复。

当 Agent 需要审批时，`APPROVAL_REQUIRED` 触发 `PAUSED`，调度器取消在途兄弟节点并保存工具调用位置、步骤与 Trace。历史落库后发送 `run_paused`，携带运行摘要、检查点和暂停节点标识。

- `GET /api/v1/runs/{runId}/checkpoints` 查询按 step 排序的检查点摘要。
- `POST /api/v1/runs/{runId}/resume` 接受可选 `checkpointId`、`patchInputs`、`maxConcurrency` 与 `forkNewRun`。每次恢复均创建子运行，保留 `parentRunId`、`resumedFromCheckpointId`，按原发布修订执行；修订为 0 时尝试当前已保存草稿，无法匹配则返回错误。
- 已提交的成功和跳过节点由协调器恢复记录及出边决议，发布 `node_replayed`，无需再次执行 Handler。失败或中断节点重新调度，Agent 从已保存的工具索引继续。选取较早检查点即可运行新的下游路径。每个子运行的 Token 汇总反映新执行的节点用量。

## 原生语音合成与播客 Demo

`TTS_AUDIO` 将模板解析后的文本提交给 OpenAI 兼容 `/v1/audio/speech` 或 DashScope Qwen TTS 服务，请求与音频下载均绑定取消信号。支持配置音色、语速、格式、端点和密钥，可通过 `TTS_API_KEY` 提供默认密钥。离线模式生成 PCM 16-bit 22050 Hz 单声道 WAV 节奏试听音频。云端输出保留实际 WAV/MP3 编码。

`AudioAssetStore` 使用进程内限容 LRU 保存音频与元数据（最多 64 项 / 64 MiB）。`GET /api/v1/audio/{audioId}` 支持 HTTP Range 和可选 `download=true`，Studio 在输出面板提供试听及下载。缓存淘汰或实例重启后音频资源可能不可用。

内置 `demo-ai-podcast-studio` 由并行背景资料与金句 Agent、合流口播稿 Agent、语音合成与节目简介 Agent 组成，最终输出稿件、音频 URL 和简介。

## Caffeine / Redis 不可变修订缓存

1. 读取工作流发布元数据以确定修订，使用 `workflowId:revision` 标识正文。
2. 查询 JVM 内 Caffeine L1。权重按 JSON 的 UTF-8 字节计，过期时间可带抖动。未命中时可继续查 Redis L2，并用命中的 L2 正文填充 L1。
3. 同一 JVM 的同键并发回源共享一个 future，跨键回源由信号量限流。L2 使另一个 JVM 可以复用已填充的正文。
4. 发布和删除在事务提交后处理失效，删除 Redis 对应键并经 Pub/Sub 通知其他实例驱逐本地条目。失效会分离旧 flight，避免它重新填充缓存。每次运行从选定正文反序列化并编译执行计划。

Actuator 提供 `qyflow.dsl.origin`、按 `layer` 和 `result` 标记的 `qyflow.dsl.cache.lookup`、`qyflow.dsl.cache.coalesced` 与 `qyflow.dsl.cache.l1.bytes`。

## Redis Lua 模型准入与 MySQL 用量账本

Redis 以池和租户两个 ZSET 表达在途租约。两个键共享模型池哈希标签。获取脚本用 Redis 服务端时间剔除过期成员，原子检查两个上限，并用同一租约 ID 写入两组。续约脚本验证租约仍有效后延长过期时间，释放脚本从两个 ZSET 移除成员。应用支持立即拒绝或有限轮询等待，Redis 不可用时默认关闭准入。

拿到租约后才在 `wf_usage_ledger` 以 `runId:nodeId:attempt` 主键预占。重复预占阻止同一次尝试再次调用上游。记账更新受 `status = 'IN_FLIGHT'` 条件约束，有用量时进入 `SETTLED`，无输出失败时进入 `RELEASED`，已输出但缺失最终用量时进入 `PENDING_RECONCILE`。清理路径关闭租约。

## 有界单写 SSE 与跨实例取消

并发节点按单调序号产生事件。每个运行的 SSE 通道同时限制帧数和 UTF-8 字节数，写入使用专用线程池并保证同一连接只有一个写任务消费队列。网络断开或队列溢出会取消运行。终态帧在历史落库后发布，客户端收到终态即可按运行 ID 查询。

```mermaid
sequenceDiagram
    participant C as Studio
    participant A as Engine A
    participant B as Engine B
    participant R as Redis
    participant M as 模型上游
    C->>A: POST /api/v1/runs/stream
    A->>M: 发起模型 SSE
    M-->>A: Token
    A-->>C: X-Run-Id 与运行事件
    C->>B: POST /api/v1/runs/{runId}/cancel
    B->>R: 写入取消标记并发布 runId
    R-->>A: 分发取消信号
    A->>M: 取消 HTTP 调用
    A->>R: 释放池与租户租约
    A-->>C: run_cancelled
```

Redis 取消标记保留 300 秒，可覆盖运行启动与广播交错时的检查。运行所在实例将取消向调度器、节点和 OkHttp 请求传播。完整的双实例验证见[压测报告](benchmark-report.md)。
