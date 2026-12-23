<p align="center">
  <img src="docs/logo.svg" alt="QYFlow" width="310">
</p>

<h1 align="center">QYFlow</h1>
<p align="center">可视化编排多 Agent 工作流，支持受控并行调度、模型并发治理与全链路实时监控。</p>

<p align="center">
  <img alt="Java 21" src="https://img.shields.io/badge/Java-21-ED8B00">
  <img alt="Spring Boot 3.5" src="https://img.shields.io/badge/Spring%20Boot-3.5-6DB33F">
  <img alt="React 18" src="https://img.shields.io/badge/React-18-149ECA">
  <img alt="React Flow" src="https://img.shields.io/badge/React%20Flow-%E7%BC%96%E6%8E%92-FF0072">
  <img alt="Redis Lua" src="https://img.shields.io/badge/Redis-Lua-DC382D">
  <img alt="MySQL 8" src="https://img.shields.io/badge/MySQL-8-4479A1">
  <a href="LICENSE"><img alt="MIT License" src="https://img.shields.io/badge/License-MIT-4F46E5"></a>
</p>

QYFlow 是 Eleven23（[elevenbc](https://github.com/elevenbc)） 独立完成竞赛项目。Studio 提供编排、运行与治理入口，Java 引擎负责 DAG 调度、模型调用和集群状态协调。

## 主要功能点

1. **可视化工作流编排与自然语言生成**。基于 React Flow 提供拖拽式画布，支持 7 类原生节点（`START`、`LLM`、`HTTP_TOOL`、`CONDITION`、`AGENT_GRAPH`、`TTS_AUDIO`、`END`）、条件/异常分支连线、DAG 环路与可达性校验、草稿保存与不可变版本发布，并支持通过自然语言一键生成可编辑工作流草案。
2. **统一 DAG 调度与原生 ReAct Agent**。串行与有界并行共用一套显式边状态机，支持多路扇出并发、严格单次合流、条件分支跳过、异常补偿降级以及节点级超时重试；内置原生 Java ReAct 智能体节点，支持工具白名单、步数/调用预算、审批与执行轨迹输出。
3. **不可变修订与多级缓存**。工作流发布后生成不可变修订版本，支持 Caffeine 按 UTF-8 字节权重限容的本地 L1 缓存、可选 Redis L2 共享缓存以及同键并发单飞合并。
4. **模型并发治理、主动取消与用量账本**。支持本地与 Redis Lua 两种模型准入模式，按模型池与租户双维度进行并发租约控制与心跳续租；支持运行时主动取消并中断上游模型流；通过 MySQL 幂等用量账本按调用尝试粒度记录 Token 消耗与结算状态。
5. **有界单写 SSE 与四页 Studio 控制台**。引擎通过按帧数与字节数受限的单写队列输出实时流式事件并具备背压保护；Studio 提供 **工作流编排画布**、**实时运行监控**（动态节点状态、甘特时间轴、Token 流与 ReAct Trace）、**资源治理与账本** 以及 **并发性能实验台** 四个页面。
6. **混合检查点与人机协作**。基于 LangGraph4j `BaseCheckpointSaver` SPI 将节点提交和终态写入 JDBC，Redis 增量缓存节点记录。支持审批暂停、断点续跑与 Time-Travel，复用已提交结果以避免重复调用模型和外部工具。
7. **超拟人语音合成**。原生 `TTS_AUDIO` 支持 DashScope、OpenAI 兼容语音服务和免密钥的离线 WAV 试听，Studio 可直接播放与下载生成的音频。

## 系统架构

```mermaid
flowchart LR
    S["QYFlow Studio<br/>React 18 · React Flow"] -->|"HTTP / SSE"| E["QYFlow Engine<br/>Java 21 · Spring Boot 3.5"]
    E <--> D[("MySQL 8<br/>工作流修订 / 运行历史 / 检查点 / 用量账本")]
    E <--> R[("Redis<br/>L2 缓存 / 检查点节点 Hash / Lua 并发准入 / 取消通知")]
    E --> M["模型与 TTS 服务 / 内置本地演示"]
```

> 本地演示单实例即可运行，生产环境可横向部署多个引擎实例共享同一套 MySQL 与 Redis。试听音频使用实例内限容缓存。

### 多 Agent 并行编排示例

```mermaid
flowchart LR
    START --> T["技术分析 Agent"]
    START --> R["风险分析 Agent"]
    START --> M["市场分析 Agent"]
    T --> J["汇总 Agent"]
    R --> J
    M --> J
    R -. ON_ERROR .-> C["异常补偿"]
    C --> J
    J --> END
```

正常路径下多路 Agent 并行执行，未触发的异常补偿边自动标为 `SKIPPED`，汇总节点在所有入边状态确定后严格执行一次。

## 本地一键演示

准备 JDK 21、Maven（首次打包需要）和 Node.js 20，无需安装 MySQL、Redis 或模型密钥，一键启动 H2 引擎与 React Flow Studio 并自动打开浏览器：

- **Windows（双击或 PowerShell）**：直接双击 [start-demo.bat](start-demo.bat)，或运行：

```powershell
.\start-demo.ps1
# 停止演示环境：
.\stop-demo.ps1
```

- **macOS / Linux**：

```bash
chmod +x start-demo.sh && ./start-demo.sh
```

也可以用 `make dev-h2` 启动。进入 Studio 后内置 **7 个开箱即用的业务场景工作流**，选中任意工作流点击「立即运行 →」即可自动带入对应示例输入：

| 演示工作流 | 节点数 | 功能展示说明 |
| --- | ---: | --- |
| **多 Agent 并行投研分析** | 6 | 技术、风险、市场 3 路 Agent 并行分析后汇总输出报告 |
| **电商智能售后与风控工单** | 10 | 并行订单查询 + 意图识别 → 金额门槛路由（>500 走 ReAct 风控 + 专家决策 + 异常转人工，≤500 走极速退款） |
| **生产故障并行排查与应急响应** | 11 | 指标拉取 + 日志分析（含降级） + ReAct 变更溯源 3 路并行 → 根因定级 → P0 告警升级分流 |
| **企业级 PR 四路并行代码评审** | 9 | Diff 拉取 + 安全审计 + 并发性能 + 架构规范 4 路并行评审 → 合入拦截门禁 |
| **菱形并发 + 异常补偿 DAG** | 6 | 展示 `failA=true` 异常补偿边触发与合流节点单次执行 |
| **受控 ReAct Agent 智能体** | 5 | 展示工具调用轨迹、质量门条件分支与审批暂停恢复 |
| **AI 播客创作与超拟人语音合成** | 7 | 并行资料与金句提炼 → 口播稿改写 → 音频合成与节目简介 |

在 ReAct 演示运行输入中加入 `"requireApproval": true, "approved": false` 可触发等待审批，在检查点面板提交 `{"approved": true}` 即可恢复。播客演示默认生成离线试听音频，选择云端语音服务并配置 `TTS_API_KEY` 或节点 API Key 即可使用真实语音合成。

## Docker Compose 部署

复制环境模板并设置数据库密码，Compose 将启动 MySQL 8.4、Redis 7、引擎和 Studio，Nginx 同源代理 API 和 SSE。

```bash
cp deploy/.env.example deploy/.env
docker compose --env-file deploy/.env -f deploy/docker-compose.yml up -d --build --wait
```

打开 [Studio](http://127.0.0.1:8088)。可用 `make docker-up` 和 `make docker-down` 启停服务。需要连接真实大模型服务时，在 `deploy/.env` 中配置 `OPENAI_BASE_URL`、`OPENAI_API_KEY` 与 `OPENAI_MODEL`。

## 项目结构与文档

| 路径 | 内容 |
|---|---|
| `qyflow-engine/` | Java 21 / Spring Boot 引擎核心（DAG 调度、节点执行器、模型治理、SSE、存储与测试） |
| `qyflow-studio/` | React 18 + React Flow 可视化工作台 |
| [deploy/](deploy/) | Docker 镜像构建、Nginx 配置与 Docker Compose |
| [系统架构](docs/architecture.md) | 边状态机、混合检查点、语音合成、缓存、并发准入、账本与取消设计说明 |
| [LICENSE](LICENSE) | MIT · Copyright © 2026 Eleven23 |
