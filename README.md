<p align="center">
  <img src="docs/logo.svg" alt="QYFlow" width="310">
</p>

<h1 align="center">QYFlow</h1>
<p align="center">可视化编排多 Agent 工作流，跨实例控制并发与取消，逐次追踪模型用量。</p>

<p align="center">
  <img alt="Java 21" src="https://img.shields.io/badge/Java-21-ED8B00">
  <img alt="Spring Boot 3.5" src="https://img.shields.io/badge/Spring%20Boot-3.5-6DB33F">
  <img alt="React 18" src="https://img.shields.io/badge/React-18-149ECA">
  <img alt="React Flow" src="https://img.shields.io/badge/React%20Flow-%E7%BC%96%E6%8E%92-FF0072">
  <img alt="Redis Lua" src="https://img.shields.io/badge/Redis-Lua-DC382D">
  <img alt="MySQL 8" src="https://img.shields.io/badge/MySQL-8-4479A1">
  <a href="LICENSE"><img alt="MIT License" src="https://img.shields.io/badge/License-MIT-4F46E5"></a>
</p>

QYFlow 是 **Eleven23（[elevenbc](https://github.com/elevenbc)）** 独立完成的 100% 原创 clean-room 竞赛项目。Studio 提供编排、运行与治理入口，Java 引擎负责 DAG 调度、模型调用和集群状态协调。

## 核心创新

1. **统一 DAG 调度与原生 ReAct Agent**。串行和有界并行共用一套边状态机。条件、异常补偿与跳过都参与汇合。Agent 支持工具白名单、预算、审批和检查点。
2. **不可变修订的两级缓存**。Caffeine 按 UTF-8 字节计权，Redis 跨实例共享正文，同键并发回源在单个 JVM 内单飞合并。
3. **跨实例模型治理**。Redis Lua 原子检查模型池与租户租约，主动取消通过 Redis 传播，MySQL 以调用尝试为粒度做幂等记账。
4. **有界单写 SSE 与四页 Studio**。引擎按帧数和字节数约束待发送事件。Studio 提供工作流编排、实时运行监控、资源治理与账本、并发性能实验。

## 系统架构

```mermaid
flowchart LR
    S["Studio · React Flow"] -->|"HTTP / SSE"| A["QYFlow Engine A"]
    S -->|"HTTP / SSE"| B["QYFlow Engine B"]
    A <--> D[("MySQL 8 · 修订 / 历史 / 账本")]
    B <--> D
    A <--> R[("Redis · L2 / Lua 准入 / 取消")]
    B <--> R
    A --> M["OpenAI 兼容模型 / 本地 mock"]
    B --> M
```

### 多 Agent 并行分析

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

Studio 内置多 Agent 投研和菱形补偿示例。上图对应双实例压测的研究流，成功路径会将补偿边标为 `SKIPPED`，汇总节点恰好执行一次。

## 真实双实例量化压测

同机双 JVM、MySQL 8.0.34、Redis 6.2.6 与可控 OpenAI 兼容 SSE 上游。完整的 P50、P95、P99、QPS 和指标口径见[双实例实测报告](docs/benchmark-report.md)。

| 实验 | 实测结果 |
|---|---|
| DSL 缓存 · 4,096 B / 153,600 B | 冷键时两种图的正文回源均从 Direct DB 的 16 次降到 L1 + L2 的 2 次。B 重启后，两种图的 Redis L2 查找均为 1/1 命中，正文回源 0 次。 |
| DSL 缓存 · 大图双实例热态 | Direct DB / L1 Only / L1 + L2 分别为 46.15 / 54.14 / 55.94 QPS，正文回源分别为 200 / 0 / 0 次。 |
| DAG 并行 · 客户端 c=1 | P50 从 1,297.10 ms 降至 656.32 ms，P50/P95/P99 加速 1.976× / 1.979× / 1.979×。 |
| DAG 并行 · 客户端 c=8 | P50 从 1,310.26 ms 降至 666.44 ms，P50/P95/P99 加速 1.966× / 1.942× / 1.938×。68 次运行均为 4 次调用、80 token、100% 输出一致，补偿全跳过。 |
| Redis Lua 准入 | 32 请求立即拒绝模式准入 4、拒绝 28。20 请求有限等待准入 12、拒绝 8。两轮上游峰值均为 4，拒绝请求的上游调用均为 0，SETTLED 分别为 4、12 条。 |
| 跨实例主动取消 | B 取消 A 的长流，取消请求发出后 23.62 ms 到达 SSE 终态。上游在调用开始后 74.56 ms 检测到断连。运行终态为 CANCELLED，池和租户剩余租约均为 0。 |

## 30 秒本地一键演示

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

也可以用 `make dev-h2` 启动。进入 Studio 后内置 **6 个开箱即用的竞赛场景工作流**，选中任意工作流点击「立即运行 →」即可自动带入对应示例输入：

| 演示工作流 | 节点数 | 核心展示能力 |
| --- | ---: | --- |
| **多 Agent 并行投研分析** | 6 | 3 路 Agent 并行分析 → 汇总报告（实验台实测近 2–3× 提速） |
| **电商智能售后与风控工单** | 10 | 并行订单查询 + 意图识别 → 金额门槛路由（>500 走 ReAct 风控 + 专家决策 + 异常转人工，≤500 走极速退款） |
| **生产故障并行排查与应急响应** | 11 | Prometheus 指标 + 日志聚类（含降级） + ReAct 变更溯源 3 路并行 → RCA 定级 → P0 告警升级分流 |
| **企业级 PR 四路并行代码评审** | 9 | Diff 拉取 + 安全审计 + 并发性能 + 架构规范 4 路并行评审 → 合入拦截门禁 |
| **菱形并发 + 异常补偿 DAG** | 6 | 展示 `failA=true` 异常补偿边与合流节点严格只执行一次 |
| **受控 ReAct Agent 智能体** | 5 | 展示原生 Java ReAct 工具调用轨迹与质量门分支 |

## Docker Compose 部署

复制环境模板并设置应用数据库密码与 root 密码。Compose 将启动 MySQL 8.4、Redis 7、引擎和 Studio，Nginx 同源代理 API 和 SSE。

```bash
cp deploy/.env.example deploy/.env
docker compose --env-file deploy/.env -f deploy/docker-compose.yml up -d --build --wait
```

打开 [Studio](http://127.0.0.1:8088)。可用 `make docker-up` 和 `make docker-down` 启停服务。需要连接模型服务时，在 `deploy/.env` 设置 `OPENAI_BASE_URL`、`OPENAI_API_KEY` 与 `OPENAI_MODEL`。

## 复现双实例压测

准备 Python 3.11+、JDK 21、Maven、运行中的 MySQL 8.x 及其 `mysql` 客户端，并提供 Redis 6.2.6+ 的 `redis-server`。MySQL 账号需能创建、使用和删除新 schema。密码可通过环境变量传入，Redis 可由 `PATH` 查找，或通过 `QYFLOW_BENCH_REDIS_DIR` 指向二进制目录。

```bash
read -rs -p 'MySQL password: ' QYFLOW_BENCH_MYSQL_PASSWORD
export QYFLOW_BENCH_MYSQL_PASSWORD
make build-engine
python3 qyflow-bench/run_benchmark.py --mysql-host 127.0.0.1 --mysql-port 3306 \
  --mysql-user root --test-db qyflow_bench --redis-port 16381
unset QYFLOW_BENCH_MYSQL_PASSWORD
```

也可用 `make bench`，通过 `BENCH_ARGS` 传递参数。脚本使用 Python 标准库，启动独立的 Redis、本地模型 SSE 上游和两个引擎 JVM。校验通过后生成 `docs/benchmark-report.md` 和 `qyflow-bench/results.json`。默认删除本轮创建的 schema，`--keep-db` 可保留数据供复核。

## 项目结构与文档

| 路径 | 内容 |
|---|---|
| `qyflow-engine/` | Spring Boot 引擎、DAG、模型治理、SSE、存储与单元和集成测试 |
| `qyflow-studio/` | React 与 React Flow 可视化工作台 |
| [qyflow-bench/](qyflow-bench/) | 双实例负载、模型 SSE mock、指标采集与报告生成 |
| [deploy/](deploy/) | 镜像构建、Nginx 与 Docker Compose |
| [系统架构](docs/architecture.md) | 状态机、缓存、租约、账本和取消时序 |
| [实测报告](docs/benchmark-report.md) | 环境、方法、延迟分位数、缓存指标和准入验证 |
| [LICENSE](LICENSE) | MIT · Copyright © 2026 Eleven23 |
