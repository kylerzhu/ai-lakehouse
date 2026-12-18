# 开发工作流与任务拆分

> 本文把 [README.md](README.md) 的目标和 [Claude.md](Claude.md) 的实施方案拆成可以逐个完成的任务块，按优先级和依赖关系排序。
> 技术细节（SQL、代码骨架、表结构）以 `Claude.md` 为准，本文只管**做什么、按什么顺序、做到什么程度算完成**。

---

## 1. 拆分原则

1. **先打通一条最细的端到端链路，再加宽。** 第一个里程碑只要"一条事件从 Python 发出，最终出现在 Paimon 的 DWD 表里"。成本计算、告警、批处理都建立在这条链路上。
2. **风险最高的先做。** Flink 与 Paimon 的版本匹配、两个引擎共享同一个 warehouse，是最可能卡住的地方，放在最前面验证。
3. **每个任务都有可执行的验收标准。** 验收必须实际运行并看到结果，不凭推断宣布完成。
4. **每个任务控制在半天到一天半。** 超过的继续拆。
5. **能并行的标出来。** 等 Flink 作业调试时，可以同时写不依赖它的 Python 代码。

## 2. 优先级定义

| 级别 | 含义 | 不做的后果 |
|---|---|---|
| **P0** | 关键路径：没有它项目不成立 | 项目无法演示 |
| **P1** | 核心价值：简历和面试上要讲的点 | 项目只是一条普通的数据管道 |
| **P2** | 完整度：让项目可信、可复现 | 别人跑不起来，数字没有说服力 |
| **P3** | 扩展：有余力再做 | 无 |

---

## 3. 里程碑总览

| 里程碑 | 内容 | 包含任务 | 预计 | 完成标志 |
|---|---|---|---|---|
| **M0 环境** | 容器跑通，Flink 与 Spark 读写同一张 Paimon 表 | T01 – T04 | 2 天 | 冒烟测试通过 |
| **M1 最小链路** | Python 发事件 → Kafka → Flink → Paimon DWD | T05 – T08 | 3 天 | DWD 表持续增长 |
| **M2 实时价值** | 成本计算、去重、乱序、分钟聚合、告警 | T09 – T14 | 4 天 | 注入异常 2 分钟内出告警 |
| **M3 批处理** | trace 汇总、天级汇总、ADS、成本重算 | T15 – T19 | 3 天 | 批处理幂等，改价后成本变化 |
| **M4 Agent 与评测** | 完整埋点、text-to-SQL Agent、版本回归 | T20 – T26 | 4 天 | 输出 v1 vs v2 diff 报告 |
| **M5 交付** | 看板、实测、一键启动、文档 | T27 – T31 | 3 天 | 干净目录 `make setup` 跑通 |
| **M6 扩展** | 可选增强 | T32 – T36 | — | — |

合计约 19 个工作日（按每天 4 到 6 小时）。M4 中的 Python 部分可以和 M2、M3 并行，实际可压缩到 3 周左右。

---

## 4. 依赖关系

```mermaid
flowchart LR
  T01[T01 版本核对] --> T02[T02 Compose]
  T02 --> T03[T03 镜像构建]
  T03 --> T04[T04 Paimon 冒烟]
  T04 --> T07[T07 Flink 源表+ODS]

  T05[T05 项目骨架] --> T06[T06 schema+producer]
  T06 --> T08a[T08 最小模拟器]
  T07 --> T08[T08 DWD 入湖]
  T08a --> T08

  T08 --> T09[T09 价格维表+成本]
  T09 --> T10[T10 异常注入]
  T10 --> T11[T11 去重/乱序验证]
  T09 --> T12[T12 分钟聚合]
  T12 --> T13[T13 告警]
  T13 --> T14[T14 告警验证]

  T08 --> T15[T15 Spark 读 Paimon]
  T15 --> T16[T16 trace 汇总]
  T15 --> T17[T17 天级汇总]
  T16 --> T18[T18 导出 ADS]
  T17 --> T18
  T17 --> T19[T19 成本重算]

  T06 --> T20[T20 完整埋点]
  T20 --> T21[T21 Agent]
  T21 --> T23[T23 评测执行]
  T22[T22 评测集] --> T23
  T23 --> T24[T24 回归 diff]
  T23 --> T25[T25 judge 校准]
  T24 --> T26[T26 离线×线上]
  T17 --> T26

  T18 --> T27[T27 看板]
  T26 --> T27
  T14 --> T28[T28 实测]
  T19 --> T29[T29 验证清单]
  T27 --> T30[T30 一键启动]
  T28 --> T31[T31 README 定稿]
  T29 --> T31
  T30 --> T31
```

**关键路径**：T01 → T02 → T03 → T04 → T07 → T08 → T09 → T12 → T13 → T15 → T16 → T18 → T27 → T30 → T31

**可并行的支线**：
- T05、T06 可以在 T02 到 T04 期间做（纯 Python，不依赖容器）
- T20 到 T25 可以在 M2、M3 期间做（只需要 Kafka 和模型 API Key）
- T22 准备评测集随时可做

---

## 5. 任务清单

格式说明：**优先级 · 预计时长 · 依赖**。时长以"天"计，1 天约 4 到 6 小时。

### M0 环境

#### T01 核对组件版本 `P0 · 0.5 天 · 无`
- **做什么**：在 Maven Central 与 Paimon 官方文档的兼容矩阵中，确定 Flink 1.20.x、Paimon（Flink 与 Spark 两个 jar）、Spark 3.5.x、Flink Kafka connector、Flink JDBC connector、PostgreSQL JDBC 驱动的确切版本。
- **产出**：`Claude.md` 第 1.3 节填入确切版本号；一份 jar 下载地址清单。
- **验收**：每个 jar 的 URL 都能下载（`curl -I` 返回 200）。
- **风险**：这是全项目最容易卡住的地方。不确定时选 Paimon 文档"快速开始"里使用的版本组合。
- **结果（2026-11-19 完成）**：Flink 1.20.5、Paimon 1.4.2、Spark 3.5.9、Kafka 4.3.2、PostgreSQL 16.15；另外按 Paimon 文档要求补充了 Flink 的 Hadoop 预打包 jar。版本写入 `infra/versions.env`，jar 清单写入 `infra/jars.txt`；`scripts/check_jars.sh` 验证 7 个 jar 全部返回 200，4 个镜像都有 arm64 版本。选型理由见 `Claude.md` 第 1.3 节。

#### T02 编写 docker-compose 与 Makefile `P0 · 0.5 天 · T01`
- **做什么**：kafka（KRaft，带 `localhost:9094` 外部 listener）、flink-jobmanager、flink-taskmanager、postgres 常驻；spark 放在 `profiles: [batch]`。全部设置 `mem_limit` 和健康检查，端口只绑定 `127.0.0.1`。Flink 与 Spark 挂载同一个 volume 到 `/data/paimon`。
- **产出**：`docker-compose.yml`、`.env.example`、`Makefile`（`up` / `down` / `clean` / `status` / `logs` / `topics`）。
- **验收**：`make up` 后 `make status` 显示所有常驻服务 healthy；`docker stats` 总内存低于 3.5GB。
- **结果（2026-11-19 完成）**：四个常驻服务全部 healthy；空闲时实际内存合计约 0.95GB（JobManager 287MB、TaskManager 341MB、Kafka 303MB、Postgres 22MB）。宿主机能访问 `localhost:9094`；两个 topic 已创建；Flink 1.20.5 有 1 个 TaskManager、2 个 slot；Flink（uid 9999）和 Spark（指定 uid 9999）都能写入共享的 `/data/paimon`；Spark 3.5.9 容器按需启动正常。所有端口只监听 127.0.0.1。
- **后续修复（2026-11-20，T06 中发现，经用户批准）**：原配置没有设置 `KAFKA_LOG_DIRS`，broker 实际写在容器内的 `/tmp/kafka-logs`，`kafka-data` 卷一直是空的，容器重建后 topic 和消息全部丢失。加上 `KAFKA_LOG_DIRS: /var/lib/kafka/data` 之后验证：先写入 1 条消息，再用 `--force-recreate` 重建 Kafka 容器（容器 ID 变了），消息数仍为 1，两个 topic 都还在。
- **与原计划的差异**：宿主机 5432 端口已被本机 PostgreSQL 占用，容器的 Postgres 映射到 **5433**。新增 `volume-init` 一次性容器，把共享卷的所有者设为 uid 9999，解决 Flink 和 Spark 用户不同导致无法写入对方目录的问题。

#### T03 构建 Flink 与 Spark 镜像 `P0 · 0.5 天 · T02`
- **做什么**：Flink Dockerfile 用 wget 下载 Paimon、Kafka、JDBC jar 到 `/opt/flink/lib`；Spark Dockerfile 加入 paimon-spark jar 和 `spark-defaults.conf`。参考 `iceberg-ai-lakehouse` 的 `infra/flink/Dockerfile` 写法。
- **产出**：`infra/flink/Dockerfile`、`infra/spark/Dockerfile`、`infra/spark/spark-defaults.conf`。
- **验收**：镜像在 arm64 上构建成功；Flink Web UI（`localhost:8081`）可以打开。
- **结果（2026-11-19 完成）**：`llmobs/flink:1.20.5-paimon1.4.2`（1.6GB）与 `llmobs/spark:3.5.9-paimon1.4.2`（1.9GB）构建成功，7 个 jar 在构建时全部通过 sha1 校验；Flink UI 返回 200；额外验证了 Flink SQL 客户端和 `spark-sql` 都能加载同一个 Paimon catalog（都看到 `default` 库）。
- **解决的问题**：① uid 9999 在 Spark 镜像里没有用户名，Hadoop 报 "Unable to determine current user"，在镜像里新建了 uid 9999 的 `llmobs` 用户；② `spark-sql` 默认在只读的工作目录建 Derby 元数据库，改到 `/tmp`。
- **留给 T04**：`docker compose exec` 默认以 root 身份执行，运行 Flink SQL 客户端时要加 `--user flink`，否则建出的目录归 root 所有，Spark 和 Flink 作业会写不进去。

#### T04 Paimon 冒烟测试 `P0 · 0.5 天 · T03`
- **做什么**：在 Flink SQL Client 中创建 Paimon catalog 和一张测试主键表，写入几行（包括重复主键）并读出；然后用 Spark SQL 读同一张表。
- **产出**：`infra/flink/sql/00_catalog.sql`；`make flink-sql`、`make spark-sql` 两条命令。
- **验收**：Flink 写入的数据 Spark 能读到；重复主键只保留一行。
- **结果（2026-11-19 完成）**：`make smoke` 4 项全部通过，重复运行结果一致：① Flink 分两次写入、第二次含重复主键，Spark 读到 4 行且重复主键已合并为最新值；② Spark 再写入 1 行更新 + 1 行新增，得到 5 行；③ Flink 读到 Spark 写入后的结果；④ 表目录归 uid 9999 所有。双向读写都验证了，后面的 Spark 批作业可以直接写 Paimon 表。
- **新增命令**：`make flink-sql`（以 flink 用户运行，自动加载 catalog）、`make spark-sql`、`make smoke`。JobManager 挂载了 `infra/flink/sql/`，改 SQL 不需要重建镜像。
- **🏁 M0 完成**

### M1 最小链路

#### T05 Python 项目骨架 `P0 · 0.5 天 · 无（可与 M0 并行）`
- **做什么**：`uv init`，Python 3.11；按 `Claude.md` 第 2 节建立 `src/llmobs/` 目录；配置 ruff 和 pytest。
- **产出**：`pyproject.toml`、目录结构、`make test`。
- **验收**：`make test` 能运行（哪怕只有一个空测试）。
- **结果（2026-11-20 完成）**：用 Homebrew 安装 uv 0.13.9，uv 管理的 Python 3.11.18（`.python-version` 固定 3.11，不依赖 anaconda）；`pyproject.toml` 采用 src 布局（hatchling），dev 依赖 pytest 9.2、ruff 0.17；建立 `src/llmobs/` 下 instrumentation / agent / simulator / batch / eval / dashboard 六个子包。`make test` 7 项通过（版本号 + 6 个子包可导入），`make lint` 通过。Makefile 只在末尾追加 `test`、`lint` 两个命令，未改动已有内容。运行时依赖留到 T06 再加。

#### T06 事件 schema 与异步 producer `P0 · 1 天 · T05`
- **做什么**：`instrumentation/schema.py` 定义事件 dataclass、默认值、校验、`latency_ms` 计算、prompt hash；`instrumentation/producer.py` 实现 `emit()`，key 用 `trace_id`，发送失败只记日志。
- **产出**：两个模块及单元测试。
- **验收**：单元测试覆盖：缺必填字段时拒绝；Kafka 不可用时 `emit()` 不抛异常；序列化后的 JSON 与 `Claude.md` 第 3 节一致。
- **结果（2026-11-20 完成）**：`make test` 54 项全部通过，`make lint` 通过。
  - `schema.py`：`build_event()` 是唯一入口，输出字段与顺序和 `Claude.md` 第 3 节完全一致（有测试逐项比对）。时间戳接受 epoch 秒、datetime、ISO 字符串，统一输出毫秒精度、Z 结尾；`latency_ms` 由截断到毫秒后的时间戳计算，与序列化结果严格一致；`retry_count` 自动等于 `attempt - 1`；`messages` 只用来算 `prompt_hash`，`user_id` 只用来算 `user_id_hash`，原文不进事件。共 23 种非法输入会被拒绝，包括缺必填字段、枚举值非法、`ts_end` 早于 `ts_start`、失败却没有 `error_type`、llm span 缺 model、tool span 缺 tool_name、未知字段（例如 `cost_usd`，成本不进事件）。
  - `producer.py`：`emit()` 永不抛异常（事件非法、produce 出错、producer 创建失败、flush 出错都只记日志），返回值表示是否进入发送队列；key 为 `trace_id`；producer 懒加载，地址读 `KAFKA_BOOTSTRAP`；`stats()` 统计 queued / delivered / delivery_failed / rejected / produce_failed，供后面的模拟器和压测使用；atexit 时兜底 flush。
  - Kafka 不可用：真实 producer 指向没人监听的端口，`emit()` 0.5 秒内返回，投递失败只计数。真实 Kafka 往返：事件写入 `llm.calls.raw`，再从各分区末尾读回同一条，检查通过（Kafka 未启动时这项测试会自动跳过）。
  - 新增依赖 `confluent-kafka` 2.16.2。
- **发现的问题**：① 本机 `localhost` 会先解析成 `::1`，而端口只绑定了 IPv4，所以 producer 设置 `broker.address.family=v4`。② **Kafka 数据没有落到数据卷**：broker 实际写在容器内的 `/tmp/kafka-logs`，因为没有设置 `KAFKA_LOG_DIRS`；容器重建后 topic 全部丢失。经用户批准，在 docker-compose.yml 中加了 `KAFKA_LOG_DIRS: /var/lib/kafka/data`（见 T02 的"后续修复"）。

#### T07 Flink Kafka 源表与 ODS `P0 · 1 天 · T04`
- **做什么**：Kafka 源表（含 `proc_time` 和 30 秒 watermark），ODS append 表，作业提交脚本（`envsubst` 替换占位符）。
- **产出**：`infra/flink/sql/02_ods_dwd.sql`（ODS 部分）、`infra/flink/submit.sh`、`make flink-submit`。
- **验收**：用 `kafka-console-producer` 手工发几条 JSON，ODS 表中能查到。
- **结果（2026-12-18 完成）**：`make verify-t07` 8 项全部通过：合法事件字段正确、跨天事件进入正确的 UTC 分区；缺字段和时间戳非法的事件原样保留；非 JSON 消息被跳过且作业不中断；发送 600 条消息的途中重新提交作业，ODS 恰好 600 行，没有重复的 Kafka 位点。
- **与原计划的差异**：① 前面任务的代码已冻结，所以作业 SQL 不放在单个 `02_ods_dwd.sql`，而是拆到 `infra/flink/sql/job/ddl/` 和 `job/insert/`，`submit.sh` 按文件名顺序拼成一个作业，后续任务只加文件。② 新命令放在 `mk/*.mk`，由 `GNUmakefile` 加载（GNU make 优先读取它，它再 include 原来的 `Makefile`），`Makefile` 没有改动。③ ODS 增加 `kafka_partition`、`kafka_offset`、`ingest_time` 三列。
- **解决的问题**：① `model` 在 Flink 1.20 是保留字，要加反引号。② `ts_end` 是事件时间列，直接写入 sink 时遇到 NULL 会空指针，导致作业反复重启，`CAST` 成普通列后解决。③ `flink stop/cancel` 命令与 Hadoop 预打包 jar 里的旧版 commons-cli 冲突，改用 REST API。④ Flink 向 Kafka 提交位点是异步的，停止作业时可能没写成功，新作业会从头重读、ODS 出现重复；改为提交前用 ODS 中的最大位点 + 1 重设消费组。

#### T08 最小模拟器 + DWD 入湖 `P0 · 1 天 · T06, T07`
- **做什么**：最小版模拟器，只有 1 个 feature、固定步数、正常数据，按 trace 结构生成事件并通过 `emit()` 发送；Flink 写入 DWD 主键表（此时成本字段可以先为 NULL）。
- **产出**：`simulator/run.py`（`live` 模式）、DWD 建表和写入 SQL、`make sim-live`。
- **验收**：模拟器运行 5 分钟，DWD 行数持续增长；用 `trace_id` 查询能看到完整的 span 树，parent 关系正确。
- **结果（2026-12-18 完成）**：`make verify-t08` 5 项全部通过：模拟器以 20 QPS 连续运行 5 分钟，发送 6000 条事件（1200 个 trace），期间 DWD 行数每次采样都在增长，结束后恰好 6000 行、1200 个 trace；每个 trace 都有 5 个 span 和 1 个根，4800 个非根 span 都能找到更早结束的父 llm span。作业的 13 次 checkpoint 全部成功，没有异常；常驻容器合计约 1.5GB。T07 验收作为回归重跑，仍全部通过。
- **实现说明**：模拟器在每个事件的 `ts_end` 到达时才发送，与真实埋点一致；`--run-id` 写进 trace_id 前缀，验收时只查本次数据。DWD 比设计多了 `prompt_hash`、`user_id_hash` 两列（T34 要用，避免以后重建表），`write-buffer-size` 从默认 256MB 降到 32MB。
- **🏁 M1 完成：最小端到端链路打通。** 建议在这里提交一次，并在 README 路线图勾选 Phase 0。

### M2 实时价值

#### T09 价格维表与成本计算 `P0 · 1 天 · T08`
- **做什么**：建立 `dim_model_price_hist` 与 `dim_model_price_current`，写入初始价格；清洗视图 `v_call_enriched` 通过 lookup join 计算 `cost_usd`。
- **产出**：`infra/flink/sql/01_dim.sql`、价格初始化脚本、更新后的 DWD 写入逻辑。
- **验收**：抽 5 条 DWD 记录手工核算成本，结果一致；未知模型的成本为 NULL 而不是报错。
- **结果（2026-12-18 完成）**：`make verify-t09` 5 项全部通过：5 个模型各一条随机 token 数的事件，DWD 成本与用 Python Decimal 独立核算的结果 8 位小数完全一致；未知模型的成本为 NULL，作业不中断；作业运行中新增一个模型的价格，不重启就能用上。
- **实现说明**：① 价格的唯一来源是 `infra/prices.csv`（附核对日期和官方来源），`make init-prices` 校验后同步到两张维表，改价后重新执行即可。② 工具调用成本记为 0，所以 `cost_usd` 为 NULL 只表示价格缺失。③ 用 upsert + DELETE 同步，不用 INSERT OVERWRITE：Paimon 流式读取默认跳过 OVERWRITE 产生的变更，运行中的作业会读不到新价格。
- **已知限制**：DeepSeek 现在分峰谷时段计价，价格表取谷时价，峰时成本会被低估（峰时为两倍）。`deepseek-chat` 已不在官方价目表中，只作为模拟数据的参考价保留；T21 的真实 Agent 要改用 `deepseek-flash`。

#### T10 模拟器扩展：多 feature 与异常注入 `P1 · 1 天 · T08`
- **做什么**：`profiles.py` 定义 3 个 feature 的步数、token、延迟、失败率分布；`anomalies.py` 实现 `loop`、`token-spike`、`fail-rate`、`retry-storm`、`dup-rate`、`late-rate`、`bad-rate`；增加 `backfill` 模式。
- **产出**：完整模拟器、对应的 Makefile 参数。
- **验收**：每个开关单独运行，在 Kafka 中能观察到对应的数据特征。
- **结果（2026-12-18 完成）**：`make verify-t10` 10 项全部通过，单元测试 85 项通过。每个开关单独运行后从 Kafka 读回：loop 出现 50 次调用的 trace（正常最长 8）；token-spike 平均输入为 10.3 倍；fail-rate 失败率 29.7%（正常 2.8%）；retry-storm 重试占比 44.5%（正常 1.0%）；重复、延迟、损坏的条数都与模拟器统计一致，延迟消息实际晚 30.0 到 31.4 秒到达。
- **实现说明**：T08 的 `run.py` 没有改动，新入口是 `simulator/cli.py`，`make sim-live` 已指向它。业务异常默认只作用于 `text_to_sql`，可用 `--inject-after`、`--inject-for` 限定时间段，便于先积累告警基线再注入。
- **与原计划的差异**：`backfill` 用"平均每天事件数"（默认 2 万）控制数据量，不用 QPS：30 天 × 50 QPS 是 1.3 亿条，本机放不下。画像参数为人工设定，没有用 BurstGPT 等公开 trace 校准。

#### T11 去重与乱序验证 `P1 · 0.5 天 · T09, T10`
- **做什么**：用 `--dup-rate 0.05` 和 `--late-rate 0.05 --late-sec 30` 运行，验证 DWD 去重和 watermark 行为；学习并记录 checkpoint、主键表合并、bucket 的作用。
- **产出**：验证脚本（比较模拟器发送的唯一 span 数与 DWD 行数）；学习笔记写进 `docs/notes.md`。
- **验收**：DWD 行数 = 唯一 span 数；验证清单第 1、2 项打勾。
- **结果（2026-12-18 完成）**：`make verify-t11` 4 项全部通过。实时运行 150 秒，混入 278 条重复、289 条延迟 30 秒、55 条损坏的消息：DWD 恰好等于 5984 个唯一 span，ODS 保留全部 6262 条合法消息。用同一段 Kafka 数据重放窗口计数，容忍 30 秒时丢弃 0 条，容忍 5 秒时丢弃 38 条。验证清单第 2 项等 T12 的实时窗口验收后再打勾。
- **踩坑**：第一版重放对照里两种设置都丢弃 0 条，原因是数据瞬间读完，而 watermark 默认每 200 毫秒才推进一次；改为逐条推进（`on-event`）后对照才有效。笔记见 `docs/notes.md`。

#### T12 分钟级聚合 `P0 · 1 天 · T09`
- **做什么**：TUMBLE 窗口聚合写入 `dws_llm_feature_1min`；所有 INSERT 合并为一个 `STATEMENT SET`。
- **产出**：`infra/flink/sql/03_dws_alert.sql`（聚合部分）。
- **验收**：每分钟产生新窗口行；手工对比某一分钟的 `call_cnt` 与 DWD 中同窗口的计数（流式未去重，允许有少量偏差）。
- **结果（2026-12-18 完成）**：`make verify-t12` 3 项全部通过。实时运行 210 秒，5% 的数据晚到 30 秒；期间完整关闭的 2 个窗口共 16 行，调用数、成本、token、失败数、重试数、平均和最大延迟，与用 DWD 明细重新聚合的结果全部一致（4884 条）。
- **已知限制**：重新提交作业时，未关闭的窗口会丢失状态，那一分钟的聚合值会偏小；天级账目以 Spark 为准，不受影响。

#### T13 告警规则 `P0 · 1 天 · T12`
- **做什么**：Postgres `alert_event` 表；Flink JDBC sink；OVER 窗口计算 1 小时基线；四条规则。
- **产出**：`infra/postgres/init.sql`（告警部分）、告警 SQL。
- **验收**：作业稳定运行，正常数据下不产生告警。
- **结果（2026-12-18 完成）**：`make verify-t13` 7 项全部通过，没有用到退路。回灌 70 分钟、8.3 万条数据：60 分钟正常数据没有任何告警；token 突增触发 cost_spike（观测值约为基线的 6 倍），限流重试触发 retry_storm 和 fail_rate，模型变慢触发 latency_degrade；未注入异常的 feature 没有告警，作业没有异常。T07 验收作为回归重跑，仍全部通过。
- **与原计划的差异**：① 基线扣除了当前分钟，突增本身不会抬高基线。② 失败率、重试、延迟三条规则的最小样本从 20 次调用提高到 50 次，否则工具调用 4% 的正常失败率在小样本下会误报。③ 告警表在 `infra/postgres/10_alert.sql`，`00_init.sql` 未改；已有的数据库用 `make pg-init` 补建。告警按主键 upsert，故障恢复后不会重复。
- **退路**：OVER 窗口调试超过 1 天仍不通，改为 Flink 把分钟聚合写入 Postgres，Python 进程每分钟判断。README 中说明这个取舍。

#### T14 告警验证 `P1 · 0.5 天 · T10, T13`
- **做什么**：分别注入四种异常，记录从注入到告警出现的时间。
- **产出**：验证记录（时间、规则、观测值、基线）。
- **验收**：四种异常都在 2 分钟内产生告警；验证清单第 4 项打勾。
- **结果（2026-12-18 完成）**：`make verify-t14` 5 项全部通过，40 QPS 实时数据，30 分钟正常数据作基线，异常都从某分钟的第 20 秒开始：

  | 注入 | 规则 | feature / model | 从注入到告警写入 | 观测值 | 基线 |
  |---|---|---|---|---|---|
  | loop（30% 的任务死循环） | cost_spike | text_to_sql / deepseek-chat | 91 秒 | $1.94 / 分钟 | $0.23 / 分钟 |
  | token-spike | cost_spike | report_generation / deepseek-v4-pro | 91 秒 | $6.61 / 分钟 | $1.04 / 分钟 |
  | fail-rate | fail_rate | customer_support / gpt-4o-mini | 71 秒 | 16.5% | 10% |
  | retry-storm | retry_storm | text_to_sql / deepseek-chat | 111 秒 | 51.5% | 30% |

- **第一次未通过，做了设计调整**：原来用 1 分钟滚动窗口，token-spike 和 retry-storm 分别用了 130、131 秒。异常从分钟中间开始时，不完整的那一分钟达不到阈值，要等下一分钟结束再加 30 秒 watermark。改为 1 分钟滑动窗口、每 20 秒计算一次（新增 `ddl/65_alert_sliding.sql` 替换基线视图，规则和 DWS 分钟表不变），重跑 T13 仍然零误报。代价是同一异常持续期间每 20 秒写一条告警。
- **灵敏度边界**：cost_spike 按 feature × model 的总成本判断，10% 的任务死循环（成本约 5.7 倍，扣除启动阶段低于 5 倍）没有触发，30% 才触发。流量大时，单个死循环任务不会触发这条规则，要靠 T16 的 trace 汇总发现。
- **🏁 M2 完成。** README 路线图勾选 Phase 2、Phase 3。

### M3 批处理

#### T15 Spark 读写 Paimon 的作业框架 `P0 · 0.5 天 · T08`
- **做什么**：PySpark 作业模板（SparkSession、Paimon catalog、参数 `--dt`）；`make batch DT=...` 用 `docker compose run --rm` 运行。
- **产出**：`batch/common.py`、Makefile 命令。
- **验收**：作业能读取 DWD 某一天的数据并打印行数，退出后容器自动删除。
- **结果（2026-12-18 完成）**：`make verify-t15` 3 项全部通过：Spark 读到 2026-12-18 的 315653 行、65937 个 trace，与 Flink 查询一致；没有数据的日期返回失败，避免用空结果覆盖已有数据；没有残留容器。
- **实现说明**：入口是 `batch/run.py`，多个作业在同一个 SparkSession 里依次执行，只启动一次 JVM。每个作业是一个提供 `run(spark, dt)` 的模块，后续任务在自己的 `mk/*.mk` 里用 `BATCH_JOBS +=` 追加。Spark 镜像里是 Python 3.10，批作业不能 import 依赖 3.11 的模块（如 `schema.py`）。

#### T16 trace 粒度汇总 `P0 · 1 天 · T15`
- **做什么**：实现 `dws_llm_trace_1d`，包括跨天 trace 的处理、`MIN_BY` 修正后的 `first_fail_type`、`final_success` 列。
- **产出**：`batch/dws_trace_1d.py`。
- **验收**：用模拟器 backfill 的数据运行；手工构造一个已知结构的 trace（第 3 步工具失败）核对各列；同一天重跑两次结果一致。
- **结果（2026-12-18 完成）**：回灌 30 天、602673 条事件（发送用时 32 秒），`make verify-t16` 6 项全部通过：4 条手工构造的 trace 逐列核对正确（第 3 步工具失败且重试后成功、最终失败且价格缺失、跨零点）；2026-12-16 连续跑两次，4261 行的校验和一致；trace 数、span 数、总成本与 Flink 独立计算一致。
- **修正设计中的错误**：`Claude.md` 8.1 节只读 D 和 D+1 两个分区，D-1 深夜开始的 trace 在 D 只剩后半段，会被误认为是 D 开始的新任务。改为读 D-1、D、D+1 三天。
- **成功的两个口径**：`has_failure` 表示任意一步失败过；`final_success` 表示最后一次 llm 调用成功，即任务最终完成。任务成功率用后者。

#### T17 天级精确汇总 `P1 · 0.5 天 · T15`
- **做什么**：`dws_llm_feature_1d`，含 p50 / p95 / p99、重试成本占比、缓存命中率，维度包括 `prompt_version`。
- **产出**：`batch/dws_feature_1d.py`。
- **验收**：与 DWD 直接聚合的结果一致；重跑幂等。
- **结果（2026-12-18 完成）**：`make verify-t17` 3 项全部通过：取 2026-12-16 的 19712 条 DWD 明细，用 Python 独立计算 11 个维度组合的 15 个指标，与 Spark 结果逐列一致，成本精确到 8 位小数；连续跑两次校验和相同。分位数用精确的 `percentile`，不用 `percentile_approx`。

#### T18 导出 ADS 到 Postgres `P0 · 0.5 天 · T16, T17`
- **做什么**：按 dt 先删后写的方式导出 `ads_cost_daily`、`ads_trace_daily`。
- **产出**：`batch/export_ads.py`、ADS 建表语句。
- **验收**：重跑后 Postgres 中没有重复行；验证清单第 6 项打勾。
- **结果（2026-12-18 完成）**：`make verify-t18` 6 项全部通过：30 天完整批处理（trace 汇总、天级汇总、导出）共用时 63.6 秒；ADS 的调用数、任务数、步数、总成本与 DWS 完全一致（602675 次调用、128803 个任务、$421.25）；重跑一天后四张 ADS 表的 2197 行内容没有任何变化。
- **实现说明**：先写临时表，再在一个事务里删除当天旧数据并插入，中途失败不会留下删了一半的数据。除原计划的两张表外，增加 `ads_trace_fail_daily`（首次失败步位与类型）和 `ads_trace_cost_hist`（单任务成本分布），供 T27 看板使用。新增 `make batch-range FROM=... TO=...` 处理一段日期。

#### T19 历史成本重算 `P1 · 0.5 天 · T17`
- **做什么**：`reprice.py` 按 `dim_model_price_hist` 的生效区间重算 DWD 的 `cost_usd`，然后重跑 T16 到 T18。
- **产出**：`batch/reprice.py`、`make reprice`。
- **验收**：修改某个模型的历史价格并重算，ADS 中对应日期的成本按预期变化；验证清单第 3 项打勾。
- **结果（2026-12-18 完成）**：`make verify-t19` 6 项全部通过：临时把 gpt-4o-mini 两天的价格翻倍并重算，这两天的成本恰好翻倍（$1.1219 → $2.2439，$1.0859 → $2.1718），前后两天和其他模型不变；恢复原价再重算后，四张 ADS 表与开始时完全一致；期间实时作业正常运行。
- **实现说明**：`make reprice FROM=... TO=...` 先重算全部日期的 DWD，再从前一天开始重跑汇总与导出，因为跨天 trace 的成本来自两个分区。只处理已结束的日期，避免与实时作业同时写当天分区。
- **发现的问题**：T09 的价格同步 SQL 每行都带 `CAST`，Flink 把每行当成一个独立数据源、各预留 512 个网络缓冲区，价格表超过 5 行时 `make init-prices` 会报 Insufficient number of network buffers。T19 新增 `pricing_sql.py` 只产生一个数据源，用 27 行的价格表验证通过。经用户批准，`scripts/init_prices.sh` 也改为调用 `pricing_sql`，T09 验收重跑 5 项全部通过。
- **🏁 M3 完成。**

### M4 Agent 与评测（Python 部分可与 M2、M3 并行）

#### T20 完整埋点封装 `P1 · 1 天 · T06`
- **做什么**：`context.py`（contextvars）、`client.py`（关闭 SDK 重试、自行重试、每次尝试一个 span、捕获所有异常）、`tools.py`（`@traced_tool`、`@traced_retrieval`）、抽样 payload 发送。
- **产出**：`instrumentation/` 完整模块与单元测试。
- **验收**：单元测试覆盖：异常时仍发事件；重试 2 次产生 3 个 span 且 `attempt` 递增；嵌套工具调用的 `parent_span_id` 正确；Kafka 停止时业务调用正常返回（验证清单第 7 项）。
- **结果**：`make verify-t20` 7 项全部通过。用本地模拟接口走真实 SDK、Kafka 和 Flink：两次 429 后成功得到 3 个 span，`attempt` 为 1、2、3，parent 关系和成本正确；停掉 Kafka 后同样的业务耗时 0.15 秒（正常时 0.18 秒）；恢复 Kafka 后实时作业自动恢复，新事件入湖。
- **依赖**：新增 `openai`。3.x 版本的 SDK 底层是 `httpx2` 而不是 `httpx`，单元测试里模拟响应要用 `httpx2.MockTransport`。
- **未覆盖**：payload 已发送到 `llm.calls.payload`，但 workflow 中没有把它写入 `dwd_llm_payload` 的任务。
- **已知问题（原因未找到）**：首次验收时，Kafka 恢复后的一次 DWD 查询卡在 Paimon 读 parquet 的异步读取上，300 秒后超时失败。数据没有丢失，日志中没有内存溢出。之后同一查询连续执行 25 次（单次 7 到 22 秒）都正常，验收重跑也通过。如果再次出现，先保存 TaskManager 的线程堆栈再重启。

#### T21 text-to-SQL Agent `P1 · 1 天 · T20`
- **做什么**：从 Spider 或 BIRD 选 2 到 3 个 SQLite 数据库；实现 `list_tables`、`describe_table`、`run_sql`（只读）三个工具；function calling 循环，最多 6 步；提示词 `v1.md`。
- **产出**：`agent/`、`make agent Q="..."`。
- **验收**：10 个问题中能正确回答大部分；每次运行在 DWD 中产生 `source=agent` 的完整 trace。
- **结果**：`make verify-t21` 7 项全部通过，单元测试 129 个通过。用 `deepseek-flash`（关闭思考模式）和 BIRD 的 `superhero`、`student_club`、`formula_1` 三个数据库，按固定随机种子抽两组、每组 10 题，分别答对 8 题和 7 题。20 个 trace 共 169 个 span 全部入湖，span 树没有断链，成本共 $0.0064。
- **判对口径**：回答包含标准结果的全部值即算对。最初只按 SQL 执行结果严格比对，第一组只有 4/10（两组最终为 4/10 和 3/10），多数是 SQL 多查了几列、但回答正确。因此改了口径，并加入第二组没看过的题来确认。"包含"这个口径偏宽松，发现不了多说的内容。
- **留给 v2 提示词**：v1 没有要求 SQL 只返回问题所问的列，这是严格口径得分低的主要原因，v1 保持不改，作为 T24 版本对比的基线。另有几题的标准 SQL 本身有争议（例如用进站表回答最快圈速）。
- **模型名**：官方接口仍接受 `deepseek-chat`，但实际返回 `deepseek-flash`，按旧名记录会用错价格，所以 Agent 会换算成实际名称。
- **已知限制**：超出步数时会补一个失败的 `step_limit` span，`has_failure` 能反映出来；但 T16 的 `final_success` 只看最后一次 llm 调用，这类任务仍会算作成功。
- **数据准备**：下载 `dev.zip` 到 `data/raw/bird/` 后执行 `make prepare-db`。

#### T22 准备评测集 `P1 · 0.5 天 · 无（随时可做）`
- **做什么**：从 Spider / BIRD 中抽取与 T21 数据库对应的 100 到 200 条问题和标准 SQL，统一为 JSONL；另选 50 条留作人工标注。
- **产出**：`data/eval/testset_v1.jsonl`（不入库，在 README 中说明获取方式）、数据准备脚本。
- **验收**：每条的标准 SQL 都能在对应数据库上执行成功。
- **结果**：`make verify-t22` 5 项全部通过。共 150 题，三个数据库各 50 题（BIRD dev 的 simple 20 题、moderate 15 题，修订版 mini-dev 15 题），标准 SQL 全部可执行且结果非空；重复生成逐字节相同。人工标注子集 50 题在 `label_v1.jsonl`，标注在 T25 进行。
- **获取方式**：把 [dev.zip](https://bird-bench.oss-cn-beijing.aliyuncs.com/dev.zip)（346 MB）和 [mini_dev_sqlite.jsonl](https://huggingface.co/datasets/birdsql/bird_mini_dev/resolve/main/data/mini_dev_sqlite.jsonl)（0.5 MB）下载到 `data/raw/bird/`，再执行 `make prepare-db`、`make testset`。数据授权为 CC BY-SA 4.0，不入库。`testset_v1.jsonl` 的 sha256 以 `b7cb2034` 开头，可用来确认是同一份。
- **抽题限制**：排除了标准结果超过 50 行的题（抽题时遇到 3 道）。

#### T23 评测执行 `P1 · 1 天 · T21, T22`
- **做什么**：`run_eval.py` 对指定 prompt_version 跑测试集，计算 SQL 可执行率、结果一致率、步数、成本；写入 `eval_run`、`eval_case`（含 `trace_id`）。
- **产出**：`eval/run_eval.py`、评测相关表、`make eval V=...`。
- **验收**：先用 20 条跑通再跑全量；v1 的结果写入 Postgres。
- **结果**：`make verify-t23` 7 项全部通过。v1 全量 150 题（`v1-20261218T063027`，8 并发，300 秒，接口无报错）：SQL 结果完全一致 19.3%，回答包含标准结果 69.3%，SQL 可执行率 100%，平均 4.72 步，每题 $0.000425。每题成本与湖里按价格维表计算的结果逐题一致。
- **口径**：通过（`passed`）指 SQL 执行结果与标准完全一致，与 BIRD 官方相同；`answer_match` 指回答包含标准结果的全部值，口径较宽松，单独一列。两者差距大，是因为 v1 没有要求 SQL 只返回所问的列：未通过的 121 题中，列不符 57 题、只是多查了列 40 题、超出 6 步 20 题、行或值不对 4 题。
- **依赖**：新增 `psycopg`，评测从本机直接写 Postgres。

#### T24 版本回归 diff `P1 · 0.5 天 · T23`
- **做什么**：根据 v1 的失败 case 写出 `v2.md`；`regress.py` 对比两个 run，输出 fixed / broken / same 分类和 Markdown 报告。
- **产出**：`eval/regress.py`、`agent/prompts/v2.md`、`make regress`。
- **验收**：报告中列出变好和变差的 case，并按问题类型归类。
- **结果**：`make verify-t24` 6 项全部通过，完整报告见 [docs/eval/v1-vs-v2.md](docs/eval/v1-vs-v2.md)。150 题中变好 60 题、变差 2 题，SQL 结果完全一致从 19.3% 升到 58.0%（p < 0.001），超出步数从 20 题降到 3 题。每题成本没有明显差别：v2 为 $0.000393，v1 两次分别为 $0.000425 和 $0.000389，差异主要来自缓存命中。
- **结论要分开看**：v2 主要是让 SQL 只返回所问的列、用一条 SQL 直接算出答案。"回答包含标准结果"只从 69.3% 变为 72.0%，变好 16 题、变差 12 题，没有显著差异（p = 0.57），不能说 v2 的回答更正确。
- **防止过拟合**：写 v2 时只看了评测集中偶数位置 75 题的失败情况。没看过的 75 题提升幅度相同（20% 到 57%）。
- **随机波动**：v1 重跑一次（`v1-20261218T063701`），通过与否有 7 题不同，SQL 结果完全一致率为 18.7%，远小于两个版本的差距。

#### T25 judge 与校准 `P2 · 1 天 · T23`
- **做什么**：`judge.py` 对最终回答打 1 到 5 分；人工标注 50 条；计算一致率（分差 ≤1 的比例或 Cohen's kappa）。
- **产出**：`eval/judge.py`、`judge_calibration` 表、一致率报告。
- **验收**：一致率有明确数字；低于 0.7 时报告中注明 judge 结论不采信。
- **进度**：judge 已用 `deepseek-v4-pro` 给两个版本打分（v1 平均 3.81，v2 平均 4.02），标注页由 `make label-page` 生成。等待 50 题人工评分，之后执行 `make calibrate` 得到一致率，在此之前 judge 分数不作为结论。
- **采信标准（标注前确定）**：分差不超过 1 的比例和二次加权 kappa 都不低于 0.7。

#### T26 离线评测 × 线上指标 `P1 · 0.5 天 · T17, T24`
- **做什么**：`ads_eval_vs_online`：按 `prompt_version` 关联 `eval_run` 与 `dws_llm_feature_1d`。需要让两个版本的 Agent 都产生一定量的线上数据（可以用评测外的问题跑一批）。
- **产出**：ADS 表与导出逻辑。
- **验收**：能回答"v2 离线通过率更高，线上失败率和单次成本是否也更好"。
- **结果**：`make verify-t26` 4 项全部通过，线上数字与 DWD 明细独立核对一致。用评测集之外的 150 个问题模拟线上流量（`env=prod`），两个版本各回答一遍，再跑当天批处理；`make eval-vs-online` 查看对比。
- **回答**：v2 离线通过率更高（58.0% 对 18.7%）；线上没有给出回答的任务从 12 个（8.0%）降到 5 个（3.3%），方向一致，但样本小，差异不显著（Fisher 精确检验 p = 0.13）；单次成本 $0.000356 对 $0.000378，接近。
- **设计**：新增 Spark 作业 `ads_agent_online`，只统计 `source=agent`、`env=prod` 的任务，避免混入同名 feature 的模拟数据；"未完成"同时检查 `step_limit` span，弥补 T21 中提到的 `final_success` 的不足。`ads_eval_vs_online` 是 Postgres 视图，离线取每个版本最近一次全量评测。
- **🏁 M4 完成。** README 路线图勾选 Phase 4。

### M5 交付

#### T27 Streamlit 看板 `P1 · 1 天 · T18, T26`
- **做什么**：五个页面：成本、任务、延迟、告警、评测。只读 Postgres。
- **产出**：`dashboard/app.py`、`make dashboard`。
- **验收**：每个页面在 backfill 数据上都有内容；截图放入 `docs/images/`。
- **结果**：`make verify-t27` 7 项全部通过：五个页面在 30 天回灌数据上都有内容，总成本和筛选后的数字与 Postgres 一致。截图在 [docs/images/](docs/images/)，`make dashboard` 启动，只监听 127.0.0.1:8501。
- **口径**：比例先求和再相除，不平均每天的比例；分位数不能相加，延迟页同一天同一模型有多个提示词版本时取调用最多的版本。默认日期到前一天为止，因为当天批处理数据不完整。
- **依赖**：新增 `streamlit`。

#### T28 实测与压测 `P2 · 0.5 天 · T14`
- **做什么**：`make bench` 以固定 QPS 发送 N 条事件；记录 Flink 稳定吞吐、端到端延迟、峰值内存、批作业耗时、告警时延。
- **产出**：`make bench`、测量记录。
- **验收**：README"实测结果"表中所有"待测"都替换为真实数字（验证清单第 8 项）。

#### T29 验证清单收尾 `P2 · 0.5 天 · T19, T20`
- **做什么**：逐条执行 `Claude.md` 第 12 节的验证清单，重点补上第 5 项（Flink 重启后不重不漏）。
- **产出**：README 验证清单全部更新状态。
- **验收**：每一项都有实际执行记录。

#### T30 一键启动 `P2 · 0.5 天 · T27`
- **做什么**：`make setup` 串起启动、建 topic、建表、初始化价格、提交作业、backfill、跑批、启动看板。
- **产出**：完善的 Makefile。
- **验收**：在一个全新的目录中 `git clone` 后执行 `make setup` 能完整跑通。

#### T31 README 定稿 `P2 · 0.5 天 · T28, T29, T30`
- **做什么**：去掉"开发中"标记；"快速开始"改为实际可用的步骤；加入看板截图；在设计取舍部分补充开发中遇到的问题和解决方式。
- **产出**：最终版 README、LICENSE。
- **验收**：一个没看过项目的人能只靠 README 跑起来并理解设计。
- **🏁 M5 完成：项目可交付。**

### M6 扩展（P3，按价值排序）

| 任务 | 内容 |
|---|---|
| T32 | 用 LangGraph 重写 Agent，通过 callback 采集事件，与自写封装对比 |
| T33 | 数据质量监控：字段缺失率、trace 断链率 |
| T34 | 成本优化建议：重复 `prompt_hash`、可降级到小模型的简单请求 |
| T35 | 实时 p95：Flink UDAF + t-digest |
| T36 | 迁移到 OpenTelemetry SDK + Collector |

---

## 6. 建议排期

| 周 | 主线 | 并行支线 | 周末检查点 |
|---|---|---|---|
| 第 1 周 | T01 – T04（M0），T07 – T09 | T05、T06、T22 | M1 完成，DWD 有成本 |
| 第 2 周 | T10 – T14（M2），T15 – T16 | T20、T21 | M2 完成，trace 汇总可用 |
| 第 3 周 | T17 – T19（M3），T23 – T26（M4） | T25 | M3、M4 完成 |
| 第 4 周（缓冲） | T27 – T31（M5） | — | 项目可交付 |

如果进度落后，**优先砍 P2 和 P3**，保证 P0、P1 全部完成。P1 中最后才考虑砍的是 T16（trace 汇总）和 T24（版本回归），它们是项目区别于普通数据管道的地方。

---

## 7. 每个任务的工作流程

### 7.1 开始前
1. 确认依赖任务已完成并通过验收。
2. 从 `main` 切出分支：`git checkout -b t09-price-dim`（`t` + 任务编号 + 简短描述）。
3. 重读 `Claude.md` 中对应章节。

### 7.2 进行中
- 小步提交，提交信息格式：`T09: 价格维表与 lookup join`。
- 遇到与 `Claude.md` 设计不一致的情况，先改设计文档，再改代码，并在提交信息中说明原因。
- 一个任务超过预计时长的 2 倍仍未完成，停下来重新评估：拆分、换方案，或启用文档中的退路。

### 7.3 完成标准（Definition of Done）
- [ ] 验收标准中的每一条都**实际运行过**并看到结果
- [ ] 新增的 Python 代码有单元测试，`make test` 通过
- [ ] 没有提交 `.env`、密钥、数据文件
- [ ] 容器内存仍在预算内（`docker stats` 检查）
- [ ] 对应的 Makefile 命令可用
- [ ] 本文任务状态表已更新；完成里程碑时同步更新 README 路线图和验证清单
- [ ] 合并回 `main` 并推送

### 7.4 每次结束工作时
```bash
make down        # 释放内存
git push         # 推送当天进度
```

---

## 8. 风险与应对

| 风险 | 可能性 | 影响 | 应对 |
|---|---|---|---|
| Flink / Paimon / Spark 版本不兼容 | 高 | 阻塞 M0 | T01 优先做；采用 Paimon 文档示例中的版本组合 |
| 8GB 内存不够，频繁 swap | 中 | 开发变慢 | Spark 按需启动；压测时关闭其他应用；必要时用 Flink Batch 替代 Spark |
| Flink OVER 窗口告警调不通 | 中 | M2 延期 | 启用 Python 告警退路 |
| 模型 API 费用超预期 | 低 | 评测受限 | 先用 20 条跑通；选择便宜模型；评测结果缓存 |
| 评测集与 Agent 数据库不匹配 | 中 | M4 延期 | T22 尽早做，先确认数据库再写 Agent |
| 进度拖延 | 中 | 无法交付 | 按第 6 节规则砍 P2、P3 |

---

## 9. 任务状态

> 每完成一个任务就更新这一节。状态：⬜ 未开始 · 🟡 进行中 · ✅ 完成 · ⏸ 暂缓

| 任务 | 名称 | 优先级 | 预计 | 状态 |
|---|---|---|---|---|
| T01 | 核对组件版本 | P0 | 0.5 | ✅ |
| T02 | docker-compose 与 Makefile | P0 | 0.5 | ✅ |
| T03 | Flink 与 Spark 镜像 | P0 | 0.5 | ✅ |
| T04 | Paimon 冒烟测试 | P0 | 0.5 | ✅ |
| T05 | Python 项目骨架 | P0 | 0.5 | ✅ |
| T06 | 事件 schema 与 producer | P0 | 1 | ✅ |
| T07 | Flink 源表与 ODS | P0 | 1 | ✅ |
| T08 | 最小模拟器 + DWD | P0 | 1 | ✅ |
| T09 | 价格维表与成本计算 | P0 | 1 | ✅ |
| T10 | 模拟器多 feature 与异常注入 | P1 | 1 | ✅ |
| T11 | 去重与乱序验证 | P1 | 0.5 | ✅ |
| T12 | 分钟级聚合 | P0 | 1 | ✅ |
| T13 | 告警规则 | P0 | 1 | ✅ |
| T14 | 告警验证 | P1 | 0.5 | ✅ |
| T15 | Spark 作业框架 | P0 | 0.5 | ✅ |
| T16 | trace 粒度汇总 | P0 | 1 | ✅ |
| T17 | 天级精确汇总 | P1 | 0.5 | ✅ |
| T18 | 导出 ADS | P0 | 0.5 | ✅ |
| T19 | 历史成本重算 | P1 | 0.5 | ✅ |
| T20 | 完整埋点封装 | P1 | 1 | ✅ |
| T21 | text-to-SQL Agent | P1 | 1 | ✅ |
| T22 | 评测集准备 | P1 | 0.5 | ✅ |
| T23 | 评测执行 | P1 | 1 | ✅ |
| T24 | 版本回归 diff | P1 | 0.5 | ✅ |
| T25 | judge 与校准 | P2 | 1 | 🟡 |
| T26 | 离线 × 线上关联 | P1 | 0.5 | ✅ |
| T27 | Streamlit 看板 | P1 | 1 | ✅ |
| T28 | 实测与压测 | P2 | 0.5 | ⬜ |
| T29 | 验证清单收尾 | P2 | 0.5 | ⬜ |
| T30 | 一键启动 | P2 | 0.5 | ⬜ |
| T31 | README 定稿 | P2 | 0.5 | ⬜ |
