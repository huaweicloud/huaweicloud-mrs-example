# Nexmark Spark Structured Streaming 性能测试工具使用说明

**测试对象：Spark Structured Streaming（结构化流，微批模式）**，经 Beam Nexmark → SparkStructuredStreamingRunner 翻译为结构化流作业跑在 YARN 上（非 DStream）。

---

## 一、文件清单

把整个目录上传到运行主机（如 `/opt/nexmark-test/`）：

| 文件 | 用途 |
|---|---|
| `nexmark-benchmark.jar` |编译出的运行包|
| `env.sh` | **唯一需改的配置** |
| `run_stream.sh` | 流模式单查询测试 |
| `run_suite.sh` | 一键跑全部支持查询 |
| `run_batch_smoke.sh` | 批模式冒烟（仅验证环境通路） |

**前置条件**：运行主机已装 MRS 客户端；有可 `kinit` 的 Kerberos 账号（非安全集群可跳过）；YARN 有资源；HDFS 有可写目录。

---

## 二、使用步骤

```bash
# 1. 进入目录
cd /opt/nexmark-test

# 2. 按实际集群修改 env.sh
vi env.sh

# 3. 加执行权限
chmod +x *.sh

# 4. 跑一个流式查询（示例：q0）
bash run_stream.sh 0 5000000 100000 false 60

# 5. 看结果（脚本结束会直接打印 perf；文件在 results/）
cat results/perf-stream-q0-*.txt
```

**`env.sh` 需按集群填写**：MRS 客户端目录、Kerberos 账号/密码/realm、YARN 资源、HDFS checkpoint 目录、每批读取截止时间。其余脚本已内置，无需改动。

**一键跑全部支持查询**：
```bash
bash run_suite.sh 5000000 100000 false 60
# 汇总: results/suite-report-<时间戳>.txt
```

**先验证环境通路（可选，批模式）**：
```bash
bash run_batch_smoke.sh            # 默认 100000 事件，跑 q0/1/2/3/8
# 或指定事件数: bash run_batch_smoke.sh 200000
```
> 批冒烟只跑受支持查询子集（透传/map/filter/状态join/窗口join），逐个判定 PASS/FAIL。

---

## 三、命令与参数

`bash run_stream.sh <query> [numEvents] [rate] [rateLimited] [streamTimeoutSec]`

| 参数 | 默认 | 说明 |
|---|---|---|
| `query` | 必填 | 查询编号，见第四节 |
| `numEvents` | 5000000 | 生成事件总数，越大越接近稳态 |
| `rate` | 100000 | 事件时间戳推进速率（事件/秒） |
| `rateLimited` | false | **false=不限速压吞吐**；true=按实时限速 |
| `streamTimeoutSec` | 60 | 进入监控的等待秒数，保持小值即可 |

> 脚本已内置全部必需参数（`--monitorJobs=true`、`--cancelStreamingJobAfterFinish=true`、`--fanout=1`、`--conf spark.sql.exchange.reuse=false` 等），**不要删改**，否则会出现"无结果文件"或"任务不结束"。

---

## 四、支持的查询

| 查询 | 含义 | 流模式 | 备注 |
|---|---|---|---|
| q0 | 透传 | ✅ | |
| q1 | 货币转换 | ✅ | |
| q2 | 过滤 | ✅ | |
| q3 | 本地物品推荐（状态 join） | ✅ | |
| q16 | 重分区 | ✅ | |
| q5 | 热门物品（热键聚合） | ✅ | 很慢，用小 numEvents 单独跑 |
| q8 | 窗口 join | ✅ | |

`run_suite.sh` 默认跑 `0 1 2 3 8 16`；q5 单独跑：`bash run_stream.sh 5 1000000 100000 false 60`。

---

## 五、结果解读

运行结束在 `results/` 生成：
- `perf-stream-q<N>-<时间戳>.txt`：第 3 行是性能 JSON。
- `summary-stream-q<N>-<时间戳>.txt`：表格汇总，可直接贴报告。
- `stream-q<N>-<时间戳>.log`：完整日志。

**perf JSON 关键字段**：

| 字段 | 含义 |
|---|---|
| **`eventsPerSec`** | **事件吞吐（事件/秒），核心指标，越大越好** |
| `resultsPerSec` | 结果吞吐（聚合类查询关注） |
| `runtimeSec` | 实际处理耗时（秒） |
| `numEvents` / `numResults` | 处理事件数 / 产出结果数 |
| `timeDilation` | 时间膨胀比，>1 表示处理快于实时 |
| `errors` | **应为 `[]`**，非空即失败 |

**正常结束标志**：日志出现 `CANCELLED Query<N> (waiting for shutdown)` + `appended summary`。
其中 `SPARK_JOB_CANCELLED` / `TaskKilled` 是主动取消的**预期日志，不是错误**。

**性能对比建议**：同一查询先预热 1 次丢弃，再跑 3–5 次取 `eventsPerSec` 中位数；对比时保持 `env.sh` 与命令参数一致，唯一变量是被测 Spark 版本。

---

## 六、常见问题

| 现象 | 处理 |
|---|---|
| 没有 perf/summary 文件 | 确认没删 `--monitorJobs=true`；或作业失败，看日志 `Exception`/`FAILED` |
| 任务一直不结束 | 确认没删 `--cancelStreamingJobAfterFinish=true`；手动结束：`ps -ef \| grep nexmark-benchmark` 找 driver pid，`kill <pid>` |
| kinit / 认证失败 | 核对 `env.sh` 账号/密码/realm，先手动 `kinit user@REALM` 验证 |
| q5 特别慢 | 热键聚合预期瓶颈，用小 numEvents 单独跑 |
| 某查询 numEvents 没跑满设定值 | 输出停止触发 idle-stop 提前结束（errors=[] 仍成功），按实际 numEvents 算吞吐 |
