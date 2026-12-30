# \、 — Beam Nexmark × Spark Structured Streaming 性能测试

用 Apache Beam Nexmark（2.78.0）在 **Spark Structured Streaming** runner 上跑流式/批式性能测试，

## 目录
```
sparkstream-test/
├── README.md                              # 本文：怎么打包 + 怎么用
├── kit/                                   # 套件脚本
│   ├── env.sh                             #   环境配置示例（客户端/Kerberos/checkpoint/资源）
│   ├── run_stream.sh                      #   单查询流式
│   ├── run_suite.sh                       #   流式套件 q0/1/2/3/8/16
│   └── run_batch_smoke.sh                 #   批模式冒烟 q0/1/2/3/8
├── docs/
│   └── Nexmark-Spark流任务性能测试指导.md   # 详细使用指导（env 变量/查询/结果/终止参数）
├── build/
│   └── pom.xml                            # Maven shade 工程（只重编译被修改的 q8/q3）
└── src/                                   # 仅被修改的两个类（基于官方 Beam 2.78.0）
    └── org/apache/beam/sdk/nexmark/queries/
        ├── Query8.java                    #   q8 容忍源重发（getAll 取首条）
        └── Query3.java                    #   q3 重复 person 不致命
```
源码出处：Apache Beam 官方 2.78.0；其余类直接来自 released 依赖，不在仓库重复存放。

---

## 怎么打包

### 前置
- JDK17/JDK21（编译）；Maven 3.9.x；运行可用集群 JDK21。

### 一步打包
```bash
export JAVA_HOME=/path/to/jdk17
mvn -f build/pom.xml -B clean package -DskipTests
```
pom 只编译 `src/` 下被修改的 `Query8.java`、`Query3.java`（与 released 依赖同 FQN，shade 时覆盖原版），
其余全部来自 released Beam 2.78.0；排除 `org.apache.spark:*`/`org.scala-lang:*`（由集群运行时提供，可跨版本 A/B）。

---

## 怎么用
按上面「怎么打包」产出 jar 后，放到 `kit/` 下命名 `nexmark-benchmark.jar`，将目录拷贝到MRS集群机器上
```
# 编辑 env.sh：客户端路径 / Kerberos 用户密码 realm / checkpoint / 资源
bash run_batch_smoke.sh                 # 批模式冒烟 q0/1/2/3/8
bash run_suite.sh                       # 流式套件 q0/1/2/3/8/16
bash run_stream.sh <query> [numEvents] [rate]   # 单查询流式
```
- 流式支持：q0/1/2/3/5/8/16（q5 热键慢建议单独跑）。
- 结果看 `results/` 下 perf/summary 的 `eventsPerSec`。
- 脚本已内置必需参数（monitorJobs、cancelStreamingJobAfterFinish、fanout=1、exchange.reuse=false 等），不要删改。
- **详细使用指导**（env 变量表、各查询说明、结果解读、终止参数）见 `docs/Nexmark-Spark流任务性能测试指导.md`。
