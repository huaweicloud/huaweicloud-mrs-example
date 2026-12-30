# ============================================================
#  Nexmark Spark 流性能测试 —— 环境配置
#  下方均为示例值，请按实际集群替换
# ============================================================

# MRS 客户端安装目录（含 bigdata_env 与 Spark/component_env）【必填，示例】
CLIENT_DIR=${CLIENT_DIR:-/opt/mrs/client}

# Kerberos 认证（安全集群必填；非安全集群留空则跳过 kinit）【示例】
KRB_USER=${KRB_USER:-testuser}
KRB_PASSWORD=${KRB_PASSWORD:-ExamplePassword}
KRB_REALM=${KRB_REALM:-EXAMPLE.COM}

# YARN 资源（按集群可用资源填写；A/B 对比时保持一致）
NUM_EXECUTORS=${NUM_EXECUTORS:-2}
EXECUTOR_CORES=${EXECUTOR_CORES:-2}
EXECUTOR_MEM=${EXECUTOR_MEM:-4g}
DRIVER_MEM=${DRIVER_MEM:-2g}
SHUFFLE_PARTITIONS=${SHUFFLE_PARTITIONS:-8}

# HDFS checkpoint 根目录（需对测试账号可写）【必填，示例】
CKPT_ROOT=${CKPT_ROOT:-hdfs://hacluster/tmp/nexmark-ckpt}

# 每批读取截止时间（毫秒）
MAX_BATCH_DURATION_MS=${MAX_BATCH_DURATION_MS:-1000}