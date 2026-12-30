#!/bin/bash
# ============================================================
#  Nexmark 流模式性能测试（Spark Structured Streaming on YARN）
#  用法: bash run_stream.sh <query> [numEvents] [rate] [rateLimited] [streamTimeoutSec]
#  示例: bash run_stream.sh 0 5000000 100000 false 60
#        bash run_stream.sh 5 5000000 100000 false 60
#  参数:
#    query           查询编号 0/1/2/3/5/8/16（q3/q8 已修复可跑流式）
#    numEvents       生成事件总数，默认 5000000
#    rate            事件时间速率(事件/秒)，默认 100000
#    rateLimited     是否按 wallclock 限速: false=压吞吐(默认) / true=模拟实时负载
#    streamTimeoutSec 进入监控的等待秒数，默认 60（宜小，见文档"终止机制"）
# ============================================================
HERE=$(cd "$(dirname "$0")" && pwd)
source "$HERE/env.sh"
source "$CLIENT_DIR/bigdata_env" >/dev/null 2>&1
source "$CLIENT_DIR/Spark/component_env" >/dev/null 2>&1

QUERY=${1:?用法: bash run_stream.sh <query> [numEvents] [rate] [rateLimited] [streamTimeoutSec]}
NUM_EVENTS=${2:-5000000}
RATE=${3:-100000}
RATE_LIMITED=${4:-false}
STREAM_TIMEOUT=${5:-60}

JAR="$HERE/nexmark-benchmark.jar"
[ -f "$JAR" ] || { echo "[ERROR] 找不到 jar: $JAR"; exit 1; }

# Kerberos 认证（票据有效则跳过）
if [ -n "$KRB_USER" ]; then
  klist -s 2>/dev/null || echo "$KRB_PASSWORD" | kinit "$KRB_USER@$KRB_REALM" || { echo "[ERROR] kinit 失败"; exit 1; }
fi

mkdir -p "$HERE/results"
TS=$(date +%Y%m%d-%H%M%S)
CKPT="$CKPT_ROOT/q${QUERY}-${TS}"
LOG="$HERE/results/stream-q${QUERY}-$TS.log"
PERF="$HERE/results/perf-stream-q${QUERY}-$TS.txt"
SUMMARY="$HERE/results/summary-stream-q${QUERY}-$TS.txt"

echo "[INFO] query=$QUERY numEvents=$NUM_EVENTS rate=$RATE rateLimited=$RATE_LIMITED streamTimeout=$STREAM_TIMEOUT"
echo "[INFO] jar: $(basename "$JAR")"
echo "[INFO] 资源: ${NUM_EXECUTORS} executor x ${EXECUTOR_CORES} core x ${EXECUTOR_MEM}, driver ${DRIVER_MEM}"
echo "[INFO] 日志: $LOG"
echo "[INFO] 运行中…（生成 numEvents 事件 + 约 1 分钟静默判定后自动结束）"

spark-submit \
  --master yarn --deploy-mode client \
  --name "nexmark-stream-q${QUERY}" \
  --driver-memory "$DRIVER_MEM" \
  --num-executors "$NUM_EXECUTORS" --executor-cores "$EXECUTOR_CORES" --executor-memory "$EXECUTOR_MEM" \
  --conf spark.sql.shuffle.partitions="$SHUFFLE_PARTITIONS" \
  --conf spark.sql.exchange.reuse=false \
  --class org.apache.beam.sdk.nexmark.Main \
  "$JAR" \
  --runner=SparkStructuredStreamingRunner \
  --sparkMaster=yarn \
  --streaming=true \
  --query="$QUERY" \
  --numEvents="$NUM_EVENTS" \
  --numEventGenerators=4 \
  --firstEventRate="$RATE" --nextEventRate="$RATE" --rateShape=SQUARE \
  --isRateLimited="$RATE_LIMITED" \
  --fanout=1 \
  --checkpointDir="$CKPT" \
  --maxBatchDurationMillis="$MAX_BATCH_DURATION_MS" \
  --streamingStopAfterIdleBatches=20 \
  --streamTimeout="$STREAM_TIMEOUT" \
  --cancelStreamingJobAfterFinish=true \
  --sinkType=COUNT_ONLY \
  --manageResources=false \
  --monitorJobs=true \
  --perfFilename="$PERF" \
  --summaryFilename="$SUMMARY" \
  > "$LOG" 2>&1
RC=$?

echo "[INFO] exit=$RC"
if [ -f "$PERF" ]; then
  echo "----- perf 结果 ($PERF) -----"
  cat "$PERF"
else
  echo "[WARN] 未生成 perf 文件，日志末尾："
  tr '\r' '\n' < "$LOG" | grep -av '^$' | tail -20
fi
exit $RC